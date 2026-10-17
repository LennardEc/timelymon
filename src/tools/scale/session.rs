//! One scale run: pre-flight (digests, binaries, references), the byte pass
//! (`bytes`), the interleaved plan, the measured processes under the idle
//! guard, the verdict comparisons and the report files.

use std::fs::File;
use std::io::BufReader;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use super::bytes::{self, ByteMode, BytePass};
use super::guard::{GuardMode, GuardState, IdleGuard};
use super::lanes::{distinct_inputs, Lane};
use super::plan::{Arm, Arms, Plan, PlannedProcess};
use super::report::{
    stamp, summarize, summary_md, summary_tsv, utc_iso, BandTable, Check, Meta, ReportDir, RunRow, SummaryHeader,
    VerdictCounts,
};
use super::runner::{run_process, ProcessOutcome, ProcessSpec, Termination};
use crate::tools::external_inputs::sha256_file;
use crate::tools::verdicts::{MultisetDiff, VerdictMultiset};

/// Fewest measured pairs per lane outside `--smoke`.
pub const MIN_REPS: usize = 3;
/// Mismatch samples noted per differing process.
const DIFF_SAMPLES: usize = 3;

/// Everything a scale run is asked to do.
#[derive(Clone, Debug)]
pub struct ScaleConfig {
    pub baseline: PathBuf,
    /// `None` = A/A: the candidate arm runs the baseline binary.
    pub candidate: Option<PathBuf>,
    pub lanes: Vec<&'static Lane>,
    pub reps: usize,
    pub warmup: usize,
    pub seed: u64,
    /// `None` = `scale_reports/<stamp>/`.
    pub out: Option<PathBuf>,
    /// Overrides every lane's timeout.
    pub timeout_s: Option<u64>,
    pub guard: GuardMode,
    pub max_load: f64,
    pub guard_max_wait_s: u64,
    pub band: Option<PathBuf>,
    pub dev_a: Option<PathBuf>,
    pub dry_run: bool,
    pub smoke: bool,
    /// `--bytes`: the byte pass first (default), alone, or not at all.
    pub bytes: BytePass,
}

/// How a scale run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScaleExit {
    /// The byte pass is identical on every case, every process ended cleanly,
    /// all verdicts agree, no lane outside its band.
    Clean,
    /// The byte pass is not clean (the timed processes then do not run), a
    /// process failed, verdicts differ, or a lane is outside its band.
    Findings,
    /// Usage or pre-flight error: nothing was measured.
    Setup,
}

impl ScaleExit {
    pub fn code(self) -> i32 {
        match self {
            ScaleExit::Clean => 0,
            ScaleExit::Findings => 1,
            ScaleExit::Setup => 2,
        }
    }
}

/// One agreed file and whether it has the manifest's digest.
struct DigestCheck {
    path: PathBuf,
    result: Result<(), String>,
}

/// The canonical dev a verdicts of one lane (`--dev-a`).
struct DevAReference {
    lane: &'static str,
    path: PathBuf,
    sha256: String,
    verdicts: VerdictMultiset,
}

/// The checked inputs, binaries and references of a run.
struct Preflight {
    digests: Vec<DigestCheck>,
    baseline_sha: String,
    candidate_sha: String,
    dev_a: Vec<DevAReference>,
    band: Option<BandTable>,
}

impl Preflight {
    fn check(cfg: &ScaleConfig, arms: &Arms) -> Result<Preflight, String> {
        if cfg.lanes.is_empty() {
            return Err("no lanes selected".into());
        }
        if cfg.reps < MIN_REPS && !cfg.smoke {
            return Err(format!("--reps {} < {MIN_REPS}: refused without --smoke", cfg.reps));
        }
        let digests = distinct_inputs(&cfg.lanes)
            .iter()
            .map(|input| DigestCheck { path: input.path(), result: input.check_digest() })
            .collect();
        let binary_sha = |arm: Arm| -> Result<String, String> {
            let path = arms.binary(arm);
            if !path.is_file() {
                return Err(format!("{} binary {} does not exist", arms.label(arm), path.display()));
            }
            sha256_file(path)
        };
        // A dry run shows a missing binary instead of stopping at it.
        let shown = |arm| if cfg.dry_run { Ok(binary_sha(arm).unwrap_or_else(|e| e)) } else { binary_sha(arm) };
        let baseline_sha = shown(Arm::Baseline)?;
        let candidate_sha = shown(Arm::Candidate)?;
        let mut dev_a = Vec::new();
        if let Some(dir) = &cfg.dev_a {
            for lane in &cfg.lanes {
                let Some(name) = lane.dev_a else { continue };
                let path = dir.join(name);
                let file = File::open(&path).map_err(|e| format!("--dev-a {}: {e}", path.display()))?;
                let verdicts = VerdictMultiset::read_canon(BufReader::new(file))
                    .map_err(|e| format!("--dev-a {}: {e}", path.display()))?;
                let sha256 = sha256_file(&path)?;
                dev_a.push(DevAReference { lane: lane.id, path, sha256, verdicts });
            }
        }
        let band = match &cfg.band {
            None => None,
            Some(path) => {
                let file = File::open(path).map_err(|e| format!("--band {}: {e}", path.display()))?;
                Some(BandTable::read(BufReader::new(file)).map_err(|e| format!("--band {}: {e}", path.display()))?)
            }
        };
        Ok(Preflight { digests, baseline_sha, candidate_sha, dev_a, band })
    }

    fn binary_sha(&self, arm: Arm) -> &str {
        match arm {
            Arm::Baseline => &self.baseline_sha,
            Arm::Candidate => &self.candidate_sha,
        }
    }

    fn dev_a(&self, lane: &str) -> Option<&DevAReference> {
        self.dev_a.iter().find(|d| d.lane == lane)
    }

    fn digests_ok(&self) -> bool {
        self.digests.iter().all(|d| d.result.is_ok())
    }
}

/// A process that ran before its lane had a verdict reference.
struct PendingRun {
    row: usize,
    verdicts: VerdictMultiset,
}

/// The verdict reference of one lane: the first baseline process that ended
/// cleanly. Processes that ran before it wait in `pending`.
#[derive(Default)]
struct LaneVerdicts {
    reference: Option<VerdictMultiset>,
    pending: Vec<PendingRun>,
}

impl LaneVerdicts {
    /// Records one process's verdicts in `rows[row]` (set/multiset equality and notes).
    fn record(&mut self, rows: &mut [RunRow], row: usize, verdicts: VerdictMultiset) {
        let becomes_reference = self.reference.is_none() && rows[row].planned.arm == Arm::Baseline && rows[row].ok;
        if let Some(reference) = &self.reference {
            compare(&mut rows[row], reference, &verdicts);
        } else if becomes_reference {
            rows[row].equal_set = Check::Yes;
            rows[row].equal_multiset = Check::Yes;
            add_note(&mut rows[row], "verdict reference of this lane");
            for waiting in self.pending.drain(..) {
                compare(&mut rows[waiting.row], &verdicts, &waiting.verdicts);
            }
            self.reference = Some(verdicts);
        } else {
            self.pending.push(PendingRun { row, verdicts });
        }
    }
}

fn compare(row: &mut RunRow, reference: &VerdictMultiset, verdicts: &VerdictMultiset) {
    let diff = reference.diff(verdicts, DIFF_SAMPLES);
    row.equal_set = Check::of(diff.set_equal());
    row.equal_multiset = Check::of(diff.multiset_equal());
    if !diff.multiset_equal() {
        add_note(row, &diff_note("the reference", &diff));
    }
}

fn diff_note(against: &str, diff: &MultisetDiff) -> String {
    format!(
        "differs from {against}: only there={} only here={} count differs={} e.g. {}",
        diff.only_left,
        diff.only_right,
        diff.count_differs,
        diff.samples.join(" | ")
    )
}

fn add_note(row: &mut RunRow, note: &str) {
    if !row.notes.is_empty() {
        row.notes.push_str("; ");
    }
    row.notes.push_str(note);
}

/// The row of one finished (or failed to start) process.
fn row_of(
    planned: PlannedProcess,
    arms: &Arms,
    pre: &Preflight,
    start: String,
    guard: GuardState,
    outcome: &Result<ProcessOutcome, String>,
) -> RunRow {
    let mut row = RunRow {
        planned,
        arm_label: arms.label(planned.arm),
        binary: arms.binary(planned.arm).to_path_buf(),
        binary_sha256: pre.binary_sha(planned.arm).to_string(),
        start,
        guard,
        termination: Termination::default(),
        timed_out: false,
        time: None,
        verdicts: None,
        feed_lines: None,
        equal_set: Check::Skipped,
        equal_multiset: Check::Skipped,
        equal_dev_a: Check::Skipped,
        ok: false,
        stderr: None,
        notes: String::new(),
    };
    match outcome {
        Err(e) => row.notes = format!("spawn: {e}"),
        Ok(o) => {
            row.termination = o.termination;
            row.timed_out = o.timed_out;
            row.time = o.time.as_ref().ok().copied();
            row.verdicts = o
                .verdicts
                .as_ref()
                .ok()
                .map(|(v, m1)| VerdictCounts { raw: v.total(), distinct: v.distinct(), m1: *m1 });
            row.feed_lines = o.feed.lines;
            row.ok = o.ok();
            row.stderr = o.stderr_kept.clone();
            row.notes = o.notes();
        }
    }
    row
}

fn print_progress(row: &RunRow) {
    let figures = row.time.map_or_else(
        || "no time figures".to_string(),
        |t| format!("instr={} wall={:.2}s rss={}", t.instructions, t.real_s, t.max_rss_bytes),
    );
    let verdicts = row.verdicts.map_or_else(|| "-".to_string(), |v| format!("{}/{}", v.raw, v.distinct));
    println!(
        "{:>4} {} {:<8} {:<2} rep{}{} exit={} {} verdicts={} equal_set={} guard_clean={}",
        row.planned.index,
        row.start,
        row.lane().id,
        row.arm_label,
        row.planned.rep,
        if row.planned.warmup { "w" } else { "" },
        row.termination.exit.map_or_else(|| "-".to_string(), |c| c.to_string()),
        figures,
        verdicts,
        row.equal_set.cell(),
        if row.guard.clean { "yes" } else { "no" },
    );
    if !row.ok && !row.notes.is_empty() {
        println!("     note: {}", row.notes);
    }
}

/// Runs the scale comparison: the byte pass (unless skipped or A/A), then, if
/// it is clean, the timed processes; prints the plan and progress on stdout.
pub fn run(cfg: &ScaleConfig) -> ScaleExit {
    let arms = Arms::new(cfg.baseline.clone(), cfg.candidate.clone());
    let pre = match Preflight::check(cfg, &arms) {
        Ok(pre) => pre,
        Err(e) => {
            eprintln!("scale: {e}");
            return ScaleExit::Setup;
        }
    };
    for digest in &pre.digests {
        match &digest.result {
            Ok(()) => println!("digest ok       {}", digest.path.display()),
            Err(e) => println!("digest MISMATCH {e}"),
        }
    }
    for arm in [Arm::Baseline, Arm::Candidate] {
        println!("{} ({}): {}", arms.label(arm), pre.binary_sha(arm), arms.binary(arm).display());
    }
    // A/A has one binary: there is nothing to compare byte for byte.
    let byte_pass = cfg.bytes != BytePass::Skip && !arms.is_aa();
    let timed = cfg.bytes != BytePass::Only;
    if byte_pass {
        let modes: Vec<&str> = ByteMode::ALL.iter().map(|m| m.label()).collect();
        println!(
            "byte pass: {} lanes x {} modes ({}), -w 1, A twice then B, untimed; the timed processes {}",
            cfg.lanes.len(),
            modes.len(),
            modes.join(", "),
            if timed { "follow only if it is clean" } else { "do not run (--bytes only)" }
        );
    } else {
        println!("byte pass: {}", byte_pass_skipped(cfg, &arms));
    }
    let plan = Plan::build(&cfg.lanes, cfg.warmup, cfg.reps, cfg.seed);
    if timed {
        println!("plan: {} processes, seed {}", plan.items().len(), plan.seed());
        print!("{}", plan.render(&arms));
    }
    if cfg.dry_run {
        let mismatched = pre.digests.iter().filter(|d| d.result.is_err()).count();
        println!("dry run: {} digests checked, {mismatched} mismatched", pre.digests.len());
        return if mismatched == 0 { ScaleExit::Clean } else { ScaleExit::Setup };
    }
    if !pre.digests_ok() {
        eprintln!("scale: input digests do not match the manifest; nothing measured");
        return ScaleExit::Setup;
    }

    let started_at = SystemTime::now();
    let out = cfg.out.clone().unwrap_or_else(|| PathBuf::from("scale_reports").join(stamp(started_at)));
    let mut report = match ReportDir::create(&out) {
        Ok(report) => report,
        Err(e) => {
            eprintln!("scale: {e}");
            return ScaleExit::Setup;
        }
    };
    println!("out: {}", report.dir().display());
    let guard = IdleGuard::new(cfg.guard, cfg.max_load, Duration::from_secs(cfg.guard_max_wait_s));

    let mut byte_note = format!("byte pass: {}", byte_pass_skipped(cfg, &arms));
    if byte_pass {
        let cases = match bytes::cases(&cfg.lanes, &report) {
            Ok(cases) => cases,
            Err(e) => {
                eprintln!("scale: byte pass: {e}");
                return ScaleExit::Setup;
            }
        };
        let bytes = bytes::run_pass(cases, &arms, cfg.timeout_s, &guard, &report);
        write_file(&mut report, "bytes.tsv", &bytes.tsv());
        let named = |arm: Arm| format!("{} (sha256 {})", arms.binary(arm).display(), pre.binary_sha(arm));
        write_file(&mut report, "bytes.md", &bytes.md(&named(Arm::Baseline), &named(Arm::Candidate)));
        println!("{}", bytes.summary());
        byte_note = format!("{} (bytes.md)", bytes.summary());
        if !bytes.clean() || !timed {
            write_file(&mut report, "meta.tsv", &run_meta(cfg, &arms, &pre, started_at, &byte_note).tsv());
            print_written(&report);
            if !bytes.clean() {
                println!("the byte pass is not clean: the timed processes were not started");
                return ScaleExit::Findings;
            }
            return ScaleExit::Clean;
        }
    }

    let mut rows: Vec<RunRow> = Vec::new();
    let mut lane_start = 0usize;
    let mut verdicts = LaneVerdicts::default();
    let items = plan.items();
    for (i, &planned) in items.iter().enumerate() {
        let lane = planned.lane;
        let stem = planned.file_stem();
        let spec = ProcessSpec {
            binary: arms.binary(planned.arm).to_path_buf(),
            args: lane.monitor_args(),
            input: lane.input.path(),
            feed: lane.feed,
            timeout: Duration::from_secs(cfg.timeout_s.unwrap_or(lane.timeout_s)),
            time_file: report.time_file(&stem),
            stderr_file: report.stderr_file(&stem),
        };
        let mut guard_state = guard.wait();
        let start = utc_iso(SystemTime::now());
        let outcome = run_process(&spec).map_err(|e| e.to_string());
        guard.recheck(&mut guard_state);
        rows.push(row_of(planned, &arms, &pre, start, guard_state, &outcome));
        let at = rows.len() - 1;
        if let Ok(ProcessOutcome { verdicts: Ok((run_verdicts, _)), .. }) = outcome {
            if let Some(dev_a) = pre.dev_a(lane.id) {
                let diff = dev_a.verdicts.diff(&run_verdicts, DIFF_SAMPLES);
                rows[at].equal_dev_a = Check::of(diff.set_equal());
                if !diff.set_equal() {
                    add_note(&mut rows[at], &diff_note("dev a", &diff));
                }
            }
            verdicts.record(&mut rows, at, run_verdicts);
        }
        print_progress(&rows[at]);
        let lane_ends = items.get(i + 1).map_or(true, |next| next.lane.id != lane.id);
        if lane_ends {
            verdicts = LaneVerdicts::default();
            if let Err(e) = report.append_runs(&rows[lane_start..]) {
                eprintln!("scale: runs.tsv: {e}");
            }
            lane_start = rows.len();
        }
    }

    let lanes = summarize(&rows, &arms);
    let header = SummaryHeader {
        title: format!("scale {}", out.file_name().map_or_else(String::new, |n| n.to_string_lossy().into_owned())),
        baseline: format!("{} (sha256 {})", cfg.baseline.display(), pre.baseline_sha),
        candidate: format!("{} (sha256 {})", arms.binary(Arm::Candidate).display(), pre.candidate_sha),
        aa: arms.is_aa(),
        notes: vec![
            byte_note.clone(),
            format!("{} processes, reps {}, warm-up {}, seed {}", rows.len(), cfg.reps, cfg.warmup, cfg.seed),
            format!(
                "guard {}: {} of {} processes clean",
                cfg.guard.name(),
                rows.iter().filter(|r| r.guard.clean).count(),
                rows.len()
            ),
            "ratios are candidate median / baseline median over the processes that ended cleanly; spreads are (max - min) / median"
                .to_string(),
        ],
    };
    write_file(&mut report, "summary.tsv", &summary_tsv(&lanes));
    write_file(&mut report, "summary.md", &summary_md(&header, &lanes, pre.band.as_ref()));
    write_file(&mut report, "meta.tsv", &run_meta(cfg, &arms, &pre, started_at, &byte_note).tsv());
    if arms.is_aa() {
        write_file(&mut report, "aa_band.tsv", &BandTable::aa_tsv(&lanes));
    }
    print_written(&report);

    let failed = rows.iter().filter(|r| !r.ok).count();
    let differing = rows
        .iter()
        .filter(|r| Check::all([r.equal_set, r.equal_multiset, r.equal_dev_a]) == Check::No)
        .count();
    let out_of_band = pre.band.as_ref().is_some_and(|b| lanes.iter().any(|l| !b.outside(l).is_empty()));
    println!(
        "{} processes: {failed} failed, {differing} with verdict differences{}",
        rows.len(),
        if out_of_band { ", lanes outside the band (see summary.md)" } else { "" }
    );
    if failed == 0 && differing == 0 && !out_of_band {
        ScaleExit::Clean
    } else {
        ScaleExit::Findings
    }
}

/// Why the byte pass does not run.
fn byte_pass_skipped(cfg: &ScaleConfig, arms: &Arms) -> &'static str {
    if arms.is_aa() {
        "skipped (A/A run: one binary)"
    } else if cfg.bytes == BytePass::Skip {
        "skipped (--bytes skip)"
    } else {
        "runs"
    }
}

/// `meta.tsv`: what was run, on what.
fn run_meta(cfg: &ScaleConfig, arms: &Arms, pre: &Preflight, started_at: SystemTime, byte_note: &str) -> Meta {
    let mut meta = Meta::default();
    meta.add("start_utc", utc_iso(started_at));
    meta.add("end_utc", utc_iso(SystemTime::now()));
    meta.add("host", host_name());
    meta.add("uname", command_output("/usr/bin/uname", &["-a"]));
    meta.add("cpus", std::thread::available_parallelism().map_or(0, |n| n.get()));
    for arm in [Arm::Baseline, Arm::Candidate] {
        meta.add(arm.name(), arms.binary(arm).display());
        meta.add(&format!("{}_sha256", arm.name()), pre.binary_sha(arm));
    }
    meta.add("aa", arms.is_aa());
    meta.add("lanes", cfg.lanes.iter().map(|l| l.id).collect::<Vec<_>>().join(","));
    meta.add("bytes", cfg.bytes.name());
    meta.add("bytes_result", byte_note);
    meta.add("reps", cfg.reps);
    meta.add("warmup", cfg.warmup);
    meta.add("seed", cfg.seed);
    meta.add("smoke", cfg.smoke);
    meta.add("guard", cfg.guard.name());
    meta.add("max_load", cfg.max_load);
    meta.add("guard_max_wait_s", cfg.guard_max_wait_s);
    meta.add("timeout_s", cfg.timeout_s.map_or_else(|| "per lane".to_string(), |t| t.to_string()));
    for digest in &pre.digests {
        meta.add(&format!("digest {}", digest.path.display()), if digest.result.is_ok() { "ok" } else { "MISMATCH" });
    }
    for dev_a in &pre.dev_a {
        meta.add(&format!("dev_a {}", dev_a.lane), format!("{} sha256 {}", dev_a.path.display(), dev_a.sha256));
    }
    if let Some(band) = &cfg.band {
        meta.add("band", band.display());
    }
    meta
}

fn write_file(report: &mut ReportDir, name: &str, text: &str) {
    if let Err(e) = report.write(name, text) {
        eprintln!("scale: {name}: {e}");
    }
}

fn print_written(report: &ReportDir) {
    for path in report.written() {
        println!("wrote {}", path.display());
    }
}

fn host_name() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most `len` bytes into the buffer.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if rc != 0 {
        return "-".to_string();
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

fn command_output(program: &str, args: &[&str]) -> String {
    std::process::Command::new(program)
        .args(args)
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|e| format!("{program}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::scale::guard::LoadAverage;
    use crate::tools::scale::lanes::lanes_by_id;

    fn config(reps: usize, smoke: bool) -> ScaleConfig {
        ScaleConfig {
            baseline: PathBuf::from("/nonexistent/timelymon"),
            candidate: None,
            lanes: lanes_by_id(&["R2"]).unwrap(),
            reps,
            warmup: 0,
            seed: 1,
            out: None,
            timeout_s: None,
            guard: GuardMode::Off,
            max_load: 1.0,
            guard_max_wait_s: 0,
            band: None,
            dev_a: None,
            dry_run: false,
            smoke,
            bytes: BytePass::First,
        }
    }

    #[test]
    fn fewer_than_three_reps_need_smoke() {
        let arms = Arms::new(PathBuf::from("/nonexistent/timelymon"), None);
        let err = Preflight::check(&config(1, false), &arms).err().unwrap();
        assert!(err.contains("--smoke"), "{err}");
        // With --smoke the reps pass; the missing binary is what fails then.
        let err = Preflight::check(&config(1, true), &arms).err().unwrap();
        assert!(err.contains("does not exist"), "{err}");
    }

    fn row(arm: Arm, ok: bool) -> RunRow {
        let mut planned = Plan::build(&lanes_by_id(&["R2"]).unwrap(), 0, 1, 1).items()[0];
        planned.arm = arm;
        let pre = Preflight {
            digests: Vec::new(),
            baseline_sha: "a".into(),
            candidate_sha: "b".into(),
            dev_a: Vec::new(),
            band: None,
        };
        let guard = GuardState {
            mode: GuardMode::Off,
            waited_s: 0,
            load: LoadAverage::unknown(),
            foreign_before: Vec::new(),
            foreign_after: Vec::new(),
            clean: false,
        };
        let arms = Arms::new(PathBuf::from("/x"), None);
        let mut row = row_of(planned, &arms, &pre, "t".into(), guard, &Err("x".into()));
        row.ok = ok;
        row.notes.clear();
        row
    }

    fn multiset(text: &str) -> VerdictMultiset {
        VerdictMultiset::from_m1_text(text.as_bytes()).unwrap().0
    }

    #[test]
    fn processes_before_the_reference_are_compared_once_it_exists() {
        let mut rows =
            vec![row(Arm::Candidate, true), row(Arm::Baseline, false), row(Arm::Baseline, true), row(Arm::Candidate, true)];
        let mut lane = LaneVerdicts::default();
        let a = "('A'): Time point(s) 1\n";
        // A candidate ran first; then a baseline that failed; then the clean baseline.
        lane.record(&mut rows, 0, multiset(a));
        lane.record(&mut rows, 1, multiset(""));
        lane.record(&mut rows, 2, multiset(a));
        lane.record(&mut rows, 3, multiset("('A'): Time point(s) 1\n('A'): Time point(s) 1\n"));
        let checks: Vec<(&str, &str)> = rows.iter().map(|r| (r.equal_set.cell(), r.equal_multiset.cell())).collect();
        assert_eq!(checks, vec![("yes", "yes"), ("NO", "NO"), ("yes", "yes"), ("yes", "NO")]);
        assert!(rows[2].notes.contains("reference"));
        assert!(rows[3].notes.contains("count differs=1"), "{}", rows[3].notes);
    }
}
