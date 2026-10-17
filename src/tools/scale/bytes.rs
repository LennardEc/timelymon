//! The byte pass: before the timed processes, every lane's input runs untimed
//! through the baseline binary twice and the candidate once, in the two
//! deterministic modes of `tests/main_input_bytes.rs` at `-w 1`:
//! `file -t 0 -m 1 -S 1` (the input as the file argument, no timestamp
//! warm-up) and `stdin -m 1 -S 1`. The candidate's stdout and exit status must
//! equal the baseline's byte for byte. The timed processes compare verdict
//! multisets only; this pass also sees the SETTLED lines, so the progress
//! output of every lane is compared.
//!
//! The pass is clean only when every lane and mode was compared and is
//! identical: two baseline runs that differ (the candidate is not run then)
//! and a run without an exit status (spawn error, deadline) are findings too.
//! stderr is kept in a file and its equality is reported, but it does not
//! decide. Each run waits for the idle guard like a timed process.
//!
//! A prefixed input (the Nokia stream) is read through one copy without its
//! due prefixes, `inputs/<name>.stripped` in the report directory: the lines
//! the timed processes' strip-prefix and lockstep feeds write.

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, SystemTime};

use super::guard::{GuardState, IdleGuard};
use super::lanes::Lane;
use super::plan::{Arm, Arms};
use super::report::{cell, opt, tsv_line, utc_iso, Check, ReportDir};
use super::runner::monitor_line;
use crate::tools::external_inputs::{sha256_file, InputRef};
use crate::tools::stable_hash::Fnv1a;
use crate::tools::verdicts::{M1Stats, VerdictMultiset};
use crate::tools::verify::process::run_with_deadline_fed;

/// Characters of a differing line kept in the report.
const LINE_CAP: usize = 160;
/// The subdirectory of the report that holds the stripped copies.
const INPUTS_DIR: &str = "inputs";

/// `--bytes`: whether the byte pass runs and whether the timed processes follow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BytePass {
    /// The byte pass; the timed processes only if it is clean (the default).
    First,
    /// The byte pass alone.
    Only,
    /// The timed processes alone.
    Skip,
}

impl BytePass {
    pub fn parse(s: &str) -> Option<BytePass> {
        match s {
            "first" => Some(BytePass::First),
            "only" => Some(BytePass::Only),
            "skip" => Some(BytePass::Skip),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            BytePass::First => "first",
            BytePass::Only => "only",
            BytePass::Skip => "skip",
        }
    }
}

/// A deterministic input mode of the byte pass (`main_input_bytes`'s labels).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ByteMode {
    /// The input as the file argument, stdin closed, no timestamp warm-up.
    File,
    /// The input on stdin.
    Stdin,
}

impl ByteMode {
    pub const ALL: [ByteMode; 2] = [ByteMode::File, ByteMode::Stdin];

    pub fn name(self) -> &'static str {
        match self {
            ByteMode::File => "file",
            ByteMode::Stdin => "stdin",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            ByteMode::File => "file -t 0 -m 1 -S 1",
            ByteMode::Stdin => "stdin -m 1 -S 1",
        }
    }

    /// The flags after `-w 1`.
    fn flags(self) -> &'static [&'static str] {
        match self {
            ByteMode::File => &["-t", "0", "-m", "1", "-S", "1"],
            ByteMode::Stdin => &["-m", "1", "-S", "1"],
        }
    }
}

/// The file a lane's monitor reads in the byte pass, with its digest.
#[derive(Clone, Debug)]
pub struct ByteInput {
    pub path: PathBuf,
    pub sha256: String,
}

/// One stripped copy and the agreed input it was made from.
struct StrippedCopy {
    source: InputRef,
    input: ByteInput,
}

/// The byte inputs of the lanes: the agreed file of a lane whose feed passes
/// it as it is, else one stripped copy per agreed input, made on first use.
struct ByteInputs {
    dir: PathBuf,
    copies: Vec<StrippedCopy>,
}

impl ByteInputs {
    fn new(dir: PathBuf) -> ByteInputs {
        ByteInputs { dir, copies: Vec::new() }
    }

    fn of(&mut self, lane: &Lane) -> Result<ByteInput, String> {
        let source = lane.input;
        if !lane.feed.strips_prefix() {
            return Ok(ByteInput { path: source.path(), sha256: source.sha256.to_string() });
        }
        let made = self.copies.iter().find(|c| c.source.root == source.root && c.source.rel == source.rel);
        if let Some(copy) = made {
            return Ok(copy.input.clone());
        }
        std::fs::create_dir_all(&self.dir).map_err(|e| format!("{}: {e}", self.dir.display()))?;
        let name = Path::new(source.rel).file_name().map_or_else(|| source.rel.into(), |n| n.to_string_lossy());
        let path = self.dir.join(format!("{name}.stripped"));
        write_stripped(&source.path(), &path).map_err(|e| format!("{}: {e}", path.display()))?;
        let input = ByteInput { sha256: sha256_file(&path)?, path };
        self.copies.push(StrippedCopy { source, input: input.clone() });
        Ok(input)
    }
}

/// `src` without its due prefixes, line by line as the strip-prefix and
/// lockstep feeds write it.
fn write_stripped(src: &Path, dst: &Path) -> io::Result<()> {
    let mut out = BufWriter::new(File::create(dst)?);
    for line in BufReader::new(File::open(src)?).lines() {
        out.write_all(monitor_line(&line?).as_bytes())?;
    }
    out.flush()
}

/// One lane in one mode.
#[derive(Clone, Debug)]
pub struct ByteCase {
    pub lane: &'static Lane,
    pub mode: ByteMode,
    pub input: ByteInput,
}

impl ByteCase {
    /// `<formula> [<input>] --sig-file <sig> <semantic flags> -w 1 <mode flags>`;
    /// the input is an argument in file mode only.
    pub fn args(&self) -> Vec<OsString> {
        let mut args = vec![self.lane.formula.path().into_os_string()];
        if self.mode == ByteMode::File {
            args.push(self.input.path.clone().into_os_string());
        }
        args.push("--sig-file".into());
        args.push(self.lane.sig.path().into_os_string());
        let flags = self.lane.semantic_flags.iter().chain(&["-w", "1"]).chain(self.mode.flags());
        args.extend(flags.map(OsString::from));
        args
    }

    fn command(&self, binary: &Path) -> io::Result<Command> {
        let mut cmd = Command::new(binary);
        cmd.args(self.args());
        match self.mode {
            ByteMode::File => cmd.stdin(Stdio::null()),
            ByteMode::Stdin => cmd.stdin(Stdio::from(File::open(&self.input.path)?)),
        };
        Ok(cmd)
    }

    /// `bytes_<lane>_<mode>_<run>`: the name of a run's stderr file.
    fn stem(&self, run: ByteRun) -> String {
        format!("bytes_{}_{}_{}", self.lane.id, self.mode.name(), run.name())
    }
}

/// The runs of a case, in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ByteRun {
    FirstBaseline,
    SecondBaseline,
    Candidate,
}

impl ByteRun {
    pub const ALL: [ByteRun; 3] = [ByteRun::FirstBaseline, ByteRun::SecondBaseline, ByteRun::Candidate];

    pub fn name(self) -> &'static str {
        match self {
            ByteRun::FirstBaseline => "A1",
            ByteRun::SecondBaseline => "A2",
            ByteRun::Candidate => "B",
        }
    }

    fn arm(self) -> Arm {
        match self {
            ByteRun::FirstBaseline | ByteRun::SecondBaseline => Arm::Baseline,
            ByteRun::Candidate => Arm::Candidate,
        }
    }
}

/// What a run showed.
#[derive(Clone, Debug)]
pub struct Observed {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl Observed {
    /// The pass's equality: the exit status and stdout, byte for byte.
    pub fn same(&self, other: &Observed) -> bool {
        self.status == other.status && self.stdout == other.stdout
    }
}

/// `exit N` or `signal N`.
fn status_cell(status: &ExitStatus) -> String {
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => "unknown".to_string(),
    }
}

/// The first stdout line where two runs differ.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineDifference {
    /// 1-based.
    pub line: usize,
    /// That line of each run, cut to `LINE_CAP` characters (`<end of output>`
    /// past the last line).
    pub left: String,
    pub right: String,
    pub bytes: [usize; 2],
}

impl LineDifference {
    /// `None` when the outputs are equal.
    pub fn of(left: &[u8], right: &[u8]) -> Option<LineDifference> {
        let common = left.len().min(right.len());
        let at = left.iter().zip(right).position(|(a, b)| a != b).or((left.len() != right.len()).then_some(common))?;
        // The outputs agree before `at`, so the line starts at the same offset in both.
        let start = left[..at].iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
        let line = left[..start].iter().filter(|&&b| b == b'\n').count() + 1;
        Some(LineDifference {
            line,
            left: line_at(left, start),
            right: line_at(right, start),
            bytes: [left.len(), right.len()],
        })
    }
}

fn line_at(bytes: &[u8], start: usize) -> String {
    let Some(rest) = bytes.get(start..).filter(|r| !r.is_empty()) else {
        return "<end of output>".to_string();
    };
    let end = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
    let text = String::from_utf8_lossy(&rest[..end]);
    let mut kept: String = text.chars().take(LINE_CAP).collect();
    if text.chars().count() > LINE_CAP {
        kept.push_str("...");
    }
    kept
}

/// How two runs differ: the exit status, stdout, or both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Difference {
    /// Both statuses, when they differ.
    pub status: Option<[String; 2]>,
    pub stdout: Option<LineDifference>,
}

impl Difference {
    fn of(left: &Observed, right: &Observed) -> Difference {
        Difference {
            status: (left.status != right.status).then(|| [status_cell(&left.status), status_cell(&right.status)]),
            stdout: LineDifference::of(&left.stdout, &right.stdout),
        }
    }

    fn render(&self, left: &str, right: &str) -> String {
        let mut parts = Vec::new();
        if let Some([l, r]) = &self.status {
            parts.push(format!("status {left} {l} vs {right} {r}"));
        }
        if let Some(d) = &self.stdout {
            parts.push(format!(
                "stdout {} vs {} bytes, first at line {}: {left} `{}` vs {right} `{}`",
                d.bytes[0], d.bytes[1], d.line, d.left, d.right
            ));
        }
        parts.join("; ")
    }
}

/// How a case ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteVerdict {
    /// The baseline is self-identical and the candidate equals it.
    Identical,
    /// The two baseline runs differ; the candidate was not run.
    BaselineUnstable(Difference),
    /// The candidate differs from the baseline.
    Differs(Difference),
    /// A run ended without an exit status (spawn error, deadline).
    Failed { run: ByteRun, error: String },
}

impl ByteVerdict {
    pub fn name(&self) -> &'static str {
        match self {
            ByteVerdict::Identical => "identical",
            ByteVerdict::BaselineUnstable(_) => "baseline unstable",
            ByteVerdict::Differs(_) => "DIFFERS",
            ByteVerdict::Failed { .. } => "failed",
        }
    }

    fn detail(&self) -> String {
        match self {
            ByteVerdict::Identical => String::new(),
            ByteVerdict::BaselineUnstable(d) => d.render("A1", "A2"),
            ByteVerdict::Differs(d) => d.render("A", "B"),
            ByteVerdict::Failed { run, error } => format!("{}: {error}", run.name()),
        }
    }
}

/// One run of a case, as `bytes.tsv` records it.
#[derive(Clone, Debug)]
pub struct RunRecord {
    pub run: ByteRun,
    pub start: String,
    pub guard: GuardState,
    /// `None` when the run ended without an exit status.
    pub status: Option<String>,
    pub stdout_bytes: Option<usize>,
    pub stdout_fnv1a: Option<u64>,
    /// The stderr file, when the run wrote to stderr.
    pub stderr: Option<PathBuf>,
}

/// One case of the pass.
#[derive(Clone, Debug)]
pub struct ByteRow {
    pub case: ByteCase,
    pub runs: Vec<RunRecord>,
    pub verdict: ByteVerdict,
    /// The first baseline run's stdout counted as `-m 1` lines.
    pub m1: Option<M1Stats>,
    /// The baseline's stderr against the candidate's (reported, not decisive).
    pub stderr_equal: Check,
}

const BYTE_COLUMNS: &[&str] = &[
    "lane", "artifact", "mode", "result", "detail", "args", "input", "input_sha256", "status_a1", "status_a2",
    "status_b", "stdout_bytes", "stdout_fnv1a_a1", "stdout_fnv1a_b", "verdict_lines", "settled_lines", "other_lines",
    "stderr_equal", "guard_clean", "foreign", "start_utc_a1", "stderr_files",
];

impl ByteRow {
    pub fn identical(&self) -> bool {
        self.verdict == ByteVerdict::Identical
    }

    fn record(&self, run: ByteRun) -> Option<&RunRecord> {
        self.runs.iter().find(|r| r.run == run)
    }

    pub fn header() -> String {
        tsv_line(&BYTE_COLUMNS.iter().map(|c| c.to_string()).collect::<Vec<_>>())
    }

    pub fn tsv(&self) -> String {
        let status = |run| opt(self.record(run).and_then(|r| r.status.clone()));
        let fnv = |run| opt(self.record(run).and_then(|r| r.stdout_fnv1a).map(|h| format!("{h:016x}")));
        let first = self.record(ByteRun::FirstBaseline);
        let m1 = self.m1.as_ref();
        let mut foreign: Vec<String> = self
            .runs
            .iter()
            .flat_map(|r| r.guard.foreign_before.iter().chain(&r.guard.foreign_after).cloned())
            .collect();
        foreign.sort();
        foreign.dedup();
        let stderr: Vec<String> =
            self.runs.iter().filter_map(|r| r.stderr.as_ref()).map(|p| p.display().to_string()).collect();
        let args: Vec<String> = self.case.args().iter().map(|a| a.to_string_lossy().into_owned()).collect();
        let cells = vec![
            cell(self.case.lane.id),
            cell(self.case.lane.artifact),
            cell(self.case.mode.label()),
            cell(self.verdict.name()),
            cell(non_empty(self.verdict.detail())),
            cell(args.join(" ")),
            cell(self.case.input.path.display()),
            cell(&self.case.input.sha256),
            status(ByteRun::FirstBaseline),
            status(ByteRun::SecondBaseline),
            status(ByteRun::Candidate),
            opt(first.and_then(|r| r.stdout_bytes)),
            fnv(ByteRun::FirstBaseline),
            fnv(ByteRun::Candidate),
            opt(m1.map(|m| m.verdict_lines)),
            opt(m1.map(|m| m.settled_lines)),
            opt(m1.map(|m| m.other_lines)),
            cell(self.stderr_equal.cell()),
            cell(if self.runs.iter().all(|r| r.guard.clean) { "yes" } else { "no" }),
            cell(non_empty(foreign.join(","))),
            opt(first.map(|r| r.start.clone())),
            cell(non_empty(stderr.join(","))),
        ];
        assert_eq!(cells.len(), BYTE_COLUMNS.len(), "bytes.tsv row and header disagree");
        tsv_line(&cells)
    }

    /// The progress line of a finished case.
    fn progress(&self) -> String {
        let bytes = self.record(ByteRun::FirstBaseline).and_then(|r| r.stdout_bytes);
        let mut line = format!(
            "bytes {:<8} {:<20} {} (stdout {} bytes, {} SETTLED lines)",
            self.case.lane.id,
            self.case.mode.label(),
            self.verdict.name(),
            bytes.map_or_else(|| "-".to_string(), |b| b.to_string()),
            self.m1.map_or_else(|| "-".to_string(), |m| m.settled_lines.to_string()),
        );
        if !self.identical() {
            let _ = write!(line, "\n     {}", self.verdict.detail());
        }
        line
    }
}

fn non_empty(s: String) -> String {
    if s.is_empty() {
        "-".to_string()
    } else {
        s
    }
}

/// The three runs of one case under the idle guard.
struct CaseRuns<'a> {
    case: &'a ByteCase,
    arms: &'a Arms,
    timeout: Duration,
    guard: &'a IdleGuard,
    report: &'a ReportDir,
    records: Vec<RunRecord>,
    m1: Option<M1Stats>,
    stderr_equal: Check,
}

impl CaseRuns<'_> {
    /// One run; its stderr goes to a file when it wrote any. A run without an
    /// exit status is the case's verdict.
    fn observe(&mut self, run: ByteRun) -> Result<Observed, ByteVerdict> {
        let mut guard = self.guard.wait();
        let start = utc_iso(SystemTime::now());
        let ran = self
            .case
            .command(self.arms.binary(run.arm()))
            .and_then(|cmd| run_with_deadline_fed(cmd, None, Some(self.timeout)));
        self.guard.recheck(&mut guard);
        let mut record =
            RunRecord { run, start, guard, status: None, stdout_bytes: None, stdout_fnv1a: None, stderr: None };
        let observed = match ran {
            Ok(out) => {
                record.status = Some(status_cell(&out.status));
                record.stdout_bytes = Some(out.stdout.len());
                record.stdout_fnv1a = Some(Fnv1a::of(&out.stdout));
                if !out.stderr.is_empty() {
                    let path = self.report.stderr_file(&self.case.stem(run));
                    match std::fs::write(&path, &out.stderr) {
                        Ok(()) => record.stderr = Some(path),
                        Err(e) => eprintln!("scale: {}: {e}", path.display()),
                    }
                }
                Ok(Observed { status: out.status, stdout: out.stdout, stderr: out.stderr })
            }
            Err(e) => Err(ByteVerdict::Failed { run, error: e.to_string() }),
        };
        self.records.push(record);
        observed
    }

    /// The baseline twice, then the candidate if the baseline is self-identical.
    fn decide(&mut self) -> Result<ByteVerdict, ByteVerdict> {
        let first = self.observe(ByteRun::FirstBaseline)?;
        self.m1 = VerdictMultiset::from_m1_text(&first.stdout[..]).ok().map(|(_, stats)| stats);
        let second = self.observe(ByteRun::SecondBaseline)?;
        if !first.same(&second) {
            return Ok(ByteVerdict::BaselineUnstable(Difference::of(&first, &second)));
        }
        let candidate = self.observe(ByteRun::Candidate)?;
        self.stderr_equal = Check::of(first.stderr == candidate.stderr);
        Ok(if first.same(&candidate) {
            ByteVerdict::Identical
        } else {
            ByteVerdict::Differs(Difference::of(&first, &candidate))
        })
    }
}

fn run_case(case: ByteCase, arms: &Arms, timeout: Duration, guard: &IdleGuard, report: &ReportDir) -> ByteRow {
    let mut runs = CaseRuns {
        case: &case,
        arms,
        timeout,
        guard,
        report,
        records: Vec::new(),
        m1: None,
        stderr_equal: Check::Skipped,
    };
    let verdict = runs.decide().unwrap_or_else(|failed| failed);
    let CaseRuns { records, m1, stderr_equal, .. } = runs;
    ByteRow { case, runs: records, verdict, m1, stderr_equal }
}

/// The result of a byte pass.
#[derive(Clone, Debug)]
pub struct ByteReport {
    pub rows: Vec<ByteRow>,
}

impl ByteReport {
    /// Every case compared and identical.
    pub fn clean(&self) -> bool {
        !self.rows.is_empty() && self.rows.iter().all(ByteRow::identical)
    }

    fn count(&self, name: &str) -> usize {
        self.rows.iter().filter(|r| r.verdict.name() == name).count()
    }

    /// `byte pass: N lane/mode cases: ...`.
    pub fn summary(&self) -> String {
        format!(
            "byte pass: {} lane/mode cases, {} identical, {} differ, {} baseline unstable, {} failed",
            self.rows.len(),
            self.count(ByteVerdict::Identical.name()),
            self.count("DIFFERS"),
            self.count("baseline unstable"),
            self.count("failed"),
        )
    }

    pub fn tsv(&self) -> String {
        let mut out = ByteRow::header();
        for row in &self.rows {
            out.push_str(&row.tsv());
        }
        out
    }

    /// `bytes.md`: one table row per case.
    pub fn md(&self, baseline: &str, candidate: &str) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "# byte pass\n");
        let _ = writeln!(out, "- A: `{baseline}` (run twice per case)");
        let _ = writeln!(out, "- B: `{candidate}`");
        let _ = writeln!(
            out,
            "- untimed, `-w 1`; a case is identical when A is self-identical and B's stdout and exit status \
             equal A's byte for byte; stderr is reported, not decisive"
        );
        let _ = writeln!(out, "- {}\n", self.summary());
        let _ = writeln!(
            out,
            "| lane | mode | result | stdout bytes | verdict lines | SETTLED lines | stderr equal | detail |"
        );
        let _ = writeln!(out, "|---|---|---|---:|---:|---:|---|---|");
        for row in &self.rows {
            let m1 = row.m1.as_ref();
            let _ = writeln!(
                out,
                "| {} | `{}` | {} | {} | {} | {} | {} | {} |",
                row.case.lane.id,
                row.case.mode.label(),
                if row.identical() { row.verdict.name().to_string() } else { format!("**{}**", row.verdict.name()) },
                opt(row.record(ByteRun::FirstBaseline).and_then(|r| r.stdout_bytes)),
                opt(m1.map(|m| m.verdict_lines)),
                opt(m1.map(|m| m.settled_lines)),
                row.stderr_equal.cell(),
                non_empty(row.verdict.detail()).replace('|', "\\|"),
            );
        }
        out
    }
}

/// The cases of `lanes`: each lane in every mode, in manifest order.
pub fn cases(lanes: &[&'static Lane], report: &ReportDir) -> Result<Vec<ByteCase>, String> {
    let mut inputs = ByteInputs::new(report.dir().join(INPUTS_DIR));
    let mut out = Vec::new();
    for &lane in lanes {
        let input = inputs.of(lane)?;
        out.extend(ByteMode::ALL.map(|mode| ByteCase { lane, mode, input: input.clone() }));
    }
    Ok(out)
}

/// Runs the byte pass (the agreed inputs' digests are checked already) and
/// prints a line per case. `timeout_s` overrides every lane's timeout.
pub fn run_pass(
    cases: Vec<ByteCase>,
    arms: &Arms,
    timeout_s: Option<u64>,
    guard: &IdleGuard,
    report: &ReportDir,
) -> ByteReport {
    let rows = cases
        .into_iter()
        .map(|case| {
            let timeout = Duration::from_secs(timeout_s.unwrap_or(case.lane.timeout_s));
            let row = run_case(case, arms, timeout, guard, report);
            println!("{}", row.progress());
            row
        })
        .collect();
    ByteReport { rows }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::scale::guard::GuardMode;
    use crate::tools::scale::lanes::lanes_by_id;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn modes_are_main_input_bytes_modes_at_one_worker() {
        let r1 = lanes_by_id(&["R1"]).unwrap()[0];
        let input = ByteInput { path: PathBuf::from("/in/rc.log"), sha256: "x".into() };
        let args = |lane, mode| -> Vec<String> {
            let case = ByteCase { lane, mode, input: input.clone() };
            case.args().iter().map(|a| a.to_string_lossy().into_owned()).collect()
        };
        let file = args(r1, ByteMode::File);
        assert_eq!(file[1], "/in/rc.log");
        assert_eq!(file[2], "--sig-file");
        assert_eq!(file[4..], ["--tp-eq-ts", "-w", "1", "-t", "0", "-m", "1", "-S", "1"]);
        let n4 = lanes_by_id(&["N4"]).unwrap()[0];
        let stdin = args(n4, ByteMode::Stdin);
        assert_eq!(stdin[1], "--sig-file");
        // No lockstep `-l` and no input argument: the input is stdin.
        assert_eq!(stdin[3..], ["-w", "1", "-m", "1", "-S", "1"]);
    }

    #[test]
    fn first_difference_names_the_line_of_both_runs() {
        assert_eq!(LineDifference::of(b"a\nb\n", b"a\nb\n"), None);
        let (four, five) = ("SETTLED: Time point(s) 0-4", "SETTLED: Time point(s) 0-5");
        let d = LineDifference::of(format!("a\n{four}\nz\n").as_bytes(), format!("a\n{five}\nz\n").as_bytes()).unwrap();
        assert_eq!((d.line, d.left.as_str(), d.right.as_str()), (2, four, five));
        // One output a prefix of the other: the first missing line.
        let d = LineDifference::of(b"a\n", b"a\nb\n").unwrap();
        assert_eq!((d.line, d.left.as_str(), d.right.as_str(), d.bytes), (2, "<end of output>", "b", [2, 4]));
        let d = LineDifference::of(b"ab", b"abc").unwrap();
        assert_eq!((d.line, d.left.as_str(), d.right.as_str()), (1, "ab", "abc"));
        let long = "x".repeat(LINE_CAP + 10);
        let d = LineDifference::of(long.as_bytes(), b"y").unwrap();
        assert_eq!(d.left.chars().count(), LINE_CAP + 3);
    }

    /// A temporary directory with fake monitors (shell scripts) and a report directory.
    struct Bench {
        dir: PathBuf,
    }

    impl Bench {
        fn new(name: &str) -> Bench {
            let dir = std::env::temp_dir().join(format!("timelymon_scale_bytes_{}_{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Bench { dir }
        }

        fn script(&self, name: &str, body: &str) -> PathBuf {
            let path = self.dir.join(name);
            std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path
        }

        fn run(&self, baseline: PathBuf, candidate: PathBuf) -> ByteRow {
            let report = ReportDir::create(&self.dir.join("out")).unwrap();
            let input = self.dir.join("input");
            std::fs::write(&input, "a\n").unwrap();
            let case = ByteCase {
                lane: lanes_by_id(&["N4"]).unwrap()[0],
                mode: ByteMode::Stdin,
                input: ByteInput { path: input, sha256: "x".into() },
            };
            let guard = IdleGuard::new(GuardMode::Off, 1.0, Duration::ZERO);
            run_case(case, &Arms::new(baseline, Some(candidate)), Duration::from_secs(20), &guard, &report)
        }
    }

    impl Drop for Bench {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    const OUTPUT: &str = "printf \"('a'): Time point(s) 1\\nSETTLED: Time point(s) 0-1\\n\"";

    #[test]
    fn identical_runs_pass_and_count_the_settled_lines() {
        let bench = Bench::new("identical");
        // stdin is the input: the fake reads it like the monitor would.
        let a = bench.script("a", &format!("cat >/dev/null; {OUTPUT}; echo note >&2"));
        let b = bench.script("b", &format!("cat >/dev/null; {OUTPUT}; echo other note >&2"));
        let row = bench.run(a, b);
        assert_eq!(row.verdict, ByteVerdict::Identical);
        assert_eq!(row.m1.map(|m| (m.verdict_lines, m.settled_lines)), Some((1, 1)));
        assert_eq!(row.runs.iter().map(|r| r.run).collect::<Vec<_>>(), ByteRun::ALL);
        // stderr differs: reported, not decisive.
        assert_eq!(row.stderr_equal, Check::No);
        assert!(row.runs.iter().all(|r| r.stderr.as_ref().is_some_and(|p| p.is_file())));
        assert!(row.tsv().starts_with("N4\tN4_no_recopy\tstdin -m 1 -S 1\tidentical\t"), "{}", row.tsv());
    }

    #[test]
    fn a_settled_line_or_the_exit_status_alone_is_a_difference() {
        let bench = Bench::new("differs");
        let a = bench.script("a", OUTPUT);
        let b = bench.script("b", "printf \"('a'): Time point(s) 1\\nSETTLED: Time point(s) 0-2\\n\"");
        let row = bench.run(a.clone(), b);
        let ByteVerdict::Differs(d) = &row.verdict else { panic!("{:?}", row.verdict) };
        assert_eq!(d.status, None);
        assert_eq!(d.stdout.as_ref().map(|l| l.line), Some(2));
        let c = bench.script("c", &format!("{OUTPUT}; exit 3"));
        let row = Bench::new("differs_exit").run(a, c);
        let ByteVerdict::Differs(d) = &row.verdict else { panic!("{:?}", row.verdict) };
        assert_eq!(d.status, Some(["exit 0".to_string(), "exit 3".to_string()]));
        assert_eq!(d.stdout, None);
    }

    #[test]
    fn an_unstable_baseline_is_a_finding_and_the_candidate_does_not_run() {
        let bench = Bench::new("unstable");
        let counter = bench.dir.join("count");
        let marker = bench.dir.join("candidate_ran");
        let a = bench.script("a", &format!("echo x >> {0}; wc -l < {0}", counter.display()));
        let b = bench.script("b", &format!("touch {}", marker.display()));
        let row = bench.run(a, b);
        assert!(matches!(row.verdict, ByteVerdict::BaselineUnstable(_)), "{:?}", row.verdict);
        assert!(!row.identical());
        assert!(!marker.exists());
        assert_eq!(row.runs.len(), 2);
        let report = ByteReport { rows: vec![row] };
        assert!(!report.clean());
        assert!(report.summary().contains("1 baseline unstable"), "{}", report.summary());
    }

    #[test]
    fn a_missing_binary_fails_the_case() {
        let bench = Bench::new("missing");
        let row = bench.run(bench.dir.join("absent"), bench.dir.join("absent_too"));
        assert!(matches!(row.verdict, ByteVerdict::Failed { run: ByteRun::FirstBaseline, .. }), "{:?}", row.verdict);
        assert!(!ByteReport { rows: vec![row] }.clean());
        assert!(!ByteReport { rows: Vec::new() }.clean());
    }

    #[test]
    fn a_prefixed_input_is_read_through_one_stripped_copy() {
        let bench = Bench::new("stripped");
        let src = bench.dir.join("stream.prefixed");
        std::fs::write(&src, "17\tA(1)\n18\t>ELAPSED 0 @ 17<\nB(2)\n").unwrap();
        let dst = bench.dir.join("stream.prefixed.stripped");
        write_stripped(&src, &dst).unwrap();
        assert_eq!(std::fs::read_to_string(&dst).unwrap(), "A(1)\n>ELAPSED 0 @ 17<\nB(2)\n");
    }
}
