//! The files a scale run writes into its output directory:
//! `runs.tsv` (one row per process), `summary.tsv` and `summary.md` (per lane
//! and arm), `aa_band.tsv` (A/A runs) and `meta.tsv` (what was run, on what).
//! Every TSV cell is one line without tabs.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use super::guard::GuardState;
use super::lanes::Lane;
use super::plan::{Arm, Arms, PlannedProcess};
use super::runner::Termination;
use super::stats::{aa_band, outside_band, ratio, Summary};
use super::timing::{Metric, TimeL};
use crate::tools::verdicts::M1Stats;

/// A comparison that may not apply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Check {
    Yes,
    No,
    /// Nothing to compare with (no reference, or the comparison does not apply).
    Skipped,
}

impl Check {
    pub fn of(equal: bool) -> Check {
        if equal {
            Check::Yes
        } else {
            Check::No
        }
    }

    /// Several checks as one: `No` if any is `No`, `Yes` if there are some and
    /// all are `Yes`, else `Skipped`.
    pub fn all<I: IntoIterator<Item = Check>>(checks: I) -> Check {
        let mut any = false;
        let mut all_yes = true;
        for check in checks {
            match check {
                Check::No => return Check::No,
                Check::Yes => any = true,
                Check::Skipped => all_yes = false,
            }
        }
        if any && all_yes {
            Check::Yes
        } else {
            Check::Skipped
        }
    }

    pub fn cell(self) -> &'static str {
        match self {
            Check::Yes => "yes",
            Check::No => "NO",
            Check::Skipped => "-",
        }
    }
}

/// What a process printed on stdout, counted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerdictCounts {
    /// Verdict pairs with duplicates (canon.sh's first number).
    pub raw: u64,
    /// Distinct verdict pairs (canon.sh's second number).
    pub distinct: usize,
    pub m1: M1Stats,
}

/// One measured process, as `runs.tsv` records it.
#[derive(Clone, Debug)]
pub struct RunRow {
    pub planned: PlannedProcess,
    /// `A`, `B` or `A'`.
    pub arm_label: &'static str,
    pub binary: PathBuf,
    pub binary_sha256: String,
    pub start: String,
    pub guard: GuardState,
    pub termination: Termination,
    pub timed_out: bool,
    pub time: Option<TimeL>,
    pub verdicts: Option<VerdictCounts>,
    pub feed_lines: Option<u64>,
    pub equal_set: Check,
    pub equal_multiset: Check,
    pub equal_dev_a: Check,
    /// `ProcessOutcome::ok`.
    pub ok: bool,
    pub stderr: Option<PathBuf>,
    pub notes: String,
}

const RUN_COLUMNS: &[&str] = &[
    "index", "lane", "artifact", "arm", "rep", "warmup", "pair", "binary", "binary_sha256", "flags", "feed",
    "start_utc", "guard", "guard_clean", "waited_s", "load1", "load5", "foreign_before", "foreign_after",
    "exit", "signal", "timed_out", "wall_s", "user_s", "sys_s", "instructions", "cycles", "max_rss_bytes",
    "peak_footprint_bytes", "verdicts_raw", "verdicts_distinct", "settled_lines", "other_lines", "feed_lines",
    "equal_set", "equal_multiset", "equal_dev_a", "ok", "stderr", "notes",
];

/// One TSV cell: tabs and line breaks become spaces.
pub(super) fn cell<T: ToString>(value: T) -> String {
    value.to_string().replace(['\t', '\n', '\r'], " ")
}

pub(super) fn opt<T: ToString>(value: Option<T>) -> String {
    value.map_or_else(|| "-".to_string(), cell)
}

fn yes_no(b: bool) -> &'static str {
    if b {
        "yes"
    } else {
        "no"
    }
}

fn list_cell(items: &[String]) -> String {
    if items.is_empty() {
        "-".to_string()
    } else {
        cell(items.join(","))
    }
}

pub(super) fn tsv_line(cells: &[String]) -> String {
    let mut line = cells.join("\t");
    line.push('\n');
    line
}

impl RunRow {
    pub fn lane(&self) -> &'static Lane {
        self.planned.lane
    }

    pub fn header() -> String {
        tsv_line(&RUN_COLUMNS.iter().map(|c| c.to_string()).collect::<Vec<_>>())
    }

    pub fn tsv(&self) -> String {
        let p = &self.planned;
        let g = &self.guard;
        let t = self.time.as_ref();
        let v = self.verdicts.as_ref();
        let cells = vec![
            cell(p.index),
            cell(p.lane.id),
            cell(p.lane.artifact),
            cell(self.arm_label),
            cell(p.rep),
            cell(yes_no(p.warmup)),
            cell(if p.warmup { "-" } else { p.order.name() }),
            cell(self.binary.display()),
            cell(&self.binary_sha256),
            cell(p.lane.flags().collect::<Vec<_>>().join(" ")),
            cell(p.lane.feed.name()),
            cell(&self.start),
            cell(g.mode.name()),
            cell(yes_no(g.clean)),
            cell(g.waited_s),
            cell(format!("{:.2}", g.load.load1)),
            cell(format!("{:.2}", g.load.load5)),
            list_cell(&g.foreign_before),
            list_cell(&g.foreign_after),
            opt(self.termination.exit),
            opt(self.termination.signal),
            cell(yes_no(self.timed_out)),
            opt(t.map(|t| t.real_s)),
            opt(t.map(|t| t.user_s)),
            opt(t.map(|t| t.sys_s)),
            opt(t.map(|t| t.instructions)),
            opt(t.map(|t| t.cycles)),
            opt(t.map(|t| t.max_rss_bytes)),
            opt(t.map(|t| t.peak_footprint_bytes)),
            opt(v.map(|v| v.raw)),
            opt(v.map(|v| v.distinct)),
            opt(v.map(|v| v.m1.settled_lines)),
            opt(v.map(|v| v.m1.other_lines)),
            opt(self.feed_lines),
            cell(self.equal_set.cell()),
            cell(self.equal_multiset.cell()),
            cell(self.equal_dev_a.cell()),
            cell(yes_no(self.ok)),
            opt(self.stderr.as_ref().map(|p| p.display().to_string())),
            cell(if self.notes.is_empty() { "-" } else { &self.notes }),
        ];
        assert_eq!(cells.len(), RUN_COLUMNS.len(), "runs.tsv row and header disagree");
        tsv_line(&cells)
    }
}

/// The figures of one lane and arm over its measured (non-warm-up) processes.
#[derive(Clone, Debug)]
pub struct ArmSummary {
    pub label: &'static str,
    pub n: usize,
    /// Processes that ended cleanly; only these enter the figures.
    pub n_ok: usize,
    pub metrics: Vec<MetricSummary>,
    pub equal_set: Check,
    pub equal_multiset: Check,
    pub equal_dev_a: Check,
}

/// The summary of one metric (`None` without a clean process).
#[derive(Clone, Copy, Debug)]
pub struct MetricSummary {
    pub metric: Metric,
    pub summary: Option<Summary>,
}

impl ArmSummary {
    fn of(label: &'static str, rows: &[&RunRow]) -> ArmSummary {
        let clean: Vec<&TimeL> = rows.iter().filter(|r| r.ok).filter_map(|r| r.time.as_ref()).collect();
        let metrics = Metric::ALL
            .into_iter()
            .map(|metric| MetricSummary {
                metric,
                summary: Summary::of(&clean.iter().map(|t| metric.of(t)).collect::<Vec<f64>>()),
            })
            .collect();
        ArmSummary {
            label,
            n: rows.len(),
            n_ok: clean.len(),
            metrics,
            equal_set: Check::all(rows.iter().map(|r| r.equal_set)),
            equal_multiset: Check::all(rows.iter().map(|r| r.equal_multiset)),
            equal_dev_a: Check::all(rows.iter().map(|r| r.equal_dev_a)),
        }
    }

    pub fn summary(&self, metric: Metric) -> Option<&Summary> {
        self.metrics.iter().find(|m| m.metric == metric).and_then(|m| m.summary.as_ref())
    }

    fn spread_cell(&self, metric: Metric) -> String {
        fmt_fraction(self.summary(metric).and_then(|s| s.spread()))
    }
}

/// Both arms of one lane.
#[derive(Clone, Debug)]
pub struct LaneSummary {
    pub lane: &'static Lane,
    pub baseline: ArmSummary,
    pub candidate: ArmSummary,
}

impl LaneSummary {
    pub fn arm(&self, arm: Arm) -> &ArmSummary {
        match arm {
            Arm::Baseline => &self.baseline,
            Arm::Candidate => &self.candidate,
        }
    }

    /// candidate median / baseline median.
    pub fn ratio(&self, metric: Metric) -> Option<f64> {
        ratio(self.candidate.summary(metric)?.median, self.baseline.summary(metric)?.median)
    }

    /// max(|ratio - 1|, larger within-arm spread): meaningful for an A/A run.
    pub fn aa_band(&self, metric: Metric) -> Option<f64> {
        aa_band(self.baseline.summary(metric)?, self.candidate.summary(metric)?)
    }

    fn check(&self, of: fn(&ArmSummary) -> Check) -> Check {
        Check::all([of(&self.baseline), of(&self.candidate)])
    }
}

/// Groups the measured rows by lane (in first-seen order) and arm.
pub fn summarize(rows: &[RunRow], arms: &Arms) -> Vec<LaneSummary> {
    let mut lanes: Vec<&'static Lane> = Vec::new();
    for r in rows {
        if !lanes.iter().any(|l| l.id == r.lane().id) {
            lanes.push(r.lane());
        }
    }
    lanes
        .into_iter()
        .map(|lane| {
            let arm = |arm: Arm| {
                let of_arm: Vec<&RunRow> = rows
                    .iter()
                    .filter(|r| r.lane().id == lane.id && r.planned.arm == arm && !r.planned.warmup)
                    .collect();
                ArmSummary::of(arms.label(arm), &of_arm)
            };
            LaneSummary { lane, baseline: arm(Arm::Baseline), candidate: arm(Arm::Candidate) }
        })
        .collect()
}

fn fmt_value(metric: Metric, v: f64) -> String {
    match metric {
        Metric::Wall => format!("{v:.3}"),
        _ => format!("{v:.0}"),
    }
}

fn fmt_fraction(v: Option<f64>) -> String {
    v.map_or_else(|| "-".to_string(), |v| format!("{:.4}", v))
}

/// `summary.tsv`: one row per lane and arm; the ratio columns are filled in the
/// candidate's row.
pub fn summary_tsv(lanes: &[LaneSummary]) -> String {
    let mut header: Vec<String> = ["lane", "artifact", "arm", "n", "n_ok"].iter().map(|s| s.to_string()).collect();
    for m in Metric::ALL {
        for part in ["median", "min", "max", "spread", "ratio"] {
            header.push(format!("{}_{part}", m.name()));
        }
    }
    header.extend(["equal_set", "equal_multiset", "equal_dev_a"].iter().map(|s| s.to_string()));
    let mut out = tsv_line(&header);
    for lane in lanes {
        for arm in [Arm::Baseline, Arm::Candidate] {
            let summary = lane.arm(arm);
            let mut cells = vec![
                cell(lane.lane.id),
                cell(lane.lane.artifact),
                cell(summary.label),
                cell(summary.n),
                cell(summary.n_ok),
            ];
            for m in Metric::ALL {
                match summary.summary(m) {
                    Some(s) => {
                        cells.push(fmt_value(m, s.median));
                        cells.push(fmt_value(m, s.min));
                        cells.push(fmt_value(m, s.max));
                        cells.push(fmt_fraction(s.spread()));
                    }
                    None => cells.extend(std::iter::repeat_n("-".to_string(), 4)),
                }
                cells.push(if arm == Arm::Candidate { fmt_fraction(lane.ratio(m)) } else { "-".to_string() });
            }
            cells.extend([summary.equal_set, summary.equal_multiset, summary.equal_dev_a].map(|c| cell(c.cell())));
            assert_eq!(cells.len(), header.len(), "summary.tsv row and header disagree");
            out.push_str(&tsv_line(&cells));
        }
    }
    out
}

/// One lane and metric of a band table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct BandKey {
    lane: String,
    metric: &'static str,
}

/// The per-lane, per-metric bands of an A/A run (`aa_band.tsv`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct BandTable {
    bands: BTreeMap<BandKey, f64>,
}

const BAND_COLUMNS: &[&str] = &["lane", "metric", "band", "deviation", "spread_a", "spread_a_prime"];

impl BandTable {
    pub fn band(&self, lane: &str, metric: Metric) -> Option<f64> {
        self.bands.get(&BandKey { lane: lane.to_string(), metric: metric.name() }).copied()
    }

    /// The metrics of a lane whose ratio lies outside its band, as
    /// `<metric> <+x.xx>% > <band>%`.
    pub fn outside(&self, lane: &LaneSummary) -> Vec<String> {
        Metric::ALL
            .iter()
            .filter_map(|&m| {
                let r = lane.ratio(m)?;
                let w = self.band(lane.lane.id, m)?;
                outside_band(r, w).then(|| format!("{} {:+.2}% > {:.2}%", m.name(), (r - 1.0) * 100.0, w * 100.0))
            })
            .collect()
    }

    /// `aa_band.tsv` of an A/A run.
    pub fn aa_tsv(lanes: &[LaneSummary]) -> String {
        let mut out = tsv_line(&BAND_COLUMNS.iter().map(|c| c.to_string()).collect::<Vec<_>>());
        for lane in lanes {
            for m in Metric::ALL {
                let Some(band) = lane.aa_band(m) else { continue };
                let deviation = lane.ratio(m).map(|r| (r - 1.0).abs());
                out.push_str(&tsv_line(&[
                    cell(lane.lane.id),
                    cell(m.name()),
                    format!("{band:.6}"),
                    deviation.map_or_else(|| "-".to_string(), |d| format!("{d:.6}")),
                    lane.baseline.spread_cell(m),
                    lane.candidate.spread_cell(m),
                ]));
            }
        }
        out
    }

    /// Reads `aa_tsv`'s format (header first; unknown metrics are an error).
    pub fn read<R: BufRead>(r: R) -> io::Result<BandTable> {
        let invalid = |msg: String| io::Error::new(io::ErrorKind::InvalidData, msg);
        let mut table = BandTable::default();
        for (i, line) in r.lines().enumerate() {
            let line = line?;
            let fields: Vec<&str> = line.split('\t').collect();
            if i == 0 {
                if fields.first() != Some(&"lane") {
                    return Err(invalid(format!("band file: header expected, got `{line}`")));
                }
                continue;
            }
            let [lane, metric, band, ..] = fields.as_slice() else {
                return Err(invalid(format!("band file: short line `{line}`")));
            };
            let metric = Metric::parse(metric).ok_or_else(|| invalid(format!("band file: metric `{metric}`")))?;
            let band: f64 = band.parse().map_err(|e| invalid(format!("band file: `{line}`: {e}")))?;
            table.bands.insert(BandKey { lane: lane.to_string(), metric: metric.name() }, band);
        }
        Ok(table)
    }
}

/// What `summary.md` says about the run as a whole.
#[derive(Clone, Debug)]
pub struct SummaryHeader {
    pub title: String,
    pub baseline: String,
    pub candidate: String,
    pub aa: bool,
    pub notes: Vec<String>,
}

/// `summary.md`: per lane the medians and spreads, the ratios, verdict
/// equality and, with a band table, the metrics outside their band.
pub fn summary_md(header: &SummaryHeader, lanes: &[LaneSummary], band: Option<&BandTable>) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# {}\n", header.title);
    let a = "A";
    let b = if header.aa { "A'" } else { "B" };
    let _ = writeln!(out, "- {a}: `{}`", header.baseline);
    let _ = writeln!(out, "- {b}: `{}`{}", header.candidate, if header.aa { " (A/A: the same binary)" } else { "" });
    for note in &header.notes {
        let _ = writeln!(out, "- {note}");
    }
    let _ = writeln!(out);
    let _ = write!(out, "| lane | n {a}/{b} (ok) | instructions {a} | spread {a} | spread {b} |");
    for m in Metric::ALL {
        let _ = write!(out, " {} ratio |", m.name());
    }
    let _ = writeln!(out, " verdicts set/multiset | dev a | band |");
    let _ = write!(out, "|---|---|---:|---:|---:|");
    for _ in Metric::ALL {
        let _ = write!(out, "---:|");
    }
    let _ = writeln!(out, "---|---|---|");
    for lane in lanes {
        let instr = lane
            .baseline
            .summary(Metric::Instructions)
            .map_or_else(|| "-".to_string(), |s| fmt_value(Metric::Instructions, s.median));
        let band_cell = match band {
            None => "-".to_string(),
            Some(table) => {
                let out_of_band = table.outside(lane);
                if out_of_band.is_empty() {
                    "inside".to_string()
                } else {
                    format!("**OUTSIDE**: {}", out_of_band.join("; "))
                }
            }
        };
        let _ = write!(
            out,
            "| {} | {}/{} ({}/{}) | {} | {} | {} |",
            lane.lane.id,
            lane.baseline.n,
            lane.candidate.n,
            lane.baseline.n_ok,
            lane.candidate.n_ok,
            instr,
            lane.baseline.spread_cell(Metric::Instructions),
            lane.candidate.spread_cell(Metric::Instructions),
        );
        for m in Metric::ALL {
            let _ = write!(out, " {} |", fmt_fraction(lane.ratio(m)));
        }
        let _ = writeln!(
            out,
            " {}/{} | {} | {} |",
            lane.check(|a| a.equal_set).cell(),
            lane.check(|a| a.equal_multiset).cell(),
            lane.check(|a| a.equal_dev_a).cell(),
            band_cell
        );
    }
    out
}

/// One `meta.tsv` line.
#[derive(Clone, Debug)]
struct MetaRow {
    key: String,
    value: String,
}

/// `meta.tsv`: `key\tvalue` lines in insertion order.
#[derive(Clone, Debug, Default)]
pub struct Meta {
    rows: Vec<MetaRow>,
}

impl Meta {
    pub fn add<V: ToString>(&mut self, key: &str, value: V) {
        self.rows.push(MetaRow { key: cell(key), value: cell(value) });
    }

    pub fn tsv(&self) -> String {
        let mut out = tsv_line(&["key".to_string(), "value".to_string()]);
        for row in &self.rows {
            out.push_str(&tsv_line(&[row.key.clone(), row.value.clone()]));
        }
        out
    }
}

/// The output directory of a scale run: `runs.tsv` (appended lane by lane, so
/// a long run leaves its finished lanes behind), the per-process `time/` and
/// `stderr/` files, and the summary files written at the end.
pub struct ReportDir {
    dir: PathBuf,
    runs: File,
    written: Vec<PathBuf>,
}

impl ReportDir {
    /// Creates `dir` with `time/` and `stderr/` and starts `runs.tsv`. An
    /// existing non-empty directory is refused, so runs never mix.
    pub fn create(dir: &Path) -> Result<ReportDir, String> {
        if dir.is_dir() && std::fs::read_dir(dir).map_or(false, |mut d| d.next().is_some()) {
            return Err(format!("--out {} exists and is not empty", dir.display()));
        }
        for sub in [dir.to_path_buf(), dir.join("time"), dir.join("stderr")] {
            std::fs::create_dir_all(&sub).map_err(|e| format!("{}: {e}", sub.display()))?;
        }
        let path = dir.join("runs.tsv");
        let mut runs = File::create(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        runs.write_all(RunRow::header().as_bytes()).map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(ReportDir { dir: dir.to_path_buf(), runs, written: vec![path] })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// `time/<stem>.time`, the meter's output file of one process.
    pub fn time_file(&self, stem: &str) -> PathBuf {
        self.dir.join("time").join(format!("{stem}.time"))
    }

    /// `stderr/<stem>.stderr`, the stderr of one process.
    pub fn stderr_file(&self, stem: &str) -> PathBuf {
        self.dir.join("stderr").join(format!("{stem}.stderr"))
    }

    pub fn append_runs(&mut self, rows: &[RunRow]) -> io::Result<()> {
        for row in rows {
            self.runs.write_all(row.tsv().as_bytes())?;
        }
        self.runs.flush()
    }

    /// Writes `text` to `<dir>/<name>`.
    pub fn write(&mut self, name: &str, text: &str) -> io::Result<()> {
        let path = self.dir.join(name);
        File::create(&path)?.write_all(text.as_bytes())?;
        self.written.push(path);
        Ok(())
    }

    /// `runs.tsv` and every file `write` wrote.
    pub fn written(&self) -> &[PathBuf] {
        &self.written
    }
}

/// `YYYY-MM-DDTHH:MM:SSZ` of a system time (UTC; no time-zone database needed).
pub fn utc_iso(t: SystemTime) -> String {
    let secs = t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs()) as i64;
    let days = secs.div_euclid(86_400);
    let of_day = secs.rem_euclid(86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        of_day / 3600,
        (of_day % 3600) / 60,
        of_day % 60
    )
}

/// The report directory name: `<unix millis>_<pid>` (verify's report stamp).
pub fn stamp(t: SystemTime) -> String {
    format!("{}_{}", t.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis()), std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::scale::guard::{GuardMode, LoadAverage};
    use crate::tools::scale::lanes::lanes_by_id;
    use crate::tools::scale::plan::Plan;
    use std::time::Duration;

    fn row(arm: Arm, warmup: bool, instructions: u64, equal: Check) -> RunRow {
        let mut planned = Plan::build(&lanes_by_id(&["R2"]).unwrap(), 0, 1, 1).items()[0];
        planned.arm = arm;
        planned.warmup = warmup;
        RunRow {
            planned,
            arm_label: Arms::new(PathBuf::from("/bin/x"), None).label(arm),
            binary: PathBuf::from("/bin/x"),
            binary_sha256: "0".repeat(64),
            start: "2026-10-16T00:00:00Z".into(),
            guard: GuardState {
                mode: GuardMode::Record,
                waited_s: 0,
                load: LoadAverage { load1: 1.0, load5: 1.0 },
                foreign_before: vec!["1:cargo".into()],
                foreign_after: Vec::new(),
                clean: false,
            },
            termination: Termination { exit: Some(0), signal: None },
            timed_out: false,
            time: Some(TimeL {
                real_s: 1.0,
                user_s: 1.0,
                sys_s: 0.0,
                max_rss_bytes: 100,
                instructions,
                cycles: instructions,
                peak_footprint_bytes: 100,
            }),
            verdicts: Some(VerdictCounts { raw: 3, distinct: 2, m1: M1Stats::default() }),
            feed_lines: None,
            equal_set: equal,
            equal_multiset: equal,
            equal_dev_a: Check::Skipped,
            ok: true,
            stderr: None,
            notes: "a\tb".into(),
        }
    }

    #[test]
    fn checks_combine() {
        assert_eq!(Check::all([]), Check::Skipped);
        assert_eq!(Check::all([Check::Yes, Check::Yes]), Check::Yes);
        assert_eq!(Check::all([Check::Yes, Check::Skipped]), Check::Skipped);
        assert_eq!(Check::all([Check::Skipped, Check::Yes]), Check::Skipped);
        assert_eq!(Check::all([Check::Skipped, Check::No, Check::Yes]), Check::No);
    }

    #[test]
    fn run_rows_match_the_header_and_have_no_stray_tabs() {
        let header = RunRow::header();
        let line = row(Arm::Baseline, false, 10, Check::Yes).tsv();
        assert_eq!(header.split('\t').count(), line.split('\t').count());
        assert!(line.ends_with("a b\n"));
        assert!(line.contains("\t1:cargo\t-\t"), "{line}");
    }

    #[test]
    fn summaries_ignore_warmups_and_give_ratios_and_bands() {
        let rows = vec![
            row(Arm::Baseline, true, 1, Check::Yes),
            row(Arm::Baseline, false, 100, Check::Yes),
            row(Arm::Baseline, false, 102, Check::Yes),
            row(Arm::Candidate, false, 104, Check::Yes),
            row(Arm::Candidate, false, 106, Check::No),
        ];
        let arms = Arms::new(PathBuf::from("/bin/x"), None);
        let lanes = summarize(&rows, &arms);
        assert_eq!(lanes.len(), 1);
        let lane = &lanes[0];
        assert_eq!((lane.baseline.n, lane.candidate.n), (2, 2));
        assert_eq!((lane.baseline.label, lane.candidate.label), ("A", "A'"));
        assert!((lane.ratio(Metric::Instructions).unwrap() - 105.0 / 101.0).abs() < 1e-12);
        assert_eq!(lane.candidate.equal_set, Check::No);
        assert_eq!(lane.baseline.equal_set, Check::Yes);

        let band_tsv = BandTable::aa_tsv(&lanes);
        let table = BandTable::read(band_tsv.as_bytes()).unwrap();
        let band = table.band("R2", Metric::Instructions).unwrap();
        assert!((band - (105.0 / 101.0 - 1.0)).abs() < 1e-6);
        assert!(table.band("R1", Metric::Instructions).is_none());

        let tsv = summary_tsv(&lanes);
        assert_eq!(tsv.lines().count(), 3);
        let header = SummaryHeader {
            title: "t".into(),
            baseline: "/bin/x".into(),
            candidate: "/bin/x".into(),
            aa: true,
            notes: Vec::new(),
        };
        let tight = BandTable::read("lane\tmetric\tband\nR2\tinstructions\t0.001\n".as_bytes()).unwrap();
        let md = summary_md(&header, &lanes, Some(&tight));
        assert!(md.contains("**OUTSIDE**: instructions +3.96% > 0.10%"), "{md}");
        assert!(md.contains("| NO/NO |"), "{md}");
        let columns = |line: &str| line.matches('|').count();
        let table_lines: Vec<&str> = md.lines().filter(|l| l.starts_with('|')).collect();
        assert!(table_lines.iter().all(|l| columns(l) == columns(table_lines[0])), "{md}");
    }

    #[test]
    fn band_files_are_validated() {
        assert!(BandTable::read("x\ty\n".as_bytes()).is_err());
        assert!(BandTable::read("lane\tmetric\tband\nR1\tbogus\t0.1\n".as_bytes()).is_err());
        assert!(BandTable::read("lane\tmetric\tband\nR1\n".as_bytes()).is_err());
    }

    #[test]
    fn report_dir_must_be_new_or_empty() {
        let dir = std::env::temp_dir().join(format!("timelymon_scale_out_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut report = ReportDir::create(&dir).unwrap();
        assert!(dir.join("time").is_dir() && dir.join("stderr").is_dir());
        assert_eq!(report.time_file("0001_R2_baseline"), dir.join("time/0001_R2_baseline.time"));
        report.append_runs(&[row(Arm::Baseline, false, 10, Check::Yes)]).unwrap();
        report.write("meta.tsv", "key\tvalue\n").unwrap();
        assert_eq!(report.written(), [dir.join("runs.tsv"), dir.join("meta.tsv")]);
        assert_eq!(std::fs::read_to_string(dir.join("runs.tsv")).unwrap().lines().count(), 2);
        assert!(ReportDir::create(&dir).is_err(), "an existing run directory is refused");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn utc_dates() {
        assert_eq!(utc_iso(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(utc_iso(UNIX_EPOCH + Duration::from_secs(951_782_400)), "2000-02-29T00:00:00Z");
        assert_eq!(utc_iso(UNIX_EPOCH + Duration::from_secs(1_789_247_519)), "2026-09-12T21:11:59Z");
    }
}
