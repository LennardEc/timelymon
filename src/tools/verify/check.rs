//! The checks of one verify run and how its process ended:
//!
//! - [`SettledCheck`]: no verdict for a time point the run's output frontier
//!   already settled (the `-m 1` printer's SETTLED lines), per worker;
//! - [`RunRecord`]: what a child run hands its parent (verdict multiset,
//!   settled violations, the source guard, schedule statistics), as a file
//!   whose last line is `end`, so a crashed child is told apart from one that
//!   finished;
//! - [`ExitClass`]: how a child process ended, from its status and stderr.

use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use timely::dataflow::operators::capture::Event;
use timely::progress::frontier::MutableAntichain;
use timely::progress::Timestamp;

use super::cell::Cell;
use super::run::{record_verdicts, CapturedRun, OutputEvent};
use crate::operators::support::support_operators::format_record_ref;
use crate::progress::settled::SettledView;
use crate::progress::SourceCounters;
use crate::tools::verdicts::{Normalize, VerdictMultiset};
use crate::types::{Intervals, TDataTime};

/// A verdict a worker's output carried for a time point its output frontier
/// had already settled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledViolation {
    pub worker: usize,
    pub tp: usize,
    /// As the `-m 1` sink prints it.
    pub valuation: String,
    /// The message's stamp.
    pub stamp: TDataTime,
}

/// One worker's output frontier as its capture operator reported it, and the
/// settled set (the complement of the frontier's live stretches) derived from it
/// through the monitor's own reader of a frontier, `view`.
struct WorkerFrontier {
    frontier: MutableAntichain<TDataTime>,
    view: SettledView,
    settled: Vec<Intervals>,
}

impl WorkerFrontier {
    /// Timely's replay protocol: the minimum, held once.
    fn new() -> Self {
        let frontier = MutableAntichain::from_elem(TDataTime::minimum());
        let mut worker = WorkerFrontier { frontier, view: SettledView::new(), settled: Vec::new() };
        worker.reread();
        worker
    }

    fn advance(&mut self, changes: &[(TDataTime, i64)]) {
        self.frontier.update_iter(changes.iter().cloned());
        self.reread();
    }

    /// The settled set of the frontier as it now is.
    fn reread(&mut self) {
        self.view.reread([self.frontier.frontier()]);
        self.view.intervals_into(&mut self.settled);
    }

    /// `settled` is sorted and disjoint.
    fn is_settled(&self, tp: usize) -> bool {
        let i = self.settled.partition_point(|s| s.maximum_of() < tp);
        self.settled.get(i).is_some_and(|s| s.minimum_of() <= tp)
    }
}

/// No verdict after SETTLED. Per worker, the frontier starts at
/// `(TDataTime::minimum(), +1)` and takes each `Progress` event in capture
/// order; every payload time point of a `Messages` event that the settled set
/// already contains is a violation. Sound because the capture operator pushes
/// an activation's progress before its messages, and a message in flight
/// still holds the frontier at its stamp: a violation is exactly a payload
/// outside its stamp at a time point already announced as settled.
pub struct SettledCheck {
    per_worker: Vec<WorkerFrontier>,
    kept: Vec<SettledViolation>,
    total: u64,
}

impl SettledCheck {
    /// Violations kept verbatim; the rest are counted.
    pub const KEEP: usize = 1000;

    pub fn new(workers: usize) -> Self {
        SettledCheck { per_worker: (0..workers).map(|_| WorkerFrontier::new()).collect(), kept: Vec::new(), total: 0 }
    }

    /// One event of `worker`'s capture, in push order.
    pub fn observe(&mut self, worker: usize, event: &OutputEvent) {
        let w = &mut self.per_worker[worker];
        match event {
            Event::Progress(changes) => w.advance(changes),
            Event::Messages(stamp, data) => {
                for record in data {
                    for (tp, val) in record_verdicts(record) {
                        if w.is_settled(tp) {
                            self.total += 1;
                            if self.kept.len() < Self::KEEP {
                                self.kept.push(SettledViolation {
                                    worker,
                                    tp,
                                    valuation: format_record_ref(val),
                                    stamp: stamp.clone(),
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    /// The check over every worker's events.
    pub fn of_run(run: &CapturedRun) -> Self {
        let mut check = SettledCheck::new(run.events.len());
        for (worker, events) in run.events.iter().enumerate() {
            for event in events {
                check.observe(worker, event);
            }
        }
        check
    }

    pub fn total(&self) -> u64 {
        self.total
    }

    pub fn violations(&self) -> &[SettledViolation] {
        &self.kept
    }
}

/// How a run's process ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExitClass {
    Ok,
    /// stderr names a panic; `class` is its message line with every digit run
    /// replaced by `#` (never the file:line).
    Panic { class: String },
    /// Killed by a signal without a panic message.
    Abort { signal: i32 },
    /// The parent's deadline killed it.
    Timeout,
    /// A non-zero exit, or a zero exit without a complete record (`code` 0).
    Exit { code: i32 },
}

impl ExitClass {
    /// From what the parent observed: the exit status (`None` = killed at the
    /// deadline), the child's stderr and whether its record ended with `end`.
    pub fn of_child(status: Option<std::process::ExitStatus>, stderr: &str, record_complete: bool) -> ExitClass {
        use std::os::unix::process::ExitStatusExt;
        let Some(status) = status else { return ExitClass::Timeout };
        if let Some(class) = Self::panic_class(stderr) {
            return ExitClass::Panic { class };
        }
        if let Some(signal) = status.signal() {
            return ExitClass::Abort { signal };
        }
        match status.code() {
            Some(0) if record_complete => ExitClass::Ok,
            Some(code) => ExitClass::Exit { code },
            None => ExitClass::Exit { code: -1 },
        }
    }

    /// The first line after `panicked at <location>:` (the message), every
    /// digit run as `#`; the old one-line spelling `panicked at 'msg', loc`
    /// gives the text after `panicked at `.
    pub fn panic_class(stderr: &str) -> Option<String> {
        // `path:line:col`
        let is_location = |s: &str| {
            let mut parts = s.rsplitn(3, ':');
            let (col, line) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            let digits = |x: &str| !x.is_empty() && x.bytes().all(|b| b.is_ascii_digit());
            digits(col) && digits(line) && parts.next().is_some_and(|p| !p.is_empty())
        };
        let mut lines = stderr.lines();
        let head = lines.by_ref().find(|l| l.contains(" panicked at "))?;
        let message = match lines.next() {
            Some(next) if !next.trim().is_empty() && head.trim_end().ends_with(':') => next.trim(),
            _ => {
                let rest = head.split_once(" panicked at ").map_or("", |(_, rest)| rest.trim());
                match rest.rsplit_once(", ") {
                    Some((msg, loc)) if is_location(loc) => msg,
                    _ => rest,
                }
            }
        };
        let mut class = String::with_capacity(message.len());
        let mut in_digits = false;
        for c in message.chars() {
            if c.is_ascii_digit() {
                if !in_digits {
                    class.push('#');
                }
                in_digits = true;
            } else {
                in_digits = false;
                // Tabs and `+` would split TSV fields and signatures.
                class.push(if matches!(c, '\t' | '+') { ' ' } else { c });
            }
        }
        Some(class)
    }

    /// The failure kind for a cell signature; `None` for `Ok`.
    pub fn kind(&self) -> Option<String> {
        match self {
            ExitClass::Ok => None,
            ExitClass::Panic { class } => Some(format!("panic:{class}")),
            ExitClass::Abort { .. } => Some("abort".to_string()),
            ExitClass::Timeout => Some("timeout".to_string()),
            ExitClass::Exit { code } => Some(format!("exit:{code}")),
        }
    }

    /// `ok`, or the kind with the signal number for an abort.
    pub fn label(&self) -> String {
        match self {
            ExitClass::Abort { signal } => format!("abort:{signal}"),
            other => other.kind().unwrap_or_else(|| "ok".to_string()),
        }
    }
}

/// What a finished run reports: the line format `verify-run v2` (see
/// [`RunRecord::write`]). The parent reads it back; a file without its `end`
/// line belongs to a run that crashed.
#[derive(Clone, Debug, PartialEq)]
pub struct RunRecord {
    pub cell: Cell,
    pub workers: usize,
    pub seed: u64,
    /// `MonitorFlags::label`.
    pub flags: String,
    pub elapsed_s: f64,
    pub guard: SourceCounters,
    /// Numerically normalized (the oracle's spelling).
    pub verdicts: VerdictMultiset,
    /// The first [`SettledCheck::KEEP`].
    pub settled: Vec<SettledViolation>,
    pub settled_total: u64,
    pub island_claims: usize,
}

const RECORD_HEADER: &str = "verify-run v2";

/// A record field that may contain anything a valuation can: backslash,
/// newline and carriage return escaped, so every record line is one line.
fn escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\n', "\\n").replace('\r', "\\r")
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// A stamp as `lo-hi` (`top` for Top).
fn stamp_text(t: &TDataTime) -> String {
    t.bounds().map_or("top".to_string(), |(lo, hi)| format!("{lo}-{hi}"))
}

fn parse_stamp(s: &str) -> Option<TDataTime> {
    if s == "top" {
        return Some(TDataTime::Top);
    }
    let (lo, hi) = s.split_once('-')?;
    let (lo, hi) = (lo.parse().ok()?, hi.parse().ok()?);
    (lo <= hi).then(|| TDataTime::covering(lo, hi))
}

impl RunRecord {
    /// The checks of a captured run: its verdict multiset and the settled check.
    pub fn of_run(cell: Cell, seed: u64, flags: String, island_claims: usize, run: &CapturedRun) -> RunRecord {
        let mut verdicts = VerdictMultiset::default();
        for (tp, val) in run.verdicts() {
            verdicts.insert(tp, val, Normalize::Numeric);
        }
        let settled = SettledCheck::of_run(run);
        RunRecord {
            cell,
            workers: run.workers,
            seed,
            flags,
            elapsed_s: run.elapsed_s,
            guard: run.counters,
            verdicts,
            settled_total: settled.total(),
            settled: settled.kept,
            island_claims,
        }
    }

    /// ```text
    /// verify-run v2
    /// cell <key>
    /// workers <w>
    /// seed <u64>
    /// flags <label>
    /// elapsed_s <f64>
    /// guard <the SourceCounters fields>
    /// emitted <total>
    /// V\t<tp>\t<count>\t<valuation>          one per distinct verdict, sorted
    /// S\t<worker>\t<tp>\t<stamp>\t<valuation>  settled violations, the first 1,000
    /// S_total <n>
    /// schedule_island_claims <n>
    /// end
    /// ```
    pub fn write(&self, path: &Path) -> io::Result<()> {
        let mut out = io::BufWriter::new(std::fs::File::create(path)?);
        writeln!(out, "{RECORD_HEADER}")?;
        writeln!(out, "cell {}", self.cell.key())?;
        writeln!(out, "workers {}", self.workers)?;
        writeln!(out, "seed {}", self.seed)?;
        writeln!(out, "flags {}", self.flags)?;
        writeln!(out, "elapsed_s {}", self.elapsed_s)?;
        let guard: Vec<String> = self.guard.fields().iter().map(|f| f.to_string()).collect();
        writeln!(out, "guard {}", guard.join(" "))?;
        writeln!(out, "emitted {}", self.verdicts.total())?;
        for (key, count) in self.verdicts.iter() {
            writeln!(out, "V\t{}\t{count}\t{}", key.tp, escape(&key.valuation))?;
        }
        for v in &self.settled {
            writeln!(out, "S\t{}\t{}\t{}\t{}", v.worker, v.tp, stamp_text(&v.stamp), escape(&v.valuation))?;
        }
        writeln!(out, "S_total {}", self.settled_total)?;
        writeln!(out, "schedule_island_claims {}", self.island_claims)?;
        writeln!(out, "end")?;
        out.flush()
    }

    /// `Ok(None)` when the file is missing or has no `end` line: the run
    /// crashed before it finished. A malformed line is an error.
    pub fn read(path: &Path) -> Result<Option<RunRecord>, String> {
        let Ok(file) = std::fs::File::open(path) else { return Ok(None) };
        let lines: Vec<String> = BufReader::new(file)
            .lines()
            .collect::<Result<_, _>>()
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if lines.last().map(String::as_str) != Some("end") {
            return Ok(None);
        }
        let bad = |no: usize| format!("{}:{}: malformed record line `{}`", path.display(), no + 1, lines[no]);
        if lines.first().map(String::as_str) != Some(RECORD_HEADER) {
            return Err(format!("{}: not a `{RECORD_HEADER}` record", path.display()));
        }
        let mut record = RunRecord {
            cell: Cell::parse("in-order/first/none").expect("the reference cell"),
            workers: 0,
            seed: 0,
            flags: String::new(),
            elapsed_s: 0.0,
            guard: SourceCounters::default(),
            verdicts: VerdictMultiset::default(),
            settled: Vec::new(),
            settled_total: 0,
            island_claims: 0,
        };
        let mut emitted: Option<u64> = None;
        let mut seen_cell = false;
        for (no, line) in lines.iter().enumerate().take(lines.len() - 1).skip(1) {
            if let Some(rest) = line.strip_prefix("V\t") {
                let mut f = rest.splitn(3, '\t');
                let (Some(tp), Some(count), Some(val)) = (f.next(), f.next(), f.next()) else { return Err(bad(no)) };
                let (tp, count) = (tp.parse().map_err(|_| bad(no))?, count.parse().map_err(|_| bad(no))?);
                record.verdicts.insert_rendered(tp, &unescape(val), count);
                continue;
            }
            if let Some(rest) = line.strip_prefix("S\t") {
                let mut f = rest.splitn(4, '\t');
                let (Some(w), Some(tp), Some(stamp), Some(val)) = (f.next(), f.next(), f.next(), f.next()) else {
                    return Err(bad(no));
                };
                record.settled.push(SettledViolation {
                    worker: w.parse().map_err(|_| bad(no))?,
                    tp: tp.parse().map_err(|_| bad(no))?,
                    stamp: parse_stamp(stamp).ok_or_else(|| bad(no))?,
                    valuation: unescape(val),
                });
                continue;
            }
            let (name, value) = line.split_once(' ').ok_or_else(|| bad(no))?;
            match name {
                "cell" => {
                    record.cell = Cell::parse(value)?;
                    seen_cell = true;
                }
                "workers" => record.workers = value.parse().map_err(|_| bad(no))?,
                "seed" => record.seed = value.parse().map_err(|_| bad(no))?,
                "flags" => record.flags = value.to_string(),
                "elapsed_s" => record.elapsed_s = value.parse().map_err(|_| bad(no))?,
                "guard" => {
                    let fields: Vec<usize> =
                        value.split(' ').map(|f| f.parse().map_err(|_| bad(no))).collect::<Result<_, _>>()?;
                    let fields: [usize; SourceCounters::COUNT] = fields.try_into().map_err(|_| bad(no))?;
                    record.guard = SourceCounters::from_fields(fields);
                }
                "emitted" => emitted = Some(value.parse().map_err(|_| bad(no))?),
                "S_total" => record.settled_total = value.parse().map_err(|_| bad(no))?,
                "schedule_island_claims" => record.island_claims = value.parse().map_err(|_| bad(no))?,
                _ => return Err(bad(no)),
            }
        }
        if !seen_cell || record.workers == 0 {
            return Err(format!("{}: record without its cell or worker count", path.display()));
        }
        if emitted != Some(record.verdicts.total()) {
            return Err(format!(
                "{}: emitted {emitted:?} but the V lines add up to {}",
                path.display(),
                record.verdicts.total()
            ));
        }
        if (record.settled.len() as u64) > record.settled_total {
            return Err(format!("{}: more S lines than S_total", path.display()));
        }
        Ok(Some(record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::types::TransmissionRange;

    fn msg(stamp: TDataTime, tp: usize, v: i64) -> OutputEvent {
        Event::Messages(stamp, vec![(vec![Constant::Int(v)], vec![TransmissionRange::Single(tp)])])
    }

    /// The frontier settles tp 3 (live islands [0,2] and [4,MAX]).
    fn settle_three() -> OutputEvent {
        Event::Progress(vec![
            (TDataTime::minimum(), -1),
            (TDataTime::Interval(0, 2), 1),
            (TDataTime::Interval(4, usize::MAX), 1),
        ])
    }

    #[test]
    fn a_payload_at_a_settled_tp_is_a_violation() {
        let mut check = SettledCheck::new(1);
        check.observe(0, &msg(TDataTime::minimum(), 3, 7));
        assert_eq!(check.total(), 0, "nothing is settled at the start");
        check.observe(0, &settle_three());
        check.observe(0, &msg(TDataTime::Interval(0, usize::MAX), 3, 7));
        assert_eq!(check.total(), 1);
        let v = &check.violations()[0];
        assert_eq!((v.worker, v.tp, v.valuation.as_str()), (0, 3, "(7)"));
        check.observe(0, &msg(TDataTime::Interval(0, usize::MAX), 4, 8));
        check.observe(0, &msg(TDataTime::Interval(0, usize::MAX), 2, 8));
        assert_eq!(check.total(), 1, "tps 2 and 4 are live");
    }

    #[test]
    fn workers_are_tracked_independently() {
        let mut check = SettledCheck::new(2);
        check.observe(0, &settle_three());
        check.observe(1, &msg(TDataTime::minimum(), 3, 1));
        assert_eq!(check.total(), 0, "worker 1 has not settled tp 3");
        check.observe(0, &msg(TDataTime::minimum(), 3, 1));
        assert_eq!(check.total(), 1);
        assert_eq!(check.violations()[0].worker, 0);
        // The empty frontier settles everything.
        check.observe(1, &Event::Progress(vec![(TDataTime::minimum(), -1)]));
        check.observe(1, &msg(TDataTime::TimePoint(9), 9, 1));
        assert_eq!(check.total(), 2);
    }

    #[test]
    fn panic_classes_drop_locations_and_digits() {
        let new_style = "thread 'timely:work-3' panicked at src/operators/x.rs:120:9:\n\
                         assertion `left == right` failed: tp 17 above 12\n  left: 1\n";
        assert_eq!(
            ExitClass::panic_class(new_style).as_deref(),
            Some("assertion `left == right` failed: tp # above #")
        );
        let old_style = "thread 'main' panicked at 'index 4 out of range', src/a.rs:3:1\n";
        assert_eq!(ExitClass::panic_class(old_style).as_deref(), Some("'index # out of range'"));
        assert_eq!(ExitClass::panic_class("warning: 3 facts dropped\n"), None);
    }

    #[test]
    fn exit_classes() {
        use std::os::unix::process::ExitStatusExt;
        use std::process::ExitStatus;
        let panic = "thread 'timely:work-0' panicked at src/a.rs:1:1:\nboom 42\n";
        assert_eq!(ExitClass::of_child(Some(ExitStatus::from_raw(6)), panic, false), ExitClass::Panic { class: "boom #".into() });
        assert_eq!(ExitClass::of_child(Some(ExitStatus::from_raw(6)), "", false), ExitClass::Abort { signal: 6 });
        assert_eq!(ExitClass::of_child(None, panic, false), ExitClass::Timeout);
        assert_eq!(ExitClass::of_child(Some(ExitStatus::from_raw(2 << 8)), "", false), ExitClass::Exit { code: 2 });
        assert_eq!(ExitClass::of_child(Some(ExitStatus::from_raw(0)), "", false), ExitClass::Exit { code: 0 });
        assert_eq!(ExitClass::of_child(Some(ExitStatus::from_raw(0)), "", true), ExitClass::Ok);
        assert_eq!(ExitClass::Abort { signal: 6 }.kind().as_deref(), Some("abort"));
        assert_eq!(ExitClass::Abort { signal: 6 }.label(), "abort:6");
        assert_eq!(ExitClass::Ok.label(), "ok");
        assert_eq!(ExitClass::Panic { class: "x #".into() }.kind().as_deref(), Some("panic:x #"));
    }

    #[test]
    fn records_round_trip_and_a_missing_end_is_a_crash() {
        let dir = std::env::temp_dir().join(format!("verify_record_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("r.record");
        let mut verdicts = VerdictMultiset::default();
        verdicts.insert_rendered(3, "('a\tb',1)", 2);
        verdicts.insert_rendered(4, "('line\nbreak\\')", 1);
        let record = RunRecord {
            cell: Cell::parse("ooo-tuple/late/islands").unwrap(),
            workers: 4,
            seed: 17,
            flags: "tp-eq-ts".into(),
            elapsed_s: 0.125,
            guard: SourceCounters::from_fields([0, 1, 2, 3, 4, 5, 6]),
            verdicts,
            settled: vec![SettledViolation { worker: 2, tp: 3, valuation: "(1)".into(), stamp: TDataTime::Interval(0, 9) }],
            settled_total: 5,
            island_claims: 6,
        };
        record.write(&path).unwrap();
        assert_eq!(RunRecord::read(&path), Ok(Some(record.clone())));
        // Truncate before `end`.
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.trim_end().strip_suffix("end").unwrap()).unwrap();
        assert_eq!(RunRecord::read(&path), Ok(None));
        assert_eq!(RunRecord::read(&dir.join("absent.record")), Ok(None));
        std::fs::write(&path, "verify-run v2\ncell in-order/first/none\nworkers 1\nemitted 3\nend\n").unwrap();
        assert!(RunRecord::read(&path).unwrap_err().contains("emitted"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
