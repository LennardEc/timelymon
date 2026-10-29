//! The VeriMon oracle (moved from `src/bin/verify.rs`). A trace outside the
//! timestamp contract may leave time points without a timestamp, and a
//! monitor must then emit exactly what holds for every timestamp they can
//! still get; a trace in contract has one completion. VeriMon needs a
//! timestamp on every time point, so it runs once per [`Completion`] of the trace (each
//! such time point given one timestamp its neighbours allow, all
//! combinations, see [`Completions`]), every run cached on disk by
//! (MonPoly formula, signature, trace, completion); the expected verdicts are
//! those every completion agrees on ([`CertainVerdicts`]); over
//! `--oracle-max-completions` VeriMon does not apply ([`VeriMonOracle`]).
//! The MonPoly logs are written from the [`Trace`].

use std::collections::BTreeMap;
use std::fs;
use std::hash::Hasher;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use super::process::run_with_deadline;
use super::trace::{Trace, TraceFormat};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::parser::csv_parser::parse_verimon_results;
use crate::parser::formula_syntax_tree::{Arg, Constant, Formula};
use crate::tools::shared_functions::write_data_file;
use crate::tools::stable_hash::Fnv1a;
use crate::tools::verdicts::{Normalize, VerdictMultiset};

/// Which trace tp the MonPoly log's first line is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleTpBase {
    /// Line k is tp k (MonPoly numbers time points by line).
    Zero,
    /// Line 0 is the trace's smallest tp; the oracle's tps are shifted back.
    /// For traces numbered by unix second.
    Min,
}

impl OracleTpBase {
    pub fn name(self) -> &'static str {
        match self {
            OracleTpBase::Zero => "zero",
            OracleTpBase::Min => "min",
        }
    }

    pub fn parse(s: &str) -> Option<OracleTpBase> {
        [OracleTpBase::Zero, OracleTpBase::Min].into_iter().find(|b| b.name() == s.trim())
    }

    /// The trace tp of MonPoly line 0.
    pub fn origin(self, trace: &Trace) -> usize {
        match self {
            OracleTpBase::Zero => 0,
            OracleTpBase::Min => trace.min_tp().unwrap_or(0),
        }
    }
}

/// Which oracles a subject allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleChoice {
    /// VeriMon when the trace is small enough and the binary exists, and the
    /// invariance oracle.
    Auto,
    /// Only permutation invariance (VeriMon is too slow on the trace).
    InvarianceOnly,
}

/// The oracles the command line asks for (`--oracle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleMode {
    /// Invariance always; VeriMon when the subject allows it, the trace has at
    /// most `--oracle-max-facts` facts and the binary exists.
    Auto,
    /// VeriMon only (verify's historical oracle).
    VeriMon,
    Invariance,
    /// Both; VeriMon is required.
    Both,
    /// Neither: only the run's own checks (exit, settled, guard).
    None,
}

/// The oracles one subject runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OracleUse {
    pub verimon: bool,
    pub invariance: bool,
}

impl OracleMode {
    pub fn name(self) -> &'static str {
        match self {
            OracleMode::Auto => "auto",
            OracleMode::VeriMon => "verimon",
            OracleMode::Invariance => "invariance",
            OracleMode::Both => "both",
            OracleMode::None => "none",
        }
    }

    pub fn parse(s: &str) -> Option<OracleMode> {
        [OracleMode::Auto, OracleMode::VeriMon, OracleMode::Invariance, OracleMode::Both, OracleMode::None]
            .into_iter()
            .find(|m| m.name() == s.trim())
    }

    /// The oracles for a subject with `facts` facts; `available`: the VeriMon
    /// binary exists or a pre-computed oracle file is given. An explicit
    /// VeriMon request without it is an error; `auto` falls back to invariance.
    pub fn resolve(self, choice: OracleChoice, facts: usize, max_facts: usize, available: bool) -> Result<OracleUse, String> {
        let required = |what: &str| -> Result<(), String> {
            if available {
                Ok(())
            } else {
                Err(format!("--oracle {what} needs VeriMon, which is not available (pass --verimon or --oracle-file)"))
            }
        };
        Ok(match self {
            OracleMode::None => OracleUse { verimon: false, invariance: false },
            OracleMode::Invariance => OracleUse { verimon: false, invariance: true },
            OracleMode::VeriMon => {
                required("verimon")?;
                OracleUse { verimon: true, invariance: false }
            }
            OracleMode::Both => {
                required("both")?;
                OracleUse { verimon: true, invariance: true }
            }
            OracleMode::Auto => OracleUse {
                verimon: choice == OracleChoice::Auto && facts <= max_facts && available,
                invariance: true,
            },
        })
    }
}

/// Everything an oracle depends on, and where it is cached.
pub struct OracleSpec<'a> {
    pub monpoly_formula: &'a str,
    pub sig: &'a Path,
    pub trace: &'a Trace,
    /// A MonPoly-format twin of the log; converted from the trace when absent
    /// or when the trace leaves time points without a timestamp (a twin is
    /// one completion only).
    pub verimon_log: Option<&'a Path>,
    pub verimon: &'a Path,
    pub report_dir: &'a Path,
    /// Regenerate even if cached.
    pub regenerate: bool,
    pub timeout: Option<Duration>,
    pub base: OracleTpBase,
}

/// FNV-1a over the identifying inputs; stable across runs, no extra deps.
/// The log CONTENT is part of the key: hashing paths alone silently reused a
/// stale oracle whenever a trace file was regenerated in place (observed
/// 2026-07-16 while minimizing soak failures: a rewritten log diffed against
/// the previous content's verdicts). A prefix, the prefixed format, the
/// `min` base and the timestamps a completion gives the time points without
/// one are appended only when used, so the keys of existing caches stay
/// valid; a prefix hashes only the lines it reads.
pub fn cache_key(spec: &OracleSpec, completion: &Completion) -> u64 {
    let mut h = Fnv1a::default();
    let src = spec.trace.source();
    let eat_file = |h: &mut Fnv1a, path: &Path, lines: Option<usize>| {
        let Ok(f) = fs::File::open(path) else { return };
        let mut r = BufReader::new(f);
        match lines {
            None => {
                let mut buf = [0u8; 1 << 16];
                while let Ok(n) = r.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    h.write(&buf[..n]);
                }
            }
            Some(n) => {
                let mut line = Vec::new();
                for _ in 0..n {
                    line.clear();
                    match r.read_until(b'\n', &mut line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => h.write(&line),
                    }
                }
            }
        }
    };
    h.write(spec.monpoly_formula.as_bytes());
    h.write(spec.sig.to_string_lossy().as_bytes());
    h.write(src.path.to_string_lossy().as_bytes());
    eat_file(&mut h, &src.path, src.prefix_lines);
    let verimon_path = spec.verimon_log.map(|p| p.to_string_lossy().to_string()).unwrap_or_default();
    h.write(verimon_path.as_bytes());
    if let Some(p) = spec.verimon_log {
        eat_file(&mut h, p, None);
    }
    if let Some(n) = src.prefix_lines {
        h.write(format!("prefix={n}").as_bytes());
    }
    if src.format != TraceFormat::Csv {
        h.write(format!("format={}", src.format.name()).as_bytes());
    }
    if spec.base != OracleTpBase::Zero {
        h.write(format!("base={}", spec.base.name()).as_bytes());
    }
    if !completion.open().is_empty() {
        let given: Vec<String> = completion.open().iter().map(|(tp, ts)| format!("{tp}@{ts}")).collect();
        h.write(format!("completion={}", given.join(",")).as_bytes());
    }
    h.finish()
}

/// Render a data fact for a MonPoly log. Data facts only carry constants.
pub fn monpoly_tuple(fact: &Formula) -> Result<(String, String), String> {
    fn cst(c: &Constant) -> String {
        match c {
            Constant::Int(i) => i.to_string(),
            Constant::Str(s) => format!("\"{}\"", s),
            Constant::Flt(d) => format!("{:?}", d),
        }
    }
    match fact {
        Formula::Fact(name, args) => {
            let rendered: Result<Vec<String>, String> = args
                .iter()
                .map(|a| match a {
                    Arg::Cst(c) => Ok(cst(c)),
                    Arg::Var(v) => Err(format!("data fact {name} carries variable {v}; cannot convert to a MonPoly log")),
                })
                .collect();
            Ok((name.clone(), format!("({})", rendered?.join(","))))
        }
        Formula::CstFact(name, args) => {
            let rendered: Vec<String> = args.iter().map(cst).collect();
            Ok((name.clone(), format!("({})", rendered.join(","))))
        }
        other => Err(format!("unexpected non-fact trace entry {other:?}")),
    }
}

/// How many completions a trace has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompletionCount {
    Finite(u64),
    /// A time point after the last timestamp can take any larger one, or the
    /// number does not fit in 64 bits.
    Unbounded,
}

impl CompletionCount {
    /// At most `cap` completions.
    pub fn within(self, cap: usize) -> bool {
        matches!(self, CompletionCount::Finite(n) if n <= cap as u64)
    }

    /// The number, or `unbounded`.
    pub fn render(self) -> String {
        match self {
            CompletionCount::Finite(n) => n.to_string(),
            CompletionCount::Unbounded => "unbounded".to_string(),
        }
    }

    fn times(self, other: CompletionCount) -> CompletionCount {
        match (self, other) {
            (CompletionCount::Finite(a), CompletionCount::Finite(b)) => {
                a.checked_mul(b).map_or(CompletionCount::Unbounded, CompletionCount::Finite)
            }
            _ => CompletionCount::Unbounded,
        }
    }
}

/// `n` choose `k`, `None` beyond 64 bits.
fn binomial(n: u64, k: u64) -> Option<u64> {
    let k = k.min(n - k);
    let mut r: u128 = 1;
    for i in 1..=k {
        // r is (n - k + i - 1) choose (i - 1): the product divides exactly.
        r = r * u128::from(n - k + i) / u128::from(i);
        if r > u128::from(u64::MAX) {
            return None;
        }
    }
    Some(r as u64)
}

/// The largest interval bound of a formula, when every interval of it has
/// an upper bound.
///
/// The rule it carries: a formula whose every interval has an upper bound,
/// the largest of all its bounds being B, cannot tell two timestamp
/// differences above B apart. A difference d > B lies in none of its
/// intervals, and every temporal operator reads the timestamps only through
/// whether the difference of two of them lies in its interval; whether a
/// window has closed (VeriMon emits a future verdict once a later timestamp
/// lies beyond it) is such a test too. So the verdicts, VeriMon's output
/// included, depend on a completion only through min(ts(q) - ts(p), B + 1)
/// for every pair of time points p <= q.
///
/// Lowering every gap between two consecutive time points that is above
/// B + 1 to B + 1 keeps all of these: a difference across a lowered gap is
/// at least that gap, above B before and at least B + 1 after, and every
/// other difference is unchanged. Lowering the gaps of an open run at an end
/// of the trace gives another completion: after the last timestamp T, a run
/// of `len` time points then ends by T + len (B + 1); before the first
/// timestamp F, it starts at F - len (B + 1) or higher (timestamps there
/// only rise, so they stay at least 0). Every completion thus has one with
/// the same verdicts inside these bounds, and the completions inside them
/// have exactly the verdict sets of all completions: the same intersection
/// and the same union. A formula with an unbounded interval keeps the open
/// bounds (from 0 below the first timestamp, none above the last).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntervalHorizon {
    /// Every interval has an upper bound, and B is the largest bound (0
    /// without intervals).
    Bounded(usize),
    /// An interval without an upper bound, or a formula verify does not read
    /// (an oracle formula other than the monitor's).
    Unbounded,
}

impl IntervalHorizon {
    pub fn of(formula: &Formula) -> IntervalHorizon {
        fn largest(f: &Formula) -> Option<usize> {
            use Formula::*;
            match f {
                True | False | VALUE | CstFact(..) | Fact(..) | Equals(..) => Some(0),
                Not(a) | Exists(_, a) | Aggregation(_, _, _, _, a) => largest(a),
                Conj(a, b) | Disj(a, b) | AntiConj(a, b) | LetSimple(_, _, a, b) | LetPast(_, _, a, b) => {
                    Some(largest(a)?.max(largest(b)?))
                }
                Since(a, b, i) | Until(a, b, i) | NegSince(a, b, i) | NegUntil(a, b, i) => {
                    Some(i.get_end()?.max(largest(a)?).max(largest(b)?))
                }
                Once(a, i) | Eventually(a, i) | Next(a, i) | Prev(a, i) => Some(i.get_end()?.max(largest(a)?)),
                FormulaError(_) => None,
            }
        }
        largest(formula).map_or(IntervalHorizon::Unbounded, IntervalHorizon::Bounded)
    }

    /// How far the timestamps of an open run of `len` time points at an end
    /// of the trace need to reach from its timestamped neighbour, len (B + 1);
    /// `None` when unbounded (or beyond `usize`).
    fn reach(self, len: usize) -> Option<usize> {
        match self {
            IntervalHorizon::Bounded(b) => b.checked_add(1)?.checked_mul(len),
            IntervalHorizon::Unbounded => None,
        }
    }
}

/// Consecutive time points the trace gives no timestamp, and the timestamps
/// they can take, never decreasing: from the timestamp before them up to the
/// one after them. Before the first timestamp they start at 0, after the
/// last they have no bound, unless the formula's [`IntervalHorizon`] bounds
/// how far they need to reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OpenRun {
    /// Where the first of them is in [`Completions::timestamps`].
    start: usize,
    len: usize,
    lo: usize,
    hi: Option<usize>,
}

impl OpenRun {
    /// The non-decreasing sequences of `len` timestamps in `lo..=hi`:
    /// `hi - lo + len` choose `len`.
    fn count(&self) -> CompletionCount {
        let Some(hi) = self.hi else { return CompletionCount::Unbounded };
        binomial((hi - self.lo + self.len) as u64, self.len as u64).map_or(CompletionCount::Unbounded, CompletionCount::Finite)
    }

    fn slots(&self) -> std::ops::Range<usize> {
        self.start..self.start + self.len
    }
}

/// One completion: a timestamp for every time point of the oracle's MonPoly
/// log, from its origin to the trace's largest tp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Completion {
    origin: usize,
    timestamps: Vec<usize>,
    /// The time points the trace gives no timestamp, each with the one this
    /// completion gives it, in tp order.
    open: Vec<(usize, usize)>,
}

impl Completion {
    /// The tp of the log's first line.
    pub fn origin(&self) -> usize {
        self.origin
    }

    /// The tp of the log's last line.
    pub fn last_tp(&self) -> usize {
        self.origin + self.timestamps.len() - 1
    }

    pub fn timestamp(&self, tp: usize) -> usize {
        self.timestamps[tp - self.origin]
    }

    /// `(tp, timestamp)` of every time point the trace gives no timestamp.
    pub fn open(&self) -> &[(usize, usize)] {
        &self.open
    }
}

/// Every completion of a trace: each time point the trace gives no timestamp
/// takes every timestamp between its nearest timestamped neighbours,
/// timestamps never decreasing along tps, in all combinations. Below the
/// first timestamp and above the last, the formula's [`IntervalHorizon`]
/// bounds the timestamps where it can (and only there do the completions
/// leave some out: each left out has the verdicts of one kept); without a
/// bound they start at 0 below the first timestamp and have no bound above
/// the last. The time points are those of the oracle's MonPoly log, from the
/// base's origin to the largest tp; a time point only a claim names, one
/// whose fact lines carry no `ts=` and a tp the trace skips have no
/// timestamp. A trace whose every time point has one has exactly one
/// completion.
///
/// An iterator, the latest time point varying fastest. Iterating
/// completions whose number is unbounded panics: check [`Self::number`].
#[derive(Clone, Debug)]
pub struct Completions {
    origin: usize,
    /// The timestamps of the completion `next` yields, by tp from `origin`.
    timestamps: Vec<usize>,
    open: Vec<OpenRun>,
    count: CompletionCount,
    /// Every completion was yielded.
    done: bool,
}

impl Completions {
    pub fn of(trace: &Trace, base: OracleTpBase, horizon: IntervalHorizon) -> Completions {
        let origin = base.origin(trace);
        let last = trace.max_tp().unwrap_or(origin).max(origin);
        let known: Vec<Option<usize>> =
            (origin..=last).map(|tp| trace.point_of_tp(tp).and_then(|p| trace.points()[p].ts)).collect();
        Completions::over(origin, &known, horizon)
    }

    /// The one completion of a `--tp-eq-ts` run: every time point of the
    /// trace (`Trace::tp_eq_ts_domain`, from the first to the last fact's
    /// time point) has its number as timestamp, the empty ones included. Its
    /// origin is the first fact's time point, which is the trace's smallest
    /// tp there (`OracleTpBase::Min`): the trace starts at the lowest time
    /// point the input names, and nothing below it is a time point.
    pub fn identity(trace: &Trace) -> Result<Completions, String> {
        let (first, last) = trace.tp_eq_ts_domain()?;
        debug_assert_eq!(OracleTpBase::Min.origin(trace), first, "a claim names a time point below the facts");
        let known: Vec<Option<usize>> = (first..=last).map(Some).collect();
        Ok(Completions::over(first, &known, IntervalHorizon::Unbounded))
    }

    /// The completions of `known[i]`, the timestamp of tp `origin + i` or
    /// `None`, for a formula with `horizon`. The known timestamps never
    /// decrease.
    fn over(origin: usize, known: &[Option<usize>], horizon: IntervalHorizon) -> Completions {
        let mut open = Vec::new();
        let mut below = None;
        let mut i = 0;
        while i < known.len() {
            if let Some(ts) = known[i] {
                below = Some(ts);
                i += 1;
                continue;
            }
            let start = i;
            while i < known.len() && known[i].is_none() {
                i += 1;
            }
            let len = i - start;
            let above = known.get(i).copied().flatten();
            let reach = horizon.reach(len);
            let lo = match (below, above, reach) {
                (Some(ts), _, _) => ts,
                (None, Some(first), Some(reach)) => first.saturating_sub(reach),
                (None, _, _) => 0,
            };
            let hi = above.or_else(|| lo.checked_add(reach?));
            open.push(OpenRun { start, len, lo, hi });
        }
        let mut timestamps: Vec<usize> = known.iter().map(|t| t.unwrap_or(0)).collect();
        for run in &open {
            timestamps[run.slots()].fill(run.lo);
        }
        let count = open.iter().fold(CompletionCount::Finite(1), |c, run| c.times(run.count()));
        Completions { origin, timestamps, open, count, done: known.is_empty() }
    }

    pub fn number(&self) -> CompletionCount {
        self.count
    }

    /// The lowest and the highest timestamp a completion gives; `None` when
    /// a time point after the last timestamp has no bound. Timestamps never
    /// decrease along tps, so these are the first time point's timestamp or
    /// lower bound and the last one's timestamp or upper bound, however far
    /// the iteration is.
    pub fn timestamp_bounds(&self) -> Option<(usize, usize)> {
        let last = self.timestamps.len().checked_sub(1)?;
        let lowest = match self.open.first().filter(|run| run.slots().contains(&0)) {
            Some(run) => run.lo,
            None => self.timestamps[0],
        };
        let highest = match self.open.last().filter(|run| run.slots().contains(&last)) {
            Some(run) => run.hi?,
            None => self.timestamps[last],
        };
        Some((lowest, highest))
    }

    /// What the oracle prints about the time points without a timestamp;
    /// `None` when there are none.
    pub fn describe(&self) -> Option<String> {
        let open = self.open_time_points();
        if open.is_empty() {
            return None;
        }
        let shown: Vec<String> = open.iter().take(10).map(usize::to_string).collect();
        Some(format!(
            "{} time point(s) without a timestamp (tp {}{}): {} completion(s)",
            open.len(),
            shown.join(", "),
            if open.len() > shown.len() { ", ..." } else { "" },
            self.count.render()
        ))
    }

    /// The time points without a timestamp, in tp order.
    pub fn open_time_points(&self) -> Vec<usize> {
        self.open.iter().flat_map(|run| run.slots().map(|i| self.origin + i)).collect()
    }

    /// Moves to the next completion: the latest time point without a
    /// timestamp that can still grow grows by one, the later ones of its run
    /// take the same timestamp, and the runs after it start over at their
    /// lower bound. False after the last completion.
    fn advance(&mut self) -> bool {
        for run in self.open.iter().rev() {
            let hi = run.hi.expect("the completions of a time point after the last timestamp are unbounded");
            let slots = &mut self.timestamps[run.slots()];
            if let Some(i) = slots.iter().rposition(|&ts| ts < hi) {
                let ts = slots[i] + 1;
                slots[i..].fill(ts);
                return true;
            }
            slots.fill(run.lo);
        }
        false
    }
}

impl Iterator for Completions {
    type Item = Completion;

    fn next(&mut self) -> Option<Completion> {
        if self.done {
            return None;
        }
        let open = self.open_time_points().into_iter().map(|tp| (tp, self.timestamps[tp - self.origin])).collect();
        let completion = Completion { origin: self.origin, timestamps: self.timestamps.clone(), open };
        self.done = !self.advance();
        Some(completion)
    }
}

/// Writes the trace in MonPoly log format so VeriMon can read it, with the
/// timestamps of `completion`: one `@ts` line per time point from the
/// completion's origin to the largest tp (MonPoly numbers time points by line
/// position, so the oracle's tps line up with TimelyMon's), tuples grouped per
/// predicate in first-appearance order. A tp the trace skips is an empty
/// line. Returns the number of skipped tps.
pub fn write_monpoly_log(trace: &Trace, completion: &Completion, out: &Path) -> Result<usize, String> {
    if trace.points().is_empty() {
        return Err(format!("trace {} has no time points", trace.source().describe()));
    }
    let mut lines = String::new();
    let mut gaps = 0usize;
    for tp in completion.origin()..=completion.last_tp() {
        let ts = completion.timestamp(tp);
        let Some(p) = trace.point_of_tp(tp).map(|p| &trace.points()[p]) else {
            gaps += 1;
            lines.push_str(&format!("@{ts}\n"));
            continue;
        };
        let mut order: Vec<String> = Vec::new();
        let mut grouped: BTreeMap<String, String> = BTreeMap::new();
        for fact in &p.facts {
            let (name, tuple) = monpoly_tuple(fact)?;
            if !grouped.contains_key(&name) {
                order.push(name.clone());
            }
            grouped.entry(name).or_default().push_str(&tuple);
        }
        let body: Vec<String> = order.into_iter().map(|n| format!("{n}{}", grouped[&n])).collect();
        if body.is_empty() {
            lines.push_str(&format!("@{ts}\n"));
        } else {
            lines.push_str(&format!("@{ts} {}\n", body.join(" ")));
        }
    }
    fs::write(out, lines).map_err(|e| format!("cannot write converted log {}: {e}", out.display()))?;
    Ok(gaps)
}

/// VeriMon's output on one completion of `spec`'s trace, cached on disk and
/// generated on a cache miss. The MonPoly twin of the log stands in for the
/// conversion only when the trace gives every time point a timestamp.
fn ensure_completion(spec: &OracleSpec, completion: &Completion) -> Result<PathBuf, String> {
    let key = cache_key(spec, completion);
    let cache = spec.report_dir.join(format!("oracle_{key:016x}.txt"));
    if cache.exists() && !spec.regenerate {
        println!("oracle: cached {}", cache.display());
        return Ok(cache);
    }

    let vlog = match spec.verimon_log.filter(|_| completion.open().is_empty()) {
        Some(v) => {
            if !v.exists() {
                return Err(format!("--verimon-log file {} does not exist", v.display()));
            }
            v.to_path_buf()
        }
        None => {
            let converted = spec.report_dir.join(format!("converted_{key:016x}.mlog"));
            if !converted.exists() || spec.regenerate {
                println!("oracle: converting {} to MonPoly log format...", spec.trace.source().path.display());
                let gaps = write_monpoly_log(spec.trace, completion, &converted)?;
                if gaps > 0 {
                    println!(
                        "  note: {gaps} timepoint gap(s) in the log were emitted as empty \
                         MonPoly timepoints to keep tp numbering aligned"
                    );
                }
            }
            converted
        }
    };

    let formula_file = spec.report_dir.join(format!("formula_{key:016x}.mfotl"));
    fs::write(&formula_file, spec.monpoly_formula).map_err(|e| format!("cannot write {}: {e}", formula_file.display()))?;

    let verimon = spec.verimon.display();
    match spec.timeout {
        Some(l) => println!("oracle: running VeriMon ({verimon}), limit {}s...", l.as_secs()),
        None => println!("oracle: running VeriMon ({verimon}), no limit..."),
    }
    let oracle_started = Instant::now();
    let mut cmd = Command::new(spec.verimon);
    cmd.arg("-sig")
        .arg(spec.sig)
        .arg("-formula")
        .arg(&formula_file)
        .arg("-verified")
        .arg("-log")
        .arg(&vlog);
    let out = run_with_deadline(cmd, spec.timeout).map_err(|e| {
        if e.kind() == std::io::ErrorKind::TimedOut {
            format!(
                "oracle timed out: VeriMon did not finish within {}s and was killed.\n\
                 Nothing was cached, so this is safe to retry. Raise the limit with \
                 --oracle-timeout <secs> (0 = no limit), or pass a pre-computed \
                 --oracle-file.\n\
                 formula: {}\n\
                 log:     {}",
                spec.timeout.map_or(0, |t| t.as_secs()),
                formula_file.display(),
                vlog.display()
            )
        } else {
            format!(
                "cannot run VeriMon at {verimon}: {e}\n\
                 (pass --verimon <path>, adjust src/tools/paths.rs or pass a pre-computed --oracle-file)"
            )
        }
    })?;
    let err = String::from_utf8_lossy(&out.stderr);
    if !err.trim().is_empty() {
        eprintln!("verimon stderr: {}", err.trim());
    }
    // A VeriMon failure mid-log leaves stdout truncated at the failure point;
    // caching it would poison this key with an oracle missing verdicts, and
    // every later comparison then fails spuriously (the soak_20260716
    // tied_blocks incidents). Refuse to cache.
    if !out.status.success() {
        return Err(format!(
            "VeriMon failed ({}); refusing to cache a truncated oracle. First stderr line: {}",
            out.status,
            err.lines().next().unwrap_or("<no stderr>")
        ));
    }
    write_data_file(out, cache.to_string_lossy().to_string(), "".to_string(), false);
    if !cache.exists() {
        return Err("VeriMon produced no oracle output".to_string());
    }
    println!("oracle: generated {} in {:.1}s", cache.display(), oracle_started.elapsed().as_secs_f64());
    Ok(cache)
}

/// What VeriMon gives a subject.
#[derive(Clone, Debug)]
pub enum VeriMonOracle {
    /// The verdicts every completion agrees on.
    Certain(CertainVerdicts),
    /// The trace has more completions than `--oracle-max-completions` (this
    /// many): VeriMon does not apply, and the subject is checked by
    /// invariance only.
    NotApplicable(CompletionCount),
}

impl VeriMonOracle {
    /// The verdicts a run must emit; `None` when VeriMon does not apply.
    pub fn certain(&self) -> Option<&CertainVerdicts> {
        match self {
            VeriMonOracle::Certain(c) => Some(c),
            VeriMonOracle::NotApplicable(_) => None,
        }
    }

    pub fn status(&self) -> VeriMonStatus {
        match self {
            VeriMonOracle::Certain(c) => VeriMonStatus::Checked(c.completions()),
            VeriMonOracle::NotApplicable(n) => VeriMonStatus::NotApplicable(*n),
        }
    }
}

/// What the reports say about a run and VeriMon.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VeriMonStatus {
    /// The subject has no VeriMon oracle: not asked for, too many facts or
    /// no binary.
    NotUsed,
    /// Judged against the verdicts this many completions agree on.
    Checked(CompletionCount),
    /// The trace has this many completions, more than the cap.
    NotApplicable(CompletionCount),
}

impl VeriMonStatus {
    /// The `oracle` column of the run and cell files.
    pub fn label(self) -> &'static str {
        match self {
            VeriMonStatus::NotUsed => "-",
            VeriMonStatus::Checked(_) => "verimon",
            VeriMonStatus::NotApplicable(_) => "VeriMon not applicable",
        }
    }

    /// The completions VeriMon ran on, or would have run on over the cap.
    pub fn completions(self) -> Option<CompletionCount> {
        match self {
            VeriMonStatus::NotUsed => None,
            VeriMonStatus::Checked(n) | VeriMonStatus::NotApplicable(n) => Some(n),
        }
    }
}

/// The verdicts a run must emit by VeriMon: those that hold whatever
/// timestamps the trace's time points without one still get. VeriMon runs on
/// every completion of the trace, and a verdict is expected exactly when
/// every completion has it. A verdict beyond these is unsound (a timestamp
/// the time point can still get refutes it), one of these the run lacks is
/// lost.
#[derive(Clone, Debug)]
pub struct CertainVerdicts {
    completions: CompletionCount,
    /// What every completion has.
    agreed: VerdictMultiset,
    /// What some completion has.
    any: VerdictMultiset,
    /// VeriMon's output on each completion, in completion order.
    files: Vec<PathBuf>,
}

impl CertainVerdicts {
    /// VeriMon on each of `completions`, the completions of `spec`'s trace
    /// (finitely many: check [`Completions::number`] first).
    pub fn generate(spec: &OracleSpec, completions: Completions) -> Result<CertainVerdicts, String> {
        if !completions.open_time_points().is_empty() && spec.verimon_log.is_some() {
            println!("  note: the MonPoly twin of the log is one completion only; the trace is converted instead");
        }
        let mut outcomes = Vec::new();
        let mut files = Vec::new();
        for completion in completions {
            let file = ensure_completion(spec, &completion)?;
            outcomes.push(load_oracle(&file, spec.base, spec.trace));
            files.push(file);
        }
        Ok(CertainVerdicts::agreed_by(outcomes, files))
    }

    /// A pre-computed VeriMon output (`--oracle-file`) for a trace with
    /// `completions`. One VeriMon run is one completion, so the file is taken
    /// as the expected verdicts only when every time point has a timestamp,
    /// or when `declared_certain` (`--oracle-file-is-certain`) says it holds
    /// exactly the verdicts every completion agrees on.
    pub fn given(path: &Path, base: OracleTpBase, trace: &Trace, completions: &Completions, declared_certain: bool) -> Result<CertainVerdicts, String> {
        if !path.exists() {
            return Err(format!("--oracle-file {} does not exist", path.display()));
        }
        if let Some(open) = completions.describe().filter(|_| !declared_certain) {
            return Err(format!(
                "--oracle-file {}: the trace leaves {open}, and one VeriMon output is one completion, not the \
                 verdicts every completion agrees on. Drop --oracle-file to run VeriMon on every completion, \
                 or pass --oracle-file-is-certain if the file holds exactly those verdicts",
                path.display()
            ));
        }
        let agreed = load_oracle(path, base, trace);
        Ok(CertainVerdicts { completions: completions.number(), any: agreed.clone(), agreed, files: vec![path.to_path_buf()] })
    }

    /// The verdicts of each completion's VeriMon run (at least one), and the
    /// files they came from.
    pub fn agreed_by(outcomes: Vec<VerdictMultiset>, files: Vec<PathBuf>) -> CertainVerdicts {
        let mut outcomes = outcomes.into_iter();
        let first = outcomes.next().expect("a trace has at least one completion");
        let mut completions = 1u64;
        let (mut agreed, mut any) = (first.clone(), first);
        for outcome in outcomes {
            agreed = agreed.intersection(&outcome);
            any = any.union(&outcome);
            completions += 1;
        }
        CertainVerdicts { completions: CompletionCount::Finite(completions), agreed, any, files }
    }

    /// The expected verdicts.
    pub fn expected(&self) -> &VerdictMultiset {
        &self.agreed
    }

    pub fn completions(&self) -> CompletionCount {
        self.completions
    }

    /// The verdicts some completion has and another lacks: a run must not
    /// emit them.
    pub fn uncertain(&self) -> usize {
        self.any.distinct() - self.agreed.distinct()
    }

    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }
}

/// The oracle's verdicts per trace tp, numerically normalized (VeriMon's
/// printer is lossy on floats).
pub fn load_oracle(path: &Path, base: OracleTpBase, trace: &Trace) -> VerdictMultiset {
    let parsed: HashMap<usize, Vec<Vec<Constant>>> = parse_verimon_results(path.to_string_lossy().to_string(), (false, 0));
    let origin = base.origin(trace);
    let mut expected = VerdictMultiset::default();
    for (tp, vals) in parsed {
        for val in vals {
            expected.insert(tp + origin, &val, Normalize::Numeric);
        }
    }
    expected
}

/// An empty oracle makes every comparison vacuous — historically several
/// bundled configurations "passed" this way for years. Make it unmissable.
pub fn warn_if_vacuous(expected: &VerdictMultiset) {
    // Count TUPLES, not timepoint keys. A parse failure inside a verdict line
    // leaves the tp key bound to an EMPTY vector, so a fully degraded oracle
    // used to report "N timepoints with verdicts" and look healthy -- exactly
    // how the float-blind parser hid a 100% oracle loss. The
    // multiset holds tuples only.
    if expected.total() == 0 {
        println!(
            "\n  ⚠ WARNING: the oracle contains ZERO verdict TUPLES — every run\n\
             below passes vacuously. Widen the intervals, change the log, check\n\
             the formula, or check that the oracle actually PARSED (csv_parser).\n"
        );
    }
}

/// Replace `*` in the oracle formula with a finite bound. On a finite trace
/// `[a,*)` holds where `[a,N]` does for every N above the timestamp span, so
/// one bound serves every completion when it exceeds the span of each:
/// `auto` takes the lowest and the highest timestamp any completion gives
/// (`bounds`, see [`Completions::timestamp_bounds`]), which are 0 and the
/// last timestamp when the trace starts with time points without one.
pub fn apply_unbounded_translation(monpoly_formula: &str, spec: Option<&str>, bounds: Option<(usize, usize)>) -> Result<String, String> {
    let Some(spec) = spec else {
        return Ok(monpoly_formula.to_string());
    };
    if !monpoly_formula.contains('*') {
        println!("note: --unbounded-as given but the oracle formula has no `*`; ignored");
        return Ok(monpoly_formula.to_string());
    }
    let bound = if spec == "auto" {
        let (lowest, highest) = bounds.ok_or("cannot derive --unbounded-as auto: no completion has a highest timestamp")?;
        highest - lowest + 2
    } else {
        spec.parse::<usize>().map_err(|_| "--unbounded-as takes `auto` or an integer".to_string())?
    };
    println!(
        "oracle formula: unbounded intervals translated with bound {bound} \
         (sound: the bound exceeds the timestamp span of every completion)"
    );
    Ok(monpoly_formula.replace('*', &bound.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::trace::{soak_without_tp_37_timestamp, TraceSource};
    use crate::tools::verdicts::CanonicalVerdict;
    use std::collections::BTreeSet;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("verify_oracle_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn timestamps(c: &Completion) -> Vec<usize> {
        (c.origin()..=c.last_tp()).map(|tp| c.timestamp(tp)).collect()
    }

    #[test]
    fn converter_grouping_gap_fill_and_duplicates() {
        let dir = std::env::temp_dir();
        let csv = dir.join(format!("verify_converter_test_in_{}.csv", std::process::id()));
        let out = dir.join(format!("verify_converter_test_out_{}.mlog", std::process::id()));
        fs::write(
            &csv,
            "A, tp=0, ts=0, x0=7, x1=8\n\
             A, tp=0, ts=0, x0=7, x1=8\n\
             B, tp=0, ts=0, x0=1, x1=2\n\
             A, tp=0, ts=0, x0=4, x1=2\n\
             >WATERMARK 0<\n\
             B, tp=2, ts=5, x0=7, x1=8\n\
             >WATERMARK 2<\n",
        )
        .unwrap();
        let trace = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        let completions: Vec<Completion> = Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded).collect();
        assert_eq!(completions.len(), 6, "the skipped tp 1 takes 0..=5");
        assert_eq!(write_monpoly_log(&trace, &completions[0], &out), Ok(1));
        // tp 0: tuples grouped per predicate in first-appearance order,
        // duplicate lines preserved verbatim (MonPoly dedupes on its side);
        // tp 1 is a gap: a bare @ts line keeps MonPoly's line-position tp
        // numbering aligned; watermarks ignored.
        assert_eq!(fs::read_to_string(&out).unwrap(), "@0 A(7,8)(7,8)(4,2) B(1,2)\n@0\n@5 B(7,8)\n");
        assert_eq!(write_monpoly_log(&trace, &completions[5], &out), Ok(1));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@0 A(7,8)(7,8)(4,2) B(1,2)\n@5\n@5 B(7,8)\n");
    }

    /// A point that only a file ELAPSED claim names has no timestamp, as a
    /// skipped tp has none; `min` starts at the smallest tp.
    #[test]
    fn claimed_points_without_timestamps_and_the_min_base() {
        let dir = std::env::temp_dir();
        let csv = dir.join(format!("verify_converter_min_{}.csv", std::process::id()));
        let out = dir.join(format!("verify_converter_min_{}.mlog", std::process::id()));
        fs::write(&csv, "A, tp=10, ts=100, x0=1\n>ELAPSED 12<\nA, tp=14, ts=150, x0=2\n").unwrap();
        let trace = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        let mut completions = Completions::of(&trace, OracleTpBase::Min, IntervalHorizon::Unbounded);
        assert_eq!(completions.open_time_points(), vec![11, 12, 13]);
        // three non-decreasing timestamps in 100..=150: 53 choose 3
        assert_eq!(completions.number(), CompletionCount::Finite(23_426));
        let first = completions.next().unwrap();
        assert_eq!(first.open(), &[(11, 100), (12, 100), (13, 100)]);
        assert_eq!(write_monpoly_log(&trace, &first, &out), Ok(2));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@100 A(1)\n@100\n@100\n@100\n@150 A(2)\n");
        assert_eq!(completions.next().unwrap().open(), &[(11, 100), (12, 100), (13, 101)], "the latest varies fastest");
        assert_eq!(Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded).open_time_points().len(), 13, "tps 0..10 too");
    }

    /// Under `--tp-eq-ts` the one completion gives every time point from the
    /// first to the last fact its number, a skipped tp, one only a claim
    /// names and one whose fact lines carry no `ts=` included, and starts at
    /// the first fact (whatever the trace's own completions would do).
    #[test]
    fn the_identity_completion_fills_every_time_point_of_the_trace() {
        let dir = std::env::temp_dir();
        let csv = dir.join(format!("verify_identity_{}.csv", std::process::id()));
        let out = dir.join(format!("verify_identity_{}.mlog", std::process::id()));
        fs::write(&csv, "A, tp=10, ts=10, x0=1\n>ELAPSED 12<\nA, tp=13, x0=3\nA, tp=14, ts=14, x0=2\n").unwrap();
        let trace = Trace::read(&TraceSource::new(csv.clone()), &[]).unwrap();
        let mut identity = Completions::identity(&trace).unwrap();
        assert_eq!(identity.number(), CompletionCount::Finite(1));
        assert!(identity.open_time_points().is_empty());
        assert_eq!(identity.timestamp_bounds(), Some((10, 14)));
        let only = identity.next().unwrap();
        assert!(identity.next().is_none());
        assert_eq!((only.origin(), only.last_tp()), (10, 14));
        assert_eq!(timestamps(&only), vec![10, 11, 12, 13, 14]);
        assert_eq!(write_monpoly_log(&trace, &only, &out), Ok(1));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@10 A(1)\n@11\n@12\n@13 A(3)\n@14 A(2)\n");
        // The trace's own completions leave tps 11 to 13 open.
        assert_eq!(Completions::of(&trace, OracleTpBase::Min, IntervalHorizon::Unbounded).open_time_points(), vec![11, 12, 13]);
        fs::write(&csv, "A, tp=10, ts=10, x0=1\n>WATERMARK 20<\n").unwrap();
        let far = Trace::read(&TraceSource::new(csv.clone()), &[]).unwrap();
        assert_eq!(
            Completions::identity(&far).err(),
            Some("the file's >WATERMARK 20< names tp 19, outside the fact and timestamp lines' tps 10..=10".to_string())
        );
        let _ = fs::remove_file(&csv);
        let _ = fs::remove_file(&out);
    }

    /// The completions are exactly the non-decreasing fillings of the open
    /// time points between their timestamped neighbours, each once, as many
    /// as counted, in order with the latest time point varying fastest.
    #[test]
    fn completions_enumerate_every_non_decreasing_filling_once() {
        let known = [Some(1), None, None, Some(3), None, Some(4), Some(4)];
        let completions = Completions::over(0, &known, IntervalHorizon::Unbounded);
        assert_eq!(completions.open_time_points(), vec![1, 2, 4]);
        // 3 - 1 + 2 choose 2 for tps 1 and 2, 4 - 3 + 1 choose 1 for tp 4
        assert_eq!(completions.number(), CompletionCount::Finite(12));
        let got: Vec<Vec<usize>> = completions.map(|c| timestamps(&c)).collect();
        assert_eq!(got[0], [1, 1, 1, 3, 3, 4, 4], "starts at every lower bound");
        assert_eq!(got[1], [1, 1, 1, 3, 4, 4, 4]);
        assert_eq!(got[2], [1, 1, 2, 3, 3, 4, 4]);
        assert_eq!(got[11], [1, 3, 3, 3, 4, 4, 4], "ends at every upper bound");
        let mut want = BTreeSet::new();
        for a in 0..=5 {
            for b in 0..=5 {
                for c in 0..=5 {
                    let seq = vec![1, a, b, 3, c, 4, 4];
                    if seq.windows(2).all(|w| w[0] <= w[1]) {
                        want.insert(seq);
                    }
                }
            }
        }
        assert_eq!(got.len(), 12);
        assert_eq!(got.iter().cloned().collect::<BTreeSet<_>>(), want, "each filling once");
    }

    #[test]
    fn completion_counts_at_the_edges() {
        let one = Completions::over(0, &[Some(2), Some(2), Some(7)], IntervalHorizon::Unbounded);
        assert_eq!(one.number(), CompletionCount::Finite(1));
        let only: Vec<Completion> = one.collect();
        assert_eq!((only.len(), only[0].open()), (1, &[][..]), "a fully timestamped trace is its one completion");
        assert_eq!(timestamps(&only[0]), [2, 2, 7]);
        let leading: Vec<Vec<usize>> = Completions::over(0, &[None, Some(2)], IntervalHorizon::Unbounded).map(|c| timestamps(&c)).collect();
        assert_eq!(leading, [[0, 2], [1, 2], [2, 2]], "no timestamp below: from 0");
        let tied: Vec<Vec<usize>> = Completions::over(5, &[Some(4), None, Some(4)], IntervalHorizon::Unbounded).map(|c| timestamps(&c)).collect();
        assert_eq!(tied, [[4, 4, 4]], "equal neighbours leave one timestamp");
        let trailing = Completions::over(0, &[Some(1), None], IntervalHorizon::Unbounded);
        assert_eq!(trailing.number(), CompletionCount::Unbounded, "no timestamp above: no bound");
        assert!(!trailing.number().within(usize::MAX));
        let mut wide = vec![Some(0)];
        wide.extend(std::iter::repeat(None).take(100));
        wide.push(Some(1_000_000));
        assert_eq!(Completions::over(0, &wide, IntervalHorizon::Unbounded).number(), CompletionCount::Unbounded, "beyond 64 bits");
        assert!(CompletionCount::Finite(64).within(64) && !CompletionCount::Finite(65).within(64));
        assert_eq!((CompletionCount::Finite(4).render(), CompletionCount::Unbounded.render()), ("4".into(), "unbounded".into()));
        assert_eq!(binomial(53, 3), Some(23_426));
        assert_eq!(binomial(67, 33), Some(14_226_520_737_620_288_370));
        assert_eq!(binomial(68, 34), None);
    }

    /// The translation bound covers every completion: a leading run without
    /// timestamps reaches down to 0, and the bound exceeds the span from
    /// there to the last timestamp, not the span of the timestamps the trace
    /// gives.
    #[test]
    fn the_translation_bound_covers_every_completion() {
        let mut leading = Completions::over(0, &[None, None, Some(10), Some(14)], IntervalHorizon::Unbounded);
        assert_eq!(leading.timestamp_bounds(), Some((0, 14)), "a completion gives tp 0 timestamp 0");
        leading.nth(20).unwrap();
        assert_eq!(leading.timestamp_bounds(), Some((0, 14)), "also during the iteration");
        // `[1,16)` reaches 15, above the span 14 of every completion
        assert_eq!(apply_unbounded_translation("EVENTUALLY [1,*) A()", Some("auto"), leading.timestamp_bounds()), Ok("EVENTUALLY [1,16) A()".to_string()));
        let interior = Completions::over(3, &[Some(4), None, Some(9)], IntervalHorizon::Unbounded);
        assert_eq!(interior.timestamp_bounds(), Some((4, 9)));
        assert_eq!(apply_unbounded_translation("ONCE [0,*) A()", Some("auto"), interior.timestamp_bounds()), Ok("ONCE [0,7) A()".to_string()));
        assert_eq!(Completions::over(0, &[Some(1), None], IntervalHorizon::Unbounded).timestamp_bounds(), None, "no bound above the last timestamp");
        assert!(apply_unbounded_translation("ONCE [0,*) A()", Some("auto"), None).is_err());
        assert_eq!(apply_unbounded_translation("ONCE [0,*) A()", Some("5"), None), Ok("ONCE [0,5) A()".to_string()));
        assert_eq!(apply_unbounded_translation("ONCE [0,3] A()", Some("auto"), None), Ok("ONCE [0,3] A()".to_string()), "no `*`");
    }

    /// The horizon is the largest interval bound, as the parser normalizes
    /// it (an open bound moves inward); one unbounded interval, also one the
    /// parser fills in, leaves none.
    #[test]
    fn the_horizon_is_the_largest_interval_bound() {
        let of = |f: &str| IntervalHorizon::of(&crate::parse_formula(f));
        assert_eq!(of("(ONCE [1,4] A(x0,x1)) AND B(x0,x1)"), IntervalHorizon::Bounded(4));
        assert_eq!(of("z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))"), IntervalHorizon::Bounded(6));
        assert_eq!(of("A(x0,x1) AND NOT B(x0,x1)"), IntervalHorizon::Bounded(0), "no interval");
        assert_eq!(of("EVENTUALLY (1,5) A(x0,x1)"), IntervalHorizon::Bounded(4));
        assert_eq!(of("LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT B(x,y)))) IN rec(x,y)"), IntervalHorizon::Bounded(5));
        assert_eq!(of("(ONCE [0,20] A(x0,x1)) AND (NEXT [1,3] B(x0,x1))"), IntervalHorizon::Bounded(20));
        assert_eq!(of("A(x0,x1) SINCE [2,*) B(x0,x1)"), IntervalHorizon::Unbounded);
        assert_eq!(of("(ONCE [0,3] A(x0,x1)) AND PREVIOUS B(x0,x1)"), IntervalHorizon::Unbounded, "PREVIOUS is [0,*)");
    }

    /// With a horizon B, a run after the last timestamp T reaches T + len
    /// (B + 1), one before the first timestamp F starts at F - len (B + 1)
    /// but not below 0, and a run between two timestamps keeps them.
    #[test]
    fn a_horizon_bounds_the_runs_at_the_ends() {
        let bounded = IntervalHorizon::Bounded(2);
        let trailing: Vec<Vec<usize>> = Completions::over(0, &[Some(5), None], bounded).map(|c| timestamps(&c)).collect();
        assert_eq!(trailing, (5..=8).map(|ts| vec![5, ts]).collect::<Vec<_>>());
        let two = Completions::over(0, &[Some(5), None, None], bounded);
        assert_eq!((two.number(), two.timestamp_bounds()), (CompletionCount::Finite(28), Some((5, 11))), "6 + 2 choose 2");
        let leading = Completions::over(0, &[None, None, Some(20), Some(21)], bounded);
        assert_eq!((leading.number(), leading.timestamp_bounds()), (CompletionCount::Finite(28), Some((14, 21))));
        let near_zero = Completions::over(0, &[None, None, Some(3)], bounded);
        assert_eq!(near_zero.timestamp_bounds(), Some((0, 3)), "not below 0");
        assert_eq!(near_zero.number(), CompletionCount::Finite(10), "the leading run is the unbounded one");
        let interior = Completions::over(0, &[Some(0), None, Some(100)], bounded);
        assert_eq!(interior.number(), CompletionCount::Finite(101), "a run between two timestamps keeps them");
        let all_open = Completions::over(0, &[None, None], IntervalHorizon::Bounded(0));
        assert_eq!((all_open.number(), all_open.timestamp_bounds()), (CompletionCount::Finite(6), Some((0, 2))));
        let huge = Completions::over(0, &[Some(1), None], IntervalHorizon::Bounded(usize::MAX));
        assert_eq!(huge.number(), CompletionCount::Unbounded, "a reach beyond usize");
        assert_eq!(Completions::over(0, &[Some(5), None], IntervalHorizon::Unbounded).number(), CompletionCount::Unbounded);
    }

    /// A propositional formula over the atoms p and q, evaluated by its
    /// definition: the brute-force side of the horizon rule.
    enum Prop {
        P,
        Q,
        Not(Box<Prop>),
        And(Box<Prop>, Box<Prop>),
        Or(Box<Prop>, Box<Prop>),
        Prev(usize, usize, Box<Prop>),
        Next(usize, usize, Box<Prop>),
        Once(usize, usize, Box<Prop>),
        Eventually(usize, usize, Box<Prop>),
        Since(usize, usize, Box<Prop>, Box<Prop>),
        Until(usize, usize, Box<Prop>, Box<Prop>),
    }

    impl Prop {
        /// Whether the formula holds at `i` of the trace with `facts` (p, q)
        /// and timestamps `ts`, the future ones reading only up to its end.
        fn holds(&self, i: usize, facts: &[(bool, bool)], ts: &[usize]) -> bool {
            let within = |lo: usize, hi: usize, d: usize| lo <= d && d <= hi;
            let n = ts.len();
            match self {
                Prop::P => facts[i].0,
                Prop::Q => facts[i].1,
                Prop::Not(a) => !a.holds(i, facts, ts),
                Prop::And(a, b) => a.holds(i, facts, ts) && b.holds(i, facts, ts),
                Prop::Or(a, b) => a.holds(i, facts, ts) || b.holds(i, facts, ts),
                Prop::Prev(lo, hi, a) => i > 0 && within(*lo, *hi, ts[i] - ts[i - 1]) && a.holds(i - 1, facts, ts),
                Prop::Next(lo, hi, a) => i + 1 < n && within(*lo, *hi, ts[i + 1] - ts[i]) && a.holds(i + 1, facts, ts),
                Prop::Once(lo, hi, a) => (0..=i).any(|j| within(*lo, *hi, ts[i] - ts[j]) && a.holds(j, facts, ts)),
                Prop::Eventually(lo, hi, a) => (i..n).any(|j| within(*lo, *hi, ts[j] - ts[i]) && a.holds(j, facts, ts)),
                Prop::Since(lo, hi, a, b) => (0..=i).any(|j| {
                    within(*lo, *hi, ts[i] - ts[j]) && b.holds(j, facts, ts) && (j + 1..=i).all(|k| a.holds(k, facts, ts))
                }),
                Prop::Until(lo, hi, a, b) => (i..n).any(|j| {
                    within(*lo, *hi, ts[j] - ts[i]) && b.holds(j, facts, ts) && (i..j).all(|k| a.holds(k, facts, ts))
                }),
            }
        }

        /// What a monitor emits on the trace: at every time point whose
        /// windows have closed (a later timestamp more than `b` past it, as
        /// VeriMon waits for), whether the formula holds.
        fn verdicts(&self, b: usize, facts: &[(bool, bool)], ts: &[usize]) -> BTreeSet<(usize, bool)> {
            (0..ts.len()).filter(|&i| ts[ts.len() - 1] - ts[i] > b).map(|i| (i, self.holds(i, facts, ts))).collect()
        }
    }

    /// Every non-decreasing filling of `known` with timestamps up to `top`.
    fn fillings(known: &[Option<usize>], top: usize) -> Vec<Vec<usize>> {
        fn go(known: &[Option<usize>], top: usize, prefix: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
            let i = prefix.len();
            if i == known.len() {
                out.push(prefix.clone());
                return;
            }
            let from = prefix.last().copied().unwrap_or(0);
            let choices: Vec<usize> = match known[i] {
                Some(ts) => (ts >= from).then_some(ts).into_iter().collect(),
                None => (from..=top).collect(),
            };
            for ts in choices {
                prefix.push(ts);
                go(known, top, prefix, out);
                prefix.pop();
            }
        }
        let mut out = Vec::new();
        go(known, top, &mut Vec::new(), &mut out);
        out
    }

    /// The horizon rule against brute force: on traces with runs without a
    /// timestamp before the first timestamp, between two and after the last,
    /// the completions a formula's horizon keeps give exactly the verdict sets
    /// of every filling with timestamps up to well beyond the horizon's
    /// bounds, so their intersection and union are the same. Each formula's
    /// horizon is read off its TimelyMon spelling.
    #[test]
    fn the_horizon_keeps_every_verdict_set_of_all_completions() {
        use Prop::*;
        let b = Box::new;
        let formulas: Vec<(&str, Prop)> = vec![
            ("ONCE [1,2] p()", Once(1, 2, b(P))),
            ("EVENTUALLY [0,2] q()", Eventually(0, 2, b(Q))),
            ("p() SINCE [1,2] q()", Since(1, 2, b(P), b(Q))),
            ("p() UNTIL [0,2] q()", Until(0, 2, b(P), b(Q))),
            ("PREVIOUS [1,2] p()", Prev(1, 2, b(P))),
            ("NEXT [2,2] q()", Next(2, 2, b(Q))),
            ("(ONCE [0,1] p()) AND NOT (EVENTUALLY [2,2] q())", And(b(Once(0, 1, b(P))), b(Not(b(Eventually(2, 2, b(Q))))))),
            ("EVENTUALLY [1,1] (ONCE [2,2] p())", Eventually(1, 1, b(Once(2, 2, b(P))))),
            ("ONCE [0,0] p()", Once(0, 0, b(P))),
            ("(PREVIOUS [0,0] q()) OR (NEXT [1,1] p())", Or(b(Prev(0, 0, b(Q))), b(Next(1, 1, b(P))))),
        ];
        let traces: Vec<(Vec<Option<usize>>, Vec<(bool, bool)>)> = vec![
            (
                vec![None, None, Some(9), None, Some(11), None, None],
                vec![(true, false), (false, true), (true, true), (false, true), (true, false), (true, false), (false, true)],
            ),
            (
                vec![None, Some(4), Some(4), None, None],
                vec![(false, true), (true, false), (false, false), (true, true), (false, true)],
            ),
            (vec![Some(2), None, None, None], vec![(true, false), (false, true), (true, false), (true, true)]),
        ];
        for (spelled, formula) in &formulas {
            let IntervalHorizon::Bounded(horizon) = IntervalHorizon::of(&crate::parse_formula(spelled)) else {
                panic!("{spelled}: unbounded");
            };
            for (known, facts) in &traces {
                let completions = Completions::over(0, known, IntervalHorizon::Bounded(horizon));
                let kept: Vec<Vec<usize>> = completions.map(|c| timestamps(&c)).collect();
                let last = known.iter().flatten().max().unwrap();
                let top = last + (known.len() + 1) * (horizon + 1);
                let all = fillings(known, top);
                assert!(kept.iter().all(|k| all.contains(k)), "{spelled} on {known:?}: kept a filling that is no completion");
                assert!(kept.len() < all.len(), "{spelled} on {known:?}: the horizon left nothing out");
                let sets = |seqs: &[Vec<usize>]| -> BTreeSet<BTreeSet<(usize, bool)>> {
                    seqs.iter().map(|ts| formula.verdicts(horizon, facts, ts)).collect()
                };
                assert_eq!(sets(&kept), sets(&all), "{spelled} on {known:?}");
            }
        }
    }

    /// An `--oracle-file` is one VeriMon output: on a trace that leaves time
    /// points without a timestamp it is refused, unless declared to hold the
    /// verdicts every completion agrees on.
    #[test]
    fn an_oracle_file_is_refused_where_completions_differ() {
        let dir = scratch("given");
        let file = dir.join("oracle.txt");
        fs::write(&file, "@0 (time point 0): (1,1)\n").unwrap();
        let trace = soak_without_tp_37_timestamp(&dir.join("soak.csv"));
        let completions = Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded);
        let err = CertainVerdicts::given(&file, OracleTpBase::Zero, &trace, &completions, false).unwrap_err();
        assert!(err.contains("1 time point(s) without a timestamp (tp 37)") && err.contains("--oracle-file-is-certain"), "{err}");
        let certain = CertainVerdicts::given(&file, OracleTpBase::Zero, &trace, &completions, true).unwrap();
        assert_eq!((certain.expected().total(), certain.completions(), certain.uncertain()), (1, CompletionCount::Finite(4), 0));
        let full = Trace::read(&TraceSource::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/OpenBugs/t11_rand.csv")), &[]).unwrap();
        let one = Completions::of(&full, OracleTpBase::Zero, IntervalHorizon::Unbounded);
        assert_eq!(CertainVerdicts::given(&file, OracleTpBase::Zero, &full, &one, false).unwrap().completions(), CompletionCount::Finite(1));
        assert!(CertainVerdicts::given(&dir.join("absent.txt"), OracleTpBase::Zero, &full, &one, true).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// soak_flake_168 gives every time point its timestamp, tp 37 by a
    /// timestamp line, so it has one completion. Without that line, tp 37
    /// exists only through its claim: it lies between tp 36 (timestamp 47) and
    /// tp 38 (timestamp 50), so it has four completions.
    #[test]
    fn soak_flake_168_has_four_completions_without_the_timestamp_of_tp_37() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/OpenBugs/soak_flake_168.csv");
        let full = Trace::read(&TraceSource::new(path), &[]).unwrap();
        assert_eq!(full.point_of_tp(37).map(|p| full.points()[p].ts), Some(Some(49)));
        let one = Completions::of(&full, OracleTpBase::Zero, IntervalHorizon::Unbounded);
        assert_eq!((one.open_time_points(), one.number()), (vec![], CompletionCount::Finite(1)));
        let dir = scratch("four");
        let trace = soak_without_tp_37_timestamp(&dir.join("soak.csv"));
        let completions = Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded);
        assert_eq!((completions.open_time_points(), completions.number()), (vec![37], CompletionCount::Finite(4)));
        let given: Vec<Vec<(usize, usize)>> = completions.map(|c| c.open().to_vec()).collect();
        assert_eq!(given, [[(37, 47)], [(37, 48)], [(37, 49)], [(37, 50)]]);
        let _ = fs::remove_dir_all(&dir);
    }

    fn verdicts(text: &str) -> VerdictMultiset {
        VerdictMultiset::from_m1_text(text.as_bytes()).unwrap().0
    }

    /// The expected verdicts are those every completion has; the others are
    /// uncertain. Over the cap VeriMon does not apply.
    #[test]
    fn certain_verdicts_are_the_intersection_of_the_completions() {
        let a = verdicts("(1): Time point(s) 0-2\n(2): Time point(s) 3\n");
        let b = verdicts("(1): Time point(s) 0-2\n(3): Time point(s) 3\n");
        let c = verdicts("(1): Time point(s) 0-1\n(2): Time point(s) 3\n(9): Time point(s) 4\n");
        let certain = CertainVerdicts::agreed_by(vec![a.clone(), b, c], vec![PathBuf::from("a"), PathBuf::from("b"), PathBuf::from("c")]);
        assert_eq!(certain.expected(), &verdicts("(1): Time point(s) 0-1\n"));
        assert_eq!(certain.completions(), CompletionCount::Finite(3));
        // (1) at tp 2, (2) and (3) at tp 3, (9) at tp 4
        assert_eq!(certain.uncertain(), 4);
        assert_eq!(certain.files().len(), 3);
        let single = CertainVerdicts::agreed_by(vec![a.clone()], Vec::new());
        assert_eq!((single.expected(), single.uncertain()), (&a, 0), "one completion: its verdicts");
        let over = VeriMonOracle::NotApplicable(CompletionCount::Finite(65));
        assert!(over.certain().is_none());
        assert_eq!(over.status(), VeriMonStatus::NotApplicable(CompletionCount::Finite(65)));
        assert_eq!(VeriMonOracle::Certain(single).status(), VeriMonStatus::Checked(CompletionCount::Finite(1)));
        assert_eq!(
            [VeriMonStatus::NotUsed.label(), over.status().label()],
            ["-", "VeriMon not applicable"],
            "reported, not a failure"
        );
    }

    /// `generate` runs VeriMon once per completion, caches each run under
    /// its own key and intersects them. The
    /// stand-in VeriMon prints, at every time point, `(0)` and 1000 plus the
    /// time point's timestamp, so on soak_flake_168 without the timestamp of
    /// its tp 37 only tp 37 has uncertain verdicts, one per timestamp it can
    /// take.
    #[test]
    fn generate_runs_every_completion_and_caches_each() {
        let dir = scratch("generate");
        let verimon = dir.join("verimon.sh");
        fs::write(
            &verimon,
            "#!/bin/sh\n\
             while [ $# -gt 0 ]; do if [ \"$1\" = -log ]; then log=$2; fi; shift; done\n\
             awk '{ ts = substr($1, 2); printf \"@%s (time point %d): (0) (%d)\\n\", ts, NR - 1, 1000 + ts }' \"$log\"\n",
        )
        .unwrap();
        let mut perm = fs::metadata(&verimon).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o755);
        fs::set_permissions(&verimon, perm).unwrap();
        let trace = soak_without_tp_37_timestamp(&dir.join("soak.csv"));
        let sig = PathBuf::from("data/Linear/sig.sig");
        let spec = OracleSpec {
            monpoly_formula: "A(x,y)",
            sig: &sig,
            trace: &trace,
            verimon_log: None,
            verimon: &verimon,
            report_dir: &dir,
            regenerate: false,
            timeout: Some(Duration::from_secs(60)),
            base: OracleTpBase::Zero,
        };
        let certain = CertainVerdicts::generate(&spec, Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded)).unwrap();
        assert_eq!(certain.completions(), CompletionCount::Finite(4));
        let files: BTreeSet<&PathBuf> = certain.files().iter().collect();
        assert_eq!(files.len(), 4, "one cached oracle per completion");
        let expected = certain.expected();
        assert_eq!(expected.time_points(), 44);
        assert_eq!(expected.distinct(), 2 * 44 - 1, "tp 37 keeps only (0)");
        assert_eq!(certain.uncertain(), 4, "tp 37 with 1047, 1048, 1049 and 1050");
        assert_eq!(expected.count(&CanonicalVerdict { tp: 38, valuation: "(1050)".into() }), 1);
        assert_eq!(expected.count(&CanonicalVerdict { tp: 37, valuation: "(0)".into() }), 1);
        // A second generation reads the cache.
        fs::remove_file(&verimon).unwrap();
        let again = CertainVerdicts::generate(&spec, Completions::of(&trace, OracleTpBase::Zero, IntervalHorizon::Unbounded)).unwrap();
        assert_eq!((again.files(), again.expected()), (certain.files(), certain.expected()));
        let _ = fs::remove_dir_all(&dir);
    }
}
