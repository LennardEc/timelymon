//! Assumption-derived input-completeness claims for traces whose source
//! announces none (the `claim_gen` tool).
//!
//! A source such as the Wikimedia EventStreams interface delivers events out
//! of order and never says that a time point is complete. Monitoring negation
//! and aggregation over it needs a component that turns a stated assumption
//! about the stream's timing into claims. This module is that component. Every
//! rule is evaluated on the clocks recorded with the trace (event timestamps
//! and the per-line receipt times of the `.rx` sidecar), never on the wall
//! clock of the replay, so the claim set is a deterministic function of the
//! recorded trace and does not depend on replay speed.
//!
//! * Arrival rule (grace y): a time point settles y after its first event was
//!   received. Settling follows receipt order, so the claims are out of order
//!   in tp exactly where the stream delivers out of order. It is falsified
//!   only by a straggler of the same time point received more than y after
//!   the first one, and it never speaks about time points without events.
//! * Frontier rule (grace Y): a time point settles once the largest event
//!   timestamp received exceeds its own timestamp by more than Y. Claims come
//!   in tp order, empty time points included, and stop when the stream stops.
//!   It is falsified by events whose reorder depth (frontier - ts) exceeds Y.
//! * Publication rule (grace L): a time point settles once the receipt clock's
//!   second exceeds its timestamp by more than L (suite D's lateness rule).
//!   Claims come in tp order; falsified by events published more than L late.
//!
//! Claims are emitted as `>ELAPSED <tp> @ <ts><` (consumed by the per-time-point
//! branches and ooomon) and/or rebuilt into the contiguous settled prefix as
//! `>WATERMARK <tp><`, where a watermark w settles every tp < w (the capability
//! downgrade of the development branch). The decorated spelling is
//! MonitoringFace's; every monitor also reads it. Excluded ranges are never
//! claimed, so the watermark rebuild stops at the first one by design.
//!
//! The generator sees every fact after every claim it made, so it also counts
//! claim violations: facts received at a time point that was already claimed.
//! `measure` predicts those counts for each rule and grace, and the two must
//! agree exactly.

mod audit;
mod engine;
mod measure;
#[cfg(test)]
mod tests;

pub use audit::{run_audit, AuditReport};
pub use engine::{run_generate, Claim, GenConfig, GenReport, GenSink, ViolationRec};
pub use measure::{run_measure, MeasureReport, Thresholds};

use crate::parser::csv_parser::scan_tp_ts;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Lines};
use std::path::{Path, PathBuf};
use std::str::FromStr;

/// The rule that made a claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Rule {
    Arrival = 1,
    Frontier = 2,
    Publication = 3,
    Flush = 4,
}

impl Rule {
    pub const ALL: [Rule; 4] = [Rule::Arrival, Rule::Frontier, Rule::Publication, Rule::Flush];

    pub fn name(self) -> &'static str {
        match self {
            Rule::Arrival => "arrival",
            Rule::Frontier => "frontier",
            Rule::Publication => "publication",
            Rule::Flush => "flush",
        }
    }

    /// Index into per-rule counter arrays.
    pub fn slot(self) -> usize {
        self as usize - 1
    }

    fn from_code(code: u8) -> Rule {
        match code {
            1 => Rule::Arrival,
            2 => Rule::Frontier,
            3 => Rule::Publication,
            _ => Rule::Flush,
        }
    }
}

/// Which time points exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UniverseMode {
    /// Every second of the window is a time point and tp = ts. Time points
    /// without events exist and can be claimed: the live encoding.
    Seconds,
    /// The time points are exactly those occurring in the trace (for example
    /// suite D's dense numbering, tp = rank of the event second). Requires one
    /// pass over the trace before claim generation.
    Trace,
}

impl FromStr for UniverseMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "seconds" => Ok(UniverseMode::Seconds),
            "trace" => Ok(UniverseMode::Trace),
            other => Err(format!("unknown universe `{other}` (seconds | trace)")),
        }
    }
}

/// The claimable time points: sorted by tp, timestamps non-decreasing,
/// restricted to the window `[start, end)` of timestamps.
pub struct Universe {
    mode: UniverseMode,
    start: usize,
    tps: Vec<usize>,
    tss: Vec<usize>,
    excluded: Vec<bool>,
    index: HashMap<usize, usize>,
}

fn in_ranges(ts: usize, ranges: &[(usize, usize)]) -> bool {
    ranges.iter().any(|&(a, b)| a <= ts && ts < b)
}

impl Universe {
    /// Every second of `[start, end)`; seconds in an excluded range `[a, b)`
    /// are never claimed.
    pub fn seconds(start: usize, end: usize, exclude: &[(usize, usize)]) -> Result<Universe, String> {
        if end <= start {
            return Err(format!("empty window [{start}, {end})"));
        }
        let tps: Vec<usize> = (start..end).collect();
        let excluded = tps.iter().map(|&t| in_ranges(t, exclude)).collect();
        Ok(Universe {
            mode: UniverseMode::Seconds,
            start,
            tss: tps.clone(),
            tps,
            excluded,
            index: HashMap::new(),
        })
    }

    /// The time points of a trace, given as distinct `(tp, ts)` pairs.
    pub fn from_trace_pairs(
        pairs: &[(usize, usize)],
        start: usize,
        end: usize,
        exclude: &[(usize, usize)],
    ) -> Result<Universe, String> {
        let mut v: Vec<(usize, usize)> = pairs
            .iter()
            .copied()
            .filter(|&(_, ts)| start <= ts && ts < end)
            .collect();
        v.sort_unstable();
        v.dedup();
        for w in v.windows(2) {
            if w[0].0 == w[1].0 {
                return Err(format!("time point {} carries two timestamps ({} and {})", w[0].0, w[0].1, w[1].1));
            }
            if w[1].1 < w[0].1 {
                return Err(format!(
                    "time point {} has timestamp {} below its predecessor {} at {}: \
                     timestamps must not decrease along time points",
                    w[1].0, w[1].1, w[0].0, w[0].1
                ));
            }
        }
        let tps: Vec<usize> = v.iter().map(|p| p.0).collect();
        let tss: Vec<usize> = v.iter().map(|p| p.1).collect();
        let excluded = tss.iter().map(|&t| in_ranges(t, exclude)).collect();
        let index = tps.iter().enumerate().map(|(i, &tp)| (tp, i)).collect();
        Ok(Universe { mode: UniverseMode::Trace, start, tps, tss, excluded, index })
    }

    pub fn mode(&self) -> UniverseMode {
        self.mode
    }

    pub fn len(&self) -> usize {
        self.tps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tps.is_empty()
    }

    pub fn tp(&self, i: usize) -> usize {
        self.tps[i]
    }

    pub fn ts(&self, i: usize) -> usize {
        self.tss[i]
    }

    pub fn excluded(&self, i: usize) -> bool {
        self.excluded[i]
    }

    pub fn excluded_count(&self) -> usize {
        self.excluded.iter().filter(|&&e| e).count()
    }

    /// The index of a data line's time point, or `None` outside the window.
    pub fn locate(&self, tp: usize, ts: usize) -> Result<Option<usize>, String> {
        match self.mode {
            UniverseMode::Seconds => {
                if tp != ts {
                    return Err(format!(
                        "fact with tp {tp} and ts {ts}: the seconds universe needs tp = ts \
                         (use --universe trace for dense time-point numbering)"
                    ));
                }
                if ts < self.start || ts >= self.start + self.tps.len() {
                    Ok(None)
                } else {
                    Ok(Some(ts - self.start))
                }
            }
            UniverseMode::Trace => match self.index.get(&tp) {
                None => Ok(None),
                Some(&i) if self.tss[i] == ts => Ok(Some(i)),
                Some(&i) => Err(format!(
                    "fact at tp {tp} with ts {ts}, but the time point's timestamp is {}",
                    self.tss[i]
                )),
            },
        }
    }
}

/// A completeness claim as it appears in a trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimLine {
    /// `watermark w` / `>WATERMARK w<`: every tp < w is settled.
    Watermark(i64),
    /// `elapsed tp @ ts` / `>ELAPSED tp @ ts<`: exactly this time point is settled.
    Elapsed { tp: usize, ts: usize },
}

/// The decorated spelling every monitor reads (MonitoringFace's):
/// `>WATERMARK w<` and `>ELAPSED tp @ ts<`.
impl std::fmt::Display for ClaimLine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaimLine::Watermark(w) => write!(f, ">WATERMARK {w}<"),
            ClaimLine::Elapsed { tp, ts } => write!(f, ">ELAPSED {tp} @ {ts}<"),
        }
    }
}

/// One trace line as the claim tools see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Line<'a> {
    Data { tp: usize, ts: usize, pred: &'a str },
    /// A fact without a timestamp; claims need one.
    Untimed { tp: usize },
    Claim(ClaimLine),
    Other,
}

/// Classifies a line with the monitor's own `tp=`/`ts=` grammar.
pub fn classify(line: &str) -> Line<'_> {
    match scan_tp_ts(line) {
        Some((tp, Some(ts))) => Line::Data { tp, ts, pred: predicate(line) },
        Some((tp, None)) => Line::Untimed { tp },
        None => match parse_claim_line(line) {
            Some(c) => Line::Claim(c),
            None => Line::Other,
        },
    }
}

fn strip_step_prefix(s: &str) -> &str {
    match s.find('\'') {
        Some(i) if i > 0 && s[..i].bytes().all(|b| b.is_ascii_digit()) => s[i + 1..].trim_start(),
        _ => s,
    }
}

fn predicate(line: &str) -> &str {
    strip_step_prefix(line.split(',').next().unwrap_or("").trim()).trim()
}

fn keyword<'a>(kw: &str, s: &'a str) -> Option<&'a str> {
    match s.get(..kw.len()) {
        Some(head) if head.eq_ignore_ascii_case(kw) => Some(&s[kw.len()..]),
        _ => None,
    }
}

/// Parses the watermark and elapse lines of the trace grammar: an optional
/// step-counter prefix (`12'`), an optional `>`, the keyword, the number(s),
/// an optional `<`, and nothing else.
pub fn parse_claim_line(line: &str) -> Option<ClaimLine> {
    let s = strip_step_prefix(line.trim());
    let s = s.strip_prefix('>').unwrap_or(s).trim_start();
    let s = s.strip_suffix('<').unwrap_or(s).trim_end();
    if let Some(rest) = keyword("watermark", s) {
        let rest = rest.trim();
        let digits = rest.strip_prefix('-').unwrap_or(rest);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return rest.parse().ok().map(ClaimLine::Watermark);
    }
    if let Some(rest) = keyword("elapsed", s) {
        let (a, b) = rest.split_once('@')?;
        let (a, b) = (a.trim(), b.trim());
        if a.is_empty() || b.is_empty() || !a.bytes().chain(b.bytes()).all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some(ClaimLine::Elapsed { tp: a.parse().ok()?, ts: b.parse().ok()? });
    }
    None
}

/// Error for receipt times that go backwards: the precondition of every rule.
pub(crate) fn rx_regression(line_no: u64, rx: u64, prev: u64) -> String {
    format!(
        "receipt time decreases at trace line {line_no} ({rx} < {prev} ms): the trace is not in \
         ingestion order. Per-stream CSVs in replay order are not valid input; build the trace \
         and its .rx sidecar with tools/wikimedia_merge_traces.py"
    )
}

/// `trace.csv` -> `trace.rx`; any other name gets `.rx` appended.
pub fn default_rx_path(trace: &Path) -> PathBuf {
    match trace.extension() {
        Some(ext) if ext == "csv" => trace.with_extension("rx"),
        _ => {
            let mut s = trace.as_os_str().to_owned();
            s.push(".rx");
            PathBuf::from(s)
        }
    }
}

/// Trace lines paired with their receipt times from the sidecar.
pub struct PairedInput {
    trace: Lines<BufReader<File>>,
    rx: Lines<BufReader<File>>,
    line_no: u64,
    done: bool,
}

pub fn paired_input(trace: &Path, rx: &Path) -> Result<PairedInput, String> {
    let open = |p: &Path| {
        File::open(p)
            .map(|f| BufReader::with_capacity(1 << 20, f).lines())
            .map_err(|e| format!("cannot open {}: {e}", p.display()))
    };
    Ok(PairedInput { trace: open(trace)?, rx: open(rx)?, line_no: 0, done: false })
}

impl Iterator for PairedInput {
    type Item = Result<(String, u64), String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let line = match self.trace.next() {
            None => {
                self.done = true;
                return match self.rx.next() {
                    None => None,
                    Some(_) => Some(Err(format!(
                        "the rx sidecar has more lines than the trace ({} lines)",
                        self.line_no
                    ))),
                };
            }
            Some(Err(e)) => {
                self.done = true;
                return Some(Err(format!("trace line {}: {e}", self.line_no + 1)));
            }
            Some(Ok(l)) => l,
        };
        self.line_no += 1;
        let rx = match self.rx.next() {
            Some(Ok(r)) => match r.trim().parse::<u64>() {
                Ok(v) => v,
                Err(_) => {
                    self.done = true;
                    return Some(Err(format!("rx sidecar line {}: not a millisecond value: {r:?}", self.line_no)));
                }
            },
            Some(Err(e)) => {
                self.done = true;
                return Some(Err(format!("rx sidecar line {}: {e}", self.line_no)));
            }
            None => {
                self.done = true;
                return Some(Err(format!("the rx sidecar ends before trace line {}", self.line_no)));
            }
        };
        Some(Ok((line, rx)))
    }
}

/// The distinct `(tp, ts)` pairs of a trace, for `UniverseMode::Trace`.
pub fn scan_universe_pairs(trace: &Path) -> Result<Vec<(usize, usize)>, String> {
    let f = File::open(trace).map_err(|e| format!("cannot open {}: {e}", trace.display()))?;
    let mut seen: HashMap<usize, usize> = HashMap::new();
    for (n, line) in BufReader::with_capacity(1 << 20, f).lines().enumerate() {
        let line = line.map_err(|e| format!("trace line {}: {e}", n + 1))?;
        if let Line::Data { tp, ts, .. } = classify(&line) {
            match seen.insert(tp, ts) {
                Some(prev) if prev != ts => {
                    return Err(format!("trace line {}: tp {tp} with ts {ts}, earlier with ts {prev}", n + 1))
                }
                _ => {}
            }
        }
    }
    Ok(seen.into_iter().collect())
}

/// Parses a positional claims line `pos<TAB>utter_ms<TAB>claim`; `None` for
/// comment lines.
pub fn parse_claims_record(line: &str) -> Option<Result<(u64, String), String>> {
    if line.starts_with('#') || line.trim().is_empty() {
        return None;
    }
    let mut parts = line.splitn(3, '\t');
    let (pos, utter, text) = (parts.next(), parts.next(), parts.next());
    Some(match (pos.and_then(|p| p.parse::<u64>().ok()), utter.and_then(|u| u.parse::<u64>().ok()), text) {
        (Some(p), Some(_), Some(t)) if parse_claim_line(t).is_some() => Ok((p, t.to_string())),
        _ => Err(format!("malformed claims line: {line:?}")),
    })
}

/// Zips positional claims into a trace: a claim with position n is written
/// after the first n trace lines. The reference semantics for replay tools
/// that feed trace and claims separately.
pub fn zip_claims<T, C, W>(trace: T, claims: C, out: &mut W) -> Result<(u64, u64), String>
where
    T: Iterator<Item = Result<String, String>>,
    C: Iterator<Item = Result<(u64, String), String>>,
    W: std::io::Write,
{
    let werr = |e: std::io::Error| format!("write error: {e}");
    let mut claims = claims.peekable();
    let (mut lines, mut written) = (0u64, 0u64);
    let mut last_pos = 0u64;
    let mut emit_upto = |pos: u64, claims: &mut std::iter::Peekable<C>, out: &mut W| -> Result<u64, String> {
        let mut n = 0;
        while let Some(next) = claims.peek() {
            let p = match next {
                Ok((p, _)) => *p,
                Err(e) => return Err(e.clone()),
            };
            if p > pos {
                break;
            }
            if p < last_pos {
                return Err(format!("claims positions decrease ({p} after {last_pos})"));
            }
            last_pos = p;
            if let Some(Ok((_, text))) = claims.next() {
                writeln!(out, "{text}").map_err(werr)?;
                n += 1;
            }
        }
        Ok(n)
    };
    for line in trace {
        let line = line?;
        written += emit_upto(lines, &mut claims, out)?;
        writeln!(out, "{line}").map_err(werr)?;
        lines += 1;
    }
    written += emit_upto(lines, &mut claims, out)?;
    if let Some(rest) = claims.next() {
        return Err(match rest {
            Ok((p, _)) => format!("claim at position {p} lies beyond the trace ({lines} lines)"),
            Err(e) => e,
        });
    }
    Ok((lines, written))
}

/// Minimal JSON string escaping for the reports.
pub fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Quantile of a sorted slice (nearest rank, lower).
pub(crate) fn quantile<T: Copy + Default>(sorted: &[T], p: f64) -> T {
    if sorted.is_empty() {
        return T::default();
    }
    let i = ((p * sorted.len() as f64) as usize).min(sorted.len() - 1);
    sorted[i]
}

/// `{"n":..,"p50":..,...,"max":..}` of a sorted slice.
pub(crate) fn json_quantiles<T: Copy + Default + std::fmt::Display>(sorted: &[T]) -> String {
    let max = sorted.last().copied().unwrap_or_default();
    format!(
        "{{\"n\": {}, \"p50\": {}, \"p90\": {}, \"p99\": {}, \"p99.9\": {}, \"p99.99\": {}, \"max\": {}}}",
        sorted.len(),
        quantile(sorted, 0.5),
        quantile(sorted, 0.9),
        quantile(sorted, 0.99),
        quantile(sorted, 0.999),
        quantile(sorted, 0.9999),
        max
    )
}
