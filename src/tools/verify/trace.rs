//! The input of a verify run as time points: every fact of the trace grouped
//! by its time point, the delivery units the file groups them in, and the
//! file's own claims. A [`Schedule`](super::schedule::Schedule) permutes the
//! units and places timestamps and claims; the trace itself never changes.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::ops::Range;
use std::path::{Path, PathBuf};

use crate::parser::csv_parser::{apply_signature_to_fact, parser_extended_wrapper, ParserReturn};
use crate::parser::formula_syntax_tree::Formula;
use crate::parser::signature_parser::PredSig;
use crate::tools::claims::ClaimLine;
use crate::tools::prefixed::strip_due_prefix;

/// How the lines of a trace file are spelled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TraceFormat {
    /// TimelyMon CSV: facts, `>WATERMARK w<` and `>ELAPSED tp<` lines.
    Csv,
    /// The same lines, each behind a `<due>\t` prefix (the artifact's paced
    /// streams), which is stripped with the driver's rule.
    Prefixed,
}

impl TraceFormat {
    pub fn name(self) -> &'static str {
        match self {
            TraceFormat::Csv => "csv",
            TraceFormat::Prefixed => "prefixed",
        }
    }

    pub fn parse(s: &str) -> Option<TraceFormat> {
        [TraceFormat::Csv, TraceFormat::Prefixed].into_iter().find(|f| f.name() == s.trim())
    }

    /// `*.prefixed` is read as `Prefixed`, every other file as `Csv`.
    pub fn for_path(path: &Path) -> TraceFormat {
        match path.extension() {
            Some(ext) if ext == "prefixed" => TraceFormat::Prefixed,
            _ => TraceFormat::Csv,
        }
    }

    fn content(self, raw: &str) -> &str {
        match self {
            TraceFormat::Csv => raw,
            TraceFormat::Prefixed => strip_due_prefix(raw),
        }
    }
}

/// Where a trace comes from: the file, its spelling and how many of its lines
/// are read (`None` = all; a prefix of an agreed excerpt is agreed data).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceSource {
    pub path: PathBuf,
    pub format: TraceFormat,
    pub prefix_lines: Option<usize>,
}

impl TraceSource {
    /// The whole file, in the format its name implies.
    pub fn new(path: PathBuf) -> TraceSource {
        let format = TraceFormat::for_path(&path);
        TraceSource { path, format, prefix_lines: None }
    }

    /// `<path> <format> prefix=<n|all>`, the trace line of a `.schedule` file.
    pub fn describe(&self) -> String {
        let prefix = self.prefix_lines.map_or("all".to_string(), |n| n.to_string());
        format!("{} {} prefix={prefix}", self.path.display(), self.format.name())
    }
}

/// One time point: its number, its timestamp (from its fact lines or a
/// timestamp line; `None` = the trace gives it none) and its facts in file
/// order.
#[derive(Clone, Debug, PartialEq)]
pub struct TracePoint {
    pub tp: usize,
    pub ts: Option<usize>,
    pub facts: Vec<Formula>,
}

/// Facts `facts` (indices into the point's file-order facts) of point `point`
/// (an index into [`Trace::points`]): what one delivery gives the monitor.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FactSpan {
    pub point: u32,
    pub facts: Range<u32>,
}

/// A delivery unit as `parse_file_to_segments` groups lines: consecutive file
/// lines of one tp. A WATERMARK line closes the current unit and keeps it even
/// when it is empty (a carrier); a timestamp line closes it and keeps it only
/// when it holds a fact; ELAPSED lines do not close units; at the end of the
/// file the open unit is kept unless no fact followed the last WATERMARK or
/// timestamp line. A carrier before any fact has no point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unit {
    pub point: Option<u32>,
    pub facts: Range<u32>,
}

impl Unit {
    pub fn is_carrier(&self) -> bool {
        self.facts.is_empty()
    }

    /// The facts the unit delivers; `None` for a carrier.
    pub fn span(&self) -> Option<FactSpan> {
        match self.point {
            Some(point) if !self.is_carrier() => Some(FactSpan { point, facts: self.facts.clone() }),
            _ => None,
        }
    }
}

/// A claim line of the file, after `units_before` units: the units closed
/// before it, plus the open unit when it already holds a fact (a claim inside
/// a unit counts as after that whole unit, which only adds facts before it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileClaim {
    pub units_before: u32,
    pub claim: ClaimLine,
}

pub struct Trace {
    /// Sorted by tp. Includes the points that exist only through a file
    /// ELAPSED claim (no facts, no timestamp) and those that exist only
    /// through a timestamp line (no facts).
    points: Vec<TracePoint>,
    units: Vec<Unit>,
    claims: Vec<FileClaim>,
    /// Every point with a timestamp has ts == tp.
    tp_eq_ts: bool,
    source: TraceSource,
}

/// The first place where timestamps decrease along `(tp, ts)` pairs given in
/// tp order, as (prev_tp, prev_ts, tp, ts). MFOTL traces require
/// non-decreasing timestamps; VeriMon aborts on the first regression ("ERROR:
/// Out of order timestamp"), which silently truncates the oracle there, and
/// the monitor's timestamp arithmetic assumes them too.
pub fn first_ts_regression(pairs: impl IntoIterator<Item = (usize, usize)>) -> Option<(usize, usize, usize, usize)> {
    let mut prev: Option<(usize, usize)> = None;
    for (tp, ts) in pairs {
        if let Some((ptp, pts)) = prev {
            if ts < pts {
                return Some((ptp, pts, tp, ts));
            }
        }
        prev = Some((tp, ts));
    }
    None
}

/// The time points of a trace while it is read, in order of first appearance.
#[derive(Default)]
struct PointTable {
    points: Vec<TracePoint>,
    index: HashMap<usize, u32>,
}

impl PointTable {
    fn point(&mut self, tp: usize) -> u32 {
        let next = self.points.len() as u32;
        let points = &mut self.points;
        *self.index.entry(tp).or_insert_with(|| {
            points.push(TracePoint { tp, ts: None, facts: Vec::new() });
            next
        })
    }

    /// A point has one timestamp; a second, different one is an error.
    fn set_ts(&mut self, point: u32, ts: usize) -> Result<(), String> {
        let p = &mut self.points[point as usize];
        match p.ts {
            None => {
                p.ts = Some(ts);
                Ok(())
            }
            Some(t) if t == ts => Ok(()),
            Some(t) => Err(format!("tp {} has two timestamps, {t} and {ts}", p.tp)),
        }
    }

    fn len_of(&self, point: u32) -> u32 {
        self.points[point as usize].facts.len() as u32
    }
}

/// The unit being read: its point and where its facts start.
#[derive(Clone, Copy)]
struct OpenUnit {
    point: u32,
    start: u32,
}

impl Trace {
    /// Reads at most `src.prefix_lines` lines, each parsed by the monitor's own
    /// line parser. The signature is applied per fact; a fact it rejects is an
    /// error (verify inputs must be clean), as is a line that does not parse or
    /// that the parser refuses, a time point whose lines give two timestamps
    /// and timestamps that decrease along tp.
    pub fn read(src: &TraceSource, sig: &[PredSig]) -> Result<Trace, String> {
        let file = File::open(&src.path).map_err(|e| format!("cannot open {}: {e}", src.path.display()))?;
        let at = |no: usize| format!("{}:{}", src.path.display(), no + 1);
        let mut table = PointTable::default();
        // Units name points by first appearance until the points are sorted.
        let mut units: Vec<Unit> = Vec::new();
        let mut claims: Vec<FileClaim> = Vec::new();
        let mut open: Option<OpenUnit> = None;
        // The open unit was closed by a WATERMARK or a timestamp line, and no
        // fact came after it.
        let mut closed = false;
        let limit = src.prefix_lines.unwrap_or(usize::MAX);
        for (no, line) in BufReader::new(file).lines().take(limit).enumerate() {
            let raw = line.map_err(|e| format!("{}: {e}", at(no)))?;
            let line = src.format.content(&raw);
            match parser_extended_wrapper(line) {
                ParserReturn::Data(tp, ts, mut fact) => {
                    apply_signature_to_fact(&mut fact, sig, tp).map_err(|e| format!("{}: {e}", at(no)))?;
                    let point = table.point(tp);
                    if let Some(ts) = ts {
                        table.set_ts(point, ts).map_err(|e| format!("{}: {e}", at(no)))?;
                    }
                    match open {
                        Some(o) if o.point == point => {}
                        _ => {
                            if let Some(o) = open {
                                let end = table.len_of(o.point);
                                if end > o.start {
                                    units.push(Unit { point: Some(o.point), facts: o.start..end });
                                }
                            }
                            open = Some(OpenUnit { point, start: table.len_of(point) });
                        }
                    }
                    table.points[point as usize].facts.push(fact);
                    closed = false;
                }
                ParserReturn::Timestamp(tp, ts) => {
                    let point = table.point(tp);
                    table.set_ts(point, ts).map_err(|e| format!("{}: {e}", at(no)))?;
                    if let Some(o) = open.as_mut() {
                        let end = table.len_of(o.point);
                        if end > o.start {
                            units.push(Unit { point: Some(o.point), facts: o.start..end });
                        }
                        o.start = end;
                    }
                    closed = true;
                }
                ParserReturn::Watermark(w) => {
                    match open.as_mut() {
                        Some(o) => {
                            let end = table.len_of(o.point);
                            units.push(Unit { point: Some(o.point), facts: o.start..end });
                            o.start = end;
                        }
                        None => units.push(Unit { point: None, facts: 0..0 }),
                    }
                    claims.push(FileClaim { units_before: units.len() as u32, claim: ClaimLine::Watermark(w) });
                    closed = true;
                }
                ParserReturn::Elapsed(tp) => {
                    table.point(tp);
                    let pending = open.is_some_and(|o| table.len_of(o.point) > o.start) as u32;
                    claims.push(FileClaim { units_before: units.len() as u32 + pending, claim: ClaimLine::Elapsed(tp) });
                }
                ParserReturn::Refused(why) => return Err(format!("{}: {why}", at(no))),
                ParserReturn::Error(_) => {
                    if !line.trim().is_empty() {
                        return Err(format!("{}: cannot parse `{line}`", at(no)));
                    }
                }
            }
        }
        if !closed {
            match open {
                Some(o) => units.push(Unit { point: Some(o.point), facts: o.start..table.len_of(o.point) }),
                None => units.push(Unit { point: None, facts: 0..0 }),
            }
        }
        if table.points.is_empty() {
            return Err(format!("{} has no facts, timestamp lines or ELAPSED claims", src.path.display()));
        }

        // Points in tp order; units follow their points.
        let mut order: Vec<u32> = (0..table.points.len() as u32).collect();
        order.sort_unstable_by_key(|&i| table.points[i as usize].tp);
        let mut rank = vec![0u32; order.len()];
        for (new, &old) in order.iter().enumerate() {
            rank[old as usize] = new as u32;
        }
        let mut slots: Vec<Option<TracePoint>> = table.points.into_iter().map(Some).collect();
        let points: Vec<TracePoint> = order.iter().map(|&i| slots[i as usize].take().unwrap()).collect();
        for unit in units.iter_mut() {
            unit.point = unit.point.map(|p| rank[p as usize]);
        }

        if let Some((ptp, pts, tp, ts)) = first_ts_regression(points.iter().filter_map(|p| p.ts.map(|ts| (p.tp, ts)))) {
            return Err(format!(
                "{} is not timestamp-monotone: tp {ptp} has ts {pts} but tp {tp} has ts {ts} (MFOTL requires \
                 non-decreasing timestamps; the VeriMon oracle aborts mid-log on such input)",
                src.path.display()
            ));
        }
        let tp_eq_ts = points.iter().all(|p| p.ts.map_or(true, |ts| ts == p.tp));
        Ok(Trace { points, units, claims, tp_eq_ts, source: src.clone() })
    }

    pub fn points(&self) -> &[TracePoint] {
        &self.points
    }

    pub fn point(&self, point: u32) -> &TracePoint {
        &self.points[point as usize]
    }

    pub fn units(&self) -> &[Unit] {
        &self.units
    }

    pub fn file_claims(&self) -> &[FileClaim] {
        &self.claims
    }

    pub fn is_tp_eq_ts(&self) -> bool {
        self.tp_eq_ts
    }

    /// Under `--tp-eq-ts`, the trace's first and last time point: those its
    /// fact and timestamp lines name, which every cell delivers. The flag
    /// promises timestamp = time point for every time point from the lowest to
    /// the highest one the input names, so every time point in between has its
    /// number as timestamp: one without a line, one only a claim names and one
    /// whose fact lines carry no `ts=` included. The trace is the same in
    /// every cell only when no claim names a time point outside those (an
    /// ELAPSED, or an advancing WATERMARK w, which names w - 1): the cells that
    /// feed the file's claims would otherwise have a longer trace than the
    /// others. `Err` names that claim, or a fact or timestamp line whose
    /// timestamp is not its time point, which the flag drops.
    pub fn tp_eq_ts_domain(&self) -> Result<(usize, usize), String> {
        let mut named = self.points.iter().filter(|p| !p.facts.is_empty() || p.ts.is_some()).map(|p| p.tp);
        let first = named.next().ok_or("the trace has no fact or timestamp lines")?;
        let last = named.last().unwrap_or(first);
        if let Some(p) = self.points.iter().find(|p| p.ts.is_some_and(|ts| ts != p.tp)) {
            return Err(format!("tp {} has timestamp {}", p.tp, p.ts.unwrap()));
        }
        let outside = |tp: usize| tp < first || tp > last;
        let mut watermark = 0i64;
        for claim in &self.claims {
            let named = match claim.claim {
                ClaimLine::Elapsed(tp) => tp,
                ClaimLine::Watermark(w) if w > watermark => {
                    watermark = w;
                    (w - 1) as usize
                }
                ClaimLine::Watermark(_) => continue,
            };
            if outside(named) {
                let spelled = match claim.claim {
                    ClaimLine::Elapsed(tp) => format!(">ELAPSED {tp}<"),
                    ClaimLine::Watermark(w) => format!(">WATERMARK {w}<"),
                };
                return Err(format!(
                    "the file's {spelled} names tp {named}, outside the fact and timestamp lines' tps {first}..={last}"
                ));
            }
        }
        Ok((first, last))
    }

    /// The first time point without `--tp-eq-ts` that the trace gives no
    /// timestamp: a tp it skips, one below its first fact, one only a claim
    /// names (an ELAPSED, or a WATERMARK w beyond the facts, which names
    /// w - 1) or one whose fact lines carry no `ts=`. Without the flag the
    /// trace runs from time point 0 to the highest one the input names, and
    /// the timestamp contract gives each of them a timestamp: `None` when the
    /// trace keeps it.
    pub fn first_without_timestamp(&self) -> Option<usize> {
        let mut next = 0;
        for p in &self.points {
            if p.tp > next {
                return Some(next);
            }
            if p.ts.is_none() {
                return Some(p.tp);
            }
            next = p.tp + 1;
        }
        let highest = self
            .claims
            .iter()
            .filter_map(|c| match c.claim {
                ClaimLine::Watermark(w) if w > 0 => Some(w as usize - 1),
                _ => None,
            })
            .max();
        highest.filter(|&h| h >= next).map(|_| next)
    }

    pub fn source(&self) -> &TraceSource {
        &self.source
    }

    /// The index of the point with this tp.
    pub fn point_of_tp(&self, tp: usize) -> Option<usize> {
        self.points.binary_search_by_key(&tp, |p| p.tp).ok()
    }

    /// The facts a span delivers.
    pub fn facts(&self, span: &FactSpan) -> &[Formula] {
        let p = &self.points[span.point as usize];
        &p.facts[span.facts.start as usize..span.facts.end as usize]
    }

    pub fn fact_count(&self) -> usize {
        self.points.iter().map(|p| p.facts.len()).sum()
    }

    pub fn min_tp(&self) -> Option<usize> {
        self.points.first().map(|p| p.tp)
    }

    pub fn max_tp(&self) -> Option<usize> {
        self.points.last().map(|p| p.tp)
    }

    /// The smallest and largest timestamp of the trace.
    pub fn ts_span(&self) -> Option<(usize, usize)> {
        let mut tss = self.points.iter().filter_map(|p| p.ts);
        let first = tss.next()?;
        Some(tss.fold((first, first), |(lo, hi), ts| (lo.min(ts), hi.max(ts))))
    }

    /// The trace without its file ELAPSED claims and without the points that
    /// exist only through them: what `parse_file_to_segments` sees.
    #[cfg(test)]
    pub(crate) fn without_elapsed_claims(&self) -> Trace {
        let keep: Vec<bool> = self.points.iter().map(|p| !p.facts.is_empty() || p.ts.is_some()).collect();
        let mut rank = vec![None; self.points.len()];
        let mut next = 0u32;
        for (i, k) in keep.iter().enumerate() {
            if *k {
                rank[i] = Some(next);
                next += 1;
            }
        }
        let points = self.points.iter().zip(&keep).filter(|(_, k)| **k).map(|(p, _)| p.clone()).collect();
        let units = self
            .units
            .iter()
            .map(|u| Unit { point: u.point.and_then(|p| rank[p as usize]), facts: u.facts.clone() })
            .collect();
        let claims = self.claims.iter().copied().filter(|c| matches!(c.claim, ClaimLine::Watermark(_))).collect();
        Trace { points, units, claims, tp_eq_ts: self.tp_eq_ts, source: self.source.clone() }
    }
}

/// The repository's verify fixtures: every `*.csv` under `data/Regression`
/// and `data/OpenBugs` (with `coverage_fuzz_finds`), and
/// `data/Aggregation/agg_ab_small.csv`.
#[cfg(test)]
pub(crate) fn tracked_fixtures() -> Vec<PathBuf> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut out = vec![root.join("data/Aggregation/agg_ab_small.csv")];
    for dir in ["data/Regression", "data/OpenBugs", "data/OpenBugs/coverage_fuzz_finds"] {
        let mut files: Vec<PathBuf> = std::fs::read_dir(root.join(dir))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "csv"))
            .collect();
        files.sort();
        out.extend(files);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::csv_parser::{parse_file_to_segments, Segment};

    fn write_tmp(name: &str, text: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("verify_trace_{}_{name}", std::process::id()));
        std::fs::write(&p, text).unwrap();
        p
    }

    #[test]
    fn ts_regression_is_detected_and_located() {
        assert_eq!(first_ts_regression([(0, 0), (3, 2), (5, 1)]), Some((3, 2, 5, 1)));
        assert_eq!(first_ts_regression([(0, 0), (3, 2), (5, 2)]), None);
    }

    /// The unit list of the file at `path` equals `parse_file_to_segments`'
    /// Seg list (tp, fact count, carriers), and the WATERMARK positions its
    /// Epochs; its timestamp segments are the timestamps of the trace's
    /// points without facts and of those whose fact lines carry none.
    fn assert_units_match_parse_file_to_segments(path: &Path) {
        let trace = Trace::read(&TraceSource::new(path.to_path_buf()), &[]).unwrap_or_else(|e| panic!("{e}"));
        let mut want_units = Vec::new();
        let mut want_epochs = Vec::new();
        let mut stamped = Vec::new();
        for seg in parse_file_to_segments(path.to_path_buf()).unwrap_or_else(|e| panic!("{}: {e}", path.display())) {
            match seg {
                Segment::Seg(tp, _, facts) => want_units.push((tp, facts)),
                Segment::Epoch(w) => want_epochs.push((want_units.len(), w)),
                Segment::Timestamp(tp, ts) => stamped.push((tp, ts)),
            }
        }
        let got_units: Vec<(usize, Vec<Formula>)> = trace
            .units()
            .iter()
            .map(|u| match u.span() {
                Some(span) => (trace.point(span.point).tp, trace.facts(&span).to_vec()),
                None => (u.point.map_or(0, |p| trace.point(p).tp), Vec::new()),
            })
            .collect();
        assert_eq!(got_units, want_units, "{}", path.display());
        let got_epochs: Vec<(usize, i64)> = trace
            .file_claims()
            .iter()
            .filter_map(|c| match c.claim {
                ClaimLine::Watermark(w) => Some((c.units_before as usize, w)),
                ClaimLine::Elapsed(_) => None,
            })
            .collect();
        assert_eq!(got_epochs, want_epochs, "{}", path.display());
        for (tp, ts) in stamped {
            let p = &trace.points()[trace.point_of_tp(tp).unwrap()];
            assert_eq!(p.ts, Some(ts), "{}: tp {tp}", path.display());
        }
    }

    /// On every tracked fixture.
    #[test]
    fn units_match_parse_file_to_segments() {
        for path in tracked_fixtures() {
            assert_units_match_parse_file_to_segments(&path);
        }
    }

    /// A timestamp line gives its time point its timestamp, a point of its
    /// own when no fact names it, and closes the open unit as
    /// `parse_file_to_segments` closes its segment.
    #[test]
    fn timestamp_lines_give_points_their_timestamps() {
        let p = write_tmp(
            "stamped.csv",
            "A, tp=0, ts=0, x0=1\nA, tp=1, x0=1\ntp=1, ts=5\nA, tp=1, x0=2\ntp=2, ts=7\nB, tp=1, x0=3\n\
             >WATERMARK 3<\ntp=3, ts=9\n>WATERMARK 4<\ntp=4, ts=9\n",
        );
        assert_units_match_parse_file_to_segments(&p);
        let t = Trace::read(&TraceSource::new(p), &[]).unwrap();
        let pts: Vec<(usize, Option<usize>, usize)> = t.points().iter().map(|p| (p.tp, p.ts, p.facts.len())).collect();
        assert_eq!(pts, vec![(0, Some(0), 1), (1, Some(5), 3), (2, Some(7), 0), (3, Some(9), 0), (4, Some(9), 0)]);
        let units: Vec<(Option<u32>, Range<u32>)> = t.units().iter().map(|u| (u.point, u.facts.clone())).collect();
        assert_eq!(units, vec![(Some(0), 0..1), (Some(1), 0..1), (Some(1), 1..2), (Some(1), 2..3), (Some(1), 3..3)]);
        let err = Trace::read(&TraceSource::new(write_tmp("stamped_twice.csv", "A, tp=1, ts=1, x0=1\ntp=1, ts=2\n")), &[]);
        assert!(err.err().unwrap().contains("two timestamps"));
    }

    /// Without `--tp-eq-ts` the trace runs from time point 0 to the highest
    /// one the input names, and the first of them without a timestamp is
    /// found wherever it lies; a timestamp line gives a time point without
    /// facts its timestamp.
    #[test]
    fn the_first_time_point_without_a_timestamp() {
        let first = |name: &str, text: &str| Trace::read(&TraceSource::new(write_tmp(name, text)), &[]).unwrap().first_without_timestamp();
        assert_eq!(first("kept.csv", "A, tp=0, ts=0, x0=1
tp=1, ts=2
A, tp=2, x0=1
A, tp=2, ts=3, x0=2
>WATERMARK 3<
"), None);
        assert_eq!(first("kept_elapsed.csv", "A, tp=0, ts=0, x0=1
>ELAPSED 0<
A, tp=1, ts=1, x0=1
"), None);
        assert_eq!(first("skipped.csv", "A, tp=0, ts=0, x0=1
A, tp=2, ts=3, x0=1
"), Some(1));
        assert_eq!(first("below.csv", "A, tp=3, ts=3, x0=1
A, tp=4, ts=4, x0=1
"), Some(0));
        assert_eq!(first("claimed.csv", "A, tp=0, ts=0, x0=1
>ELAPSED 1<
A, tp=2, ts=3, x0=1
"), Some(1));
        assert_eq!(first("claimed_above.csv", "A, tp=0, ts=0, x0=1
>ELAPSED 1<
"), Some(1));
        assert_eq!(first("no_ts.csv", "A, tp=0, ts=0, x0=1
A, tp=1, x0=1
A, tp=2, ts=3, x0=1
"), Some(1));
        assert_eq!(first("watermark_above.csv", "A, tp=0, ts=0, x0=1
A, tp=1, ts=1, x0=1
>WATERMARK 4<
"), Some(2));
        assert_eq!(first("watermark_next.csv", "A, tp=0, ts=0, x0=1
A, tp=1, ts=1, x0=1
>WATERMARK 2<
"), None);
    }

    /// Every tracked fixture keeps the timestamp contract. soak_flake_168
    /// keeps it through the timestamp line of its tp 37: without that line
    /// only its claim names tp 37.
    #[test]
    fn every_tracked_fixture_gives_every_time_point_a_timestamp() {
        for path in tracked_fixtures() {
            let trace = Trace::read(&TraceSource::new(path.clone()), &[]).unwrap();
            assert_eq!(trace.first_without_timestamp(), None, "{}", path.display());
        }
        let soak = std::fs::read_to_string(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/OpenBugs/soak_flake_168.csv")).unwrap();
        let line = "tp=37, ts=49\n";
        assert_eq!(soak.matches(line).count(), 1, "soak_flake_168.csv gives tp 37 its timestamp on one line");
        let without = Trace::read(&TraceSource::new(write_tmp("soak_without_37.csv", &soak.replace(line, ""))), &[]).unwrap();
        assert_eq!(without.point_of_tp(37).map(|p| without.points()[p].ts), Some(None));
        assert_eq!(without.first_without_timestamp(), Some(37));
    }

    #[test]
    fn elapsed_claims_add_points_and_positions() {
        let p = write_tmp(
            "elapsed.csv",
            "A, tp=2, ts=5, x0=1, x1=1\n>ELAPSED 2<\n>ELAPSED 0<\nB, tp=1, ts=3, x0=1, x1=1\n\
             B, tp=1, ts=3, x0=2, x1=2\n>ELAPSED 1<\n",
        );
        let t = Trace::read(&TraceSource::new(p), &[]).unwrap();
        let pts: Vec<(usize, Option<usize>, usize)> = t.points().iter().map(|p| (p.tp, p.ts, p.facts.len())).collect();
        // tp 0 exists only through its claim, which gives it no timestamp
        assert_eq!(pts, vec![(0, None, 0), (1, Some(3), 2), (2, Some(5), 1)]);
        let before: Vec<u32> = t.file_claims().iter().map(|c| c.units_before).collect();
        assert_eq!(before, vec![1, 1, 2]);
        assert_eq!(t.units().len(), 2);
        assert!(!t.is_tp_eq_ts());
        assert_eq!(t.fact_count(), 3);
        assert_eq!(t.ts_span(), Some((3, 5)));
    }

    /// Under `--tp-eq-ts` the trace runs from the first to the last fact's
    /// time point, empty time points, time points only a claim names and fact
    /// lines without `ts=` included; a claim naming a time point outside the
    /// facts, or a fact line whose timestamp is not its time point, has no
    /// such trace.
    #[test]
    fn the_tp_eq_ts_trace_runs_from_the_first_to_the_last_fact() {
        let domain = |name: &str, text: &str| Trace::read(&TraceSource::new(write_tmp(name, text)), &[]).unwrap().tp_eq_ts_domain();
        let full = "A, tp=3, ts=3, x0=1\n>WATERMARK 4<\nA, tp=4, ts=4, x0=1\n>ELAPSED 4<\nA, tp=5, ts=5, x0=2\n>WATERMARK 6<\n";
        assert_eq!(domain("full.csv", full), Ok((3, 5)));
        assert_eq!(domain("empty.csv", "A, tp=3, ts=3, x0=1\nA, tp=5, ts=5, x0=1\n"), Ok((3, 5)));
        assert_eq!(domain("claimed.csv", "A, tp=3, ts=3, x0=1\n>ELAPSED 4<\nA, tp=5, ts=5, x0=1\n"), Ok((3, 5)));
        assert_eq!(domain("no_ts.csv", "A, tp=3, ts=3, x0=1\nA, tp=4, x0=1\n"), Ok((3, 4)));
        assert_eq!(domain("shifted.csv", "A, tp=3, ts=4, x0=1\n"), Err("tp 3 has timestamp 4".into()));
        assert_eq!(
            domain("above.csv", "A, tp=3, ts=3, x0=1\n>WATERMARK 6<\n"),
            Err("the file's >WATERMARK 6< names tp 5, outside the fact and timestamp lines' tps 3..=3".into())
        );
        assert_eq!(
            domain("below.csv", ">WATERMARK 3<\nA, tp=3, ts=3, x0=1\n"),
            Err("the file's >WATERMARK 3< names tp 2, outside the fact and timestamp lines' tps 3..=3".into())
        );
        assert_eq!(
            domain("elapsed_below.csv", ">ELAPSED 1<\nA, tp=3, ts=3, x0=1\n"),
            Err("the file's >ELAPSED 1< names tp 1, outside the fact and timestamp lines' tps 3..=3".into())
        );
        let regressing = "A, tp=3, ts=3, x0=1\n>WATERMARK 4<\n>WATERMARK 2<\nA, tp=4, ts=4, x0=1\n";
        assert_eq!(domain("regressing.csv", regressing), Ok((3, 4)), "a WATERMARK that does not advance names nothing");
        assert_eq!(domain("claims_only.csv", ">ELAPSED 1<\n"), Err("the trace has no fact or timestamp lines".into()));
        // a timestamp line names its time point as a fact line does
        let stamped = "tp=2, ts=2\nA, tp=3, ts=3, x0=1\ntp=5, ts=5\n>ELAPSED 4<\n";
        assert_eq!(domain("stamped_domain.csv", stamped), Ok((2, 5)));
        assert_eq!(domain("stamped_only.csv", "tp=2, ts=2\n"), Ok((2, 2)));
        assert_eq!(domain("stamped_off.csv", "A, tp=3, ts=3, x0=1\ntp=4, ts=5\n"), Err("tp 4 has timestamp 5".into()));
    }

    #[test]
    fn inconsistent_inputs_are_errors() {
        for (name, text, want) in [
            ("two_ts.csv", "A, tp=1, ts=1, x0=1\nA, tp=1, ts=2, x0=2\n", "two timestamps"),
            ("claim_ts.csv", "A, tp=1, ts=1, x0=1\n>ELAPSED 1 @ 4<\n", "ELAPSED no longer carries a timestamp"),
            ("regress.csv", "A, tp=1, ts=5, x0=1\nA, tp=2, ts=4, x0=2\n", "not timestamp-monotone"),
            ("garbage.csv", "A, tp=1, ts=1, x0=1\nnot a line\n", "cannot parse"),
        ] {
            let err = Trace::read(&TraceSource::new(write_tmp(name, text)), &[]).err().unwrap();
            assert!(err.contains(want), "{name}: {err}");
        }
        let sig = vec![("A".to_string(), vec![crate::parser::signature_parser::SigType::INT; 2])];
        let err = Trace::read(&TraceSource::new(write_tmp("arity.csv", "A, tp=1, ts=1, x0=1\n")), &sig).err().unwrap();
        assert!(err.contains("signature declares"), "{err}");
    }

    #[test]
    fn prefix_lines_and_prefixed_format() {
        let p = write_tmp("p.prefixed", "100\tA, tp=0, ts=7, x0=1\n100\t>ELAPSED 0<\n108\tA, tp=1, ts=8, x0=1\n");
        let src = TraceSource::new(p.clone());
        assert_eq!(src.format, TraceFormat::Prefixed);
        let t = Trace::read(&src, &[]).unwrap();
        assert_eq!(t.points().len(), 2);
        let t2 = Trace::read(&TraceSource { prefix_lines: Some(2), ..src }, &[]).unwrap();
        assert_eq!(t2.points().len(), 1);
        assert_eq!(t2.file_claims().len(), 1);
    }

    /// The Nokia excerpt (its claims without timestamps): 2,000 facts and 997
    /// ELAPSED claims in the artifact's order, the same points as the in-order
    /// `trace.csv`. Skipped when absent.
    #[test]
    fn nokia_stream_prefixed_matches_its_in_order_trace() {
        let stream = crate::tools::external_inputs::agreed::NOKIA_STREAM_ELAPSED_NO_TS.path();
        let inorder = crate::tools::external_inputs::Root::NokiaSynthetic.dir().join("trace.csv");
        if !stream.exists() || !inorder.exists() {
            eprintln!("skipped: {} or {} not present", stream.display(), inorder.display());
            return;
        }
        let s = Trace::read(&TraceSource::new(stream), &[]).unwrap();
        let t = Trace::read(&TraceSource::new(inorder), &[]).unwrap();
        assert_eq!(s.fact_count(), 2000);
        let elapsed = s.file_claims().iter().filter(|c| matches!(c.claim, ClaimLine::Elapsed(_))).count();
        assert_eq!(elapsed, 997);
        assert_eq!(s.file_claims().len(), 997);
        let key = |t: &Trace| -> Vec<(usize, Option<usize>, Vec<Formula>)> {
            t.points()
                .iter()
                .map(|p| {
                    let mut f = p.facts.clone();
                    f.sort();
                    (p.tp, p.ts, f)
                })
                .collect()
        };
        assert_eq!(key(&s), key(&t));
    }
}
