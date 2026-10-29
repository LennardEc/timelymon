//! A schedule: the exact sequence of deliveries one verify run gives the
//! monitor (facts, timestamps on their own, WATERMARK and ELAPSED claims),
//! built from a [`Trace`], a [`Cell`] and a seed, and always truthful: no
//! claim settles a time point before everything of it was delivered, its
//! timestamp included (the timestamp contract).
//!
//! Building one has four steps, each drawing from its own random stream so
//! one seed gives the same fact order in every placement and claim mode:
//!
//! 1. the fact order F (the cell's `order`, the stream verify always drew);
//! 2. the timestamps placed into F, giving D (stream `late` / `shuffled`);
//! 3. for `islands`, some points held back in D (stream `islands`);
//! 4. the claims placed into D (ELAPSED lags: stream `claim-lag`).

use std::fmt::Write as _;
use std::hash::Hasher;
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use rand::prelude::SliceRandom;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::cell::{Cell, ClaimMode, InputMode, TsPlacement};
use super::trace::{FactSpan, Trace};
use crate::tools::claims::ClaimLine;
use crate::tools::seed::GAMMA;
use crate::tools::stable_hash::Fnv1a;

/// How `delay` cells delay single facts.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum DelayModel {
    /// verify's historical model: arrival = tp + max(0, round(N(mean, std))),
    /// one draw per fact in file order, ties in file order.
    Normal { mean: f64, std: f64 },
    /// The Nokia disorder (disorder.py): with probability `fraction` a fact
    /// arrives `U{1..=bound}` after its timestamp (its tp without one), else
    /// at it; draws and ties in in-order (tp) order.
    Sparse { fraction: f64, bound: usize },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScheduleKnobs {
    pub delay: DelayModel,
    /// `late`: a timestamp follows its point's last fact by up to this many deliveries.
    pub ts_lag_max: usize,
    /// ELAPSED claims follow their point's completion by up to this many
    /// deliveries (0 = right after, disorder.py's rule).
    pub claim_lag_max: usize,
    /// `islands`: the probability with which a point is held back.
    pub hold_fraction: f64,
    /// `islands`: a held point completes after one up to this many points later.
    pub hold_span: usize,
}

impl Default for ScheduleKnobs {
    fn default() -> Self {
        ScheduleKnobs {
            delay: DelayModel::Normal { mean: 2.0, std: 5.0 },
            ts_lag_max: 8,
            claim_lag_max: 0,
            hold_fraction: 0.1,
            hold_span: 8,
        }
    }
}

/// Where the monitor takes a time point's timestamp from, which decides when
/// a claim may settle it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampSource {
    /// The trace's timestamps, from the deliveries that give them (a
    /// timestamp on its own, or facts that carry it). The trace runs from
    /// time point 0, and the timestamp contract gives each time point its
    /// timestamp before a claim or the end of the input settles it.
    Deliveries,
    /// `--tp-eq-ts`: a time point has its number as timestamp once the input
    /// names it, and a claim names the time points it settles. The trace runs
    /// from the lowest time point named, and a time point the trace gives no
    /// timestamp is complete once its facts are in. One the trace gives a
    /// timestamp still has it delivered before its claim.
    Identity,
}

/// One step of a schedule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// Facts of one point; `with_ts`: they carry the point's timestamp.
    Facts { span: FactSpan, with_ts: bool },
    /// A point's timestamp on its own.
    Timestamp { point: u32 },
    Claim(ClaimLine),
}

impl Delivery {
    /// The point a fact or timestamp delivery is about.
    fn point(&self) -> Option<u32> {
        match self {
            Delivery::Facts { span, .. } => Some(span.point),
            Delivery::Timestamp { point } => Some(*point),
            Delivery::Claim(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScheduleStats {
    pub facts: usize,
    pub timestamps: usize,
    pub watermarks: usize,
    pub elapsed: usize,
    /// ELAPSED claims made while a lower point is not settled yet: each leaves
    /// an island below itself in the monitor's input frontier.
    pub island_claims: usize,
}

#[derive(Clone, Debug)]
pub struct Schedule {
    items: Vec<Delivery>,
    cell: Cell,
    seed: u64,
    stats: ScheduleStats,
}

/// verify's per-run seed: the base seed, the run number and a label (the mode
/// name for the historical cells, so their old seeds reproduce).
pub fn derived_seed(base: u64, label: &str, run: usize) -> u64 {
    let mut h = Fnv1a::continuing(base ^ (run as u64).wrapping_mul(GAMMA));
    h.write(label.as_bytes());
    h.finish()
}

/// An independent random stream: FNV-1a over the seed and the stream's name
/// (a schedule's `late`, `shuffled`, `islands` and `claim-lag` streams, and
/// the plan's cell sample).
pub fn sub_stream(seed: u64, name: &str) -> StdRng {
    StdRng::seed_from_u64(Fnv1a::seed_for(seed, name))
}

/// When a delayed fact arrives; ties by `index` (file order for the normal
/// model, in-order position for the sparse one).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Arrival {
    at: usize,
    index: usize,
}

/// The fact deliveries of the units up to a tp: entry of a WATERMARK's
/// historical position under the shuffled orders.
#[derive(Clone, Copy, Debug)]
struct ReachAtTp {
    tp: usize,
    /// Fact units delivered up to and including the last unit with tp <= `tp`.
    fact_units: usize,
}

/// A timestamp delivery placed before F[pos].
#[derive(Clone, Copy, Debug)]
struct TimestampAt {
    pos: usize,
    point: u32,
}

/// Standard normal sample via Box-Muller (verify's, to keep its draws).
fn std_normal(rng: &mut StdRng) -> f64 {
    let u1: f64 = rng.random_range(1e-12..1.0f64);
    let u2: f64 = rng.random_range(0.0..1.0f64);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

/// A `.order` file (`[i, j, ...]`, written by a failing run; moved from
/// verify.rs).
pub fn read_order_file(path: &Path) -> Result<Vec<usize>, String> {
    let content = std::fs::read_to_string(path).map_err(|e| format!("cannot read order file {}: {e}", path.display()))?;
    content
        .trim()
        .trim_matches(&['[', ']'][..])
        .split(',')
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.trim().parse::<usize>().map_err(|e| format!("bad order file {}: {e}", path.display())))
        .collect()
}

/// The length a `.order` file must have for this order, if it has one.
pub fn replay_order_len(trace: &Trace, order: InputMode) -> Option<usize> {
    match order {
        InputMode::OooEpoch => Some(trace.units().len()),
        InputMode::OooTuple | InputMode::Delay => Some(trace.fact_count()),
        InputMode::InOrder | InputMode::Reverse | InputMode::AsIs => None,
    }
}

/// Where the file's claims go under an order (verify's historical positions).
enum LegacyRule {
    /// `as-is`, `in-order`: after the units the claim follows in the file.
    /// Entry k is the F position after the facts of `units[..k]`.
    AfterUnits(Vec<usize>),
    /// `ooo-*`, `delay`: a WATERMARK w after the last delivered unit with
    /// tp <= w (carriers included, as verify interleaved them). Sorted by tp,
    /// `fact_units` as a running maximum.
    Interleave(Vec<ReachAtTp>),
    /// `reverse`: WATERMARKs are dropped, as verify always did.
    DropWatermarks,
}

impl LegacyRule {
    /// The F position of a file claim, `None` = dropped. ELAPSED claims,
    /// which verify used to ignore, go to their earliest truthful position
    /// unless the order keeps file positions.
    fn position(&self, claim: &super::trace::FileClaim) -> Option<usize> {
        match (self, claim.claim) {
            (LegacyRule::AfterUnits(after), _) => Some(after[claim.units_before as usize]),
            (LegacyRule::Interleave(by_tp), ClaimLine::Watermark(w)) => {
                let w = w.max(0) as usize;
                let n = by_tp.partition_point(|r| r.tp <= w);
                Some(if n == 0 { 0 } else { by_tp[n - 1].fact_units })
            }
            (LegacyRule::DropWatermarks, ClaimLine::Watermark(_)) => None,
            (_, ClaimLine::Elapsed(_)) => Some(0),
        }
    }

    /// From a delivery sequence of (tp, delivers facts).
    fn interleave(seq: impl Iterator<Item = (usize, bool)>) -> LegacyRule {
        let mut count = 0usize;
        let mut by_tp: Vec<ReachAtTp> = seq
            .map(|(tp, facts)| {
                count += facts as usize;
                ReachAtTp { tp, fact_units: count }
            })
            .collect();
        by_tp.sort_by_key(|r| r.tp);
        let mut best = 0;
        for r in by_tp.iter_mut() {
            best = best.max(r.fact_units);
            r.fact_units = best;
        }
        LegacyRule::Interleave(by_tp)
    }
}

/// Step 1: the facts in delivery order.
struct FactOrder {
    spans: Vec<FactSpan>,
    legacy: LegacyRule,
    /// The drawn permutation (a `.order` file), for the randomized orders.
    drawn: Option<Vec<usize>>,
}

impl FactOrder {
    fn unit_tp(trace: &Trace, unit: usize) -> usize {
        trace.units()[unit].point.map_or(0, |p| trace.point(p).tp)
    }

    /// The fact units, stably sorted by tp.
    fn in_order_units(trace: &Trace) -> Vec<usize> {
        let mut units: Vec<usize> = (0..trace.units().len()).filter(|&u| !trace.units()[u].is_carrier()).collect();
        units.sort_by_key(|&u| Self::unit_tp(trace, u));
        units
    }

    /// Single facts in the order of these units.
    fn single_facts(trace: &Trace, units: impl Iterator<Item = usize>) -> Vec<FactSpan> {
        units
            .filter_map(|u| trace.units()[u].span())
            .flat_map(|s| s.facts.map(move |i| FactSpan { point: s.point, facts: i..i + 1 }))
            .collect()
    }

    fn draw(trace: &Trace, order: InputMode, delay: &DelayModel, seed: u64, replay: Option<&[usize]>) -> FactOrder {
        let units = trace.units();
        let mut rng = StdRng::seed_from_u64(seed);
        let replayed = |len: usize| -> Option<Vec<usize>> {
            replay.map(|r| {
                assert_eq!(r.len(), len, "replay order of length {} for {len} units", r.len());
                r.to_vec()
            })
        };
        let after_units = |positions: &[Option<usize>]| -> LegacyRule {
            let mut after = Vec::with_capacity(positions.len() + 1);
            let mut best = 0usize;
            after.push(0);
            for p in positions {
                if let Some(p) = p {
                    best = best.max(p + 1);
                }
                after.push(best);
            }
            LegacyRule::AfterUnits(after)
        };
        match order {
            InputMode::AsIs | InputMode::InOrder | InputMode::Reverse => {
                let mut seq: Vec<usize> = match order {
                    InputMode::AsIs => (0..units.len()).filter(|&u| !units[u].is_carrier()).collect(),
                    _ => Self::in_order_units(trace),
                };
                if order == InputMode::Reverse {
                    seq.reverse();
                }
                let spans: Vec<FactSpan> = seq.iter().map(|&u| units[u].span().unwrap()).collect();
                let legacy = if order == InputMode::Reverse {
                    LegacyRule::DropWatermarks
                } else {
                    let mut position = vec![None; units.len()];
                    for (k, &u) in seq.iter().enumerate() {
                        position[u] = Some(k);
                    }
                    after_units(&position)
                };
                FactOrder { spans, legacy, drawn: None }
            }
            InputMode::OooEpoch => {
                let idx = replayed(units.len()).unwrap_or_else(|| {
                    let mut idx: Vec<usize> = (0..units.len()).collect();
                    idx.shuffle(&mut rng);
                    idx
                });
                let spans = idx.iter().filter_map(|&u| units[u].span()).collect();
                let legacy =
                    LegacyRule::interleave(idx.iter().map(|&u| (Self::unit_tp(trace, u), !units[u].is_carrier())));
                FactOrder { spans, legacy, drawn: Some(idx) }
            }
            InputMode::OooTuple | InputMode::Delay => {
                let sparse = matches!(delay, DelayModel::Sparse { .. }) && order == InputMode::Delay;
                let flat = if sparse {
                    Self::single_facts(trace, Self::in_order_units(trace).into_iter())
                } else {
                    Self::single_facts(trace, 0..units.len())
                };
                let tp = |s: &FactSpan| trace.point(s.point).tp;
                let idx = replayed(flat.len()).unwrap_or_else(|| match (order, delay) {
                    (InputMode::Delay, DelayModel::Normal { mean, std }) => {
                        let mut arrivals: Vec<Arrival> = flat
                            .iter()
                            .enumerate()
                            .map(|(index, s)| {
                                let d = (mean + std * std_normal(&mut rng)).round().max(0.0) as usize;
                                Arrival { at: tp(s) + d, index }
                            })
                            .collect();
                        // stable: ties keep file order
                        arrivals.sort_by_key(|a| a.at);
                        arrivals.into_iter().map(|a| a.index).collect()
                    }
                    (InputMode::Delay, DelayModel::Sparse { fraction, bound }) => {
                        let mut arrivals: Vec<Arrival> = flat
                            .iter()
                            .enumerate()
                            .map(|(index, s)| {
                                let p = trace.point(s.point);
                                let d = if rng.random::<f64>() >= *fraction { 0 } else { rng.random_range(1..=*bound) };
                                Arrival { at: p.ts.unwrap_or(p.tp) + d, index }
                            })
                            .collect();
                        // ties by in-order position
                        arrivals.sort_unstable();
                        arrivals.into_iter().map(|a| a.index).collect()
                    }
                    _ => {
                        let mut idx: Vec<usize> = (0..flat.len()).collect();
                        idx.shuffle(&mut rng);
                        idx
                    }
                });
                let spans: Vec<FactSpan> = idx.iter().map(|&i| flat[i].clone()).collect();
                let legacy = LegacyRule::interleave(spans.iter().map(|s| (tp(s), true)));
                FactOrder { spans, legacy, drawn: Some(idx) }
            }
        }
    }
}

/// Step 2: the timestamps placed into F. `f_to_d[k]` is the position of F[k]
/// in D (`f_to_d[F.len()]` = D's length).
struct Placed {
    items: Vec<Delivery>,
    f_to_d: Vec<usize>,
}

impl Placed {
    fn place(trace: &Trace, spans: Vec<FactSpan>, placement: TsPlacement, knobs: &ScheduleKnobs, seed: u64) -> Placed {
        let points = trace.points();
        let n_f = spans.len();
        let mut first = vec![usize::MAX; points.len()];
        let mut last = vec![None; points.len()];
        for (k, s) in spans.iter().enumerate() {
            let p = s.point as usize;
            first[p] = first[p].min(k);
            last[p] = Some(k);
        }
        // A point's anchor: after its last fact; without facts, the anchor of
        // the nearest earlier point that has facts, or 0.
        let mut anchors = Vec::with_capacity(points.len());
        let mut previous = 0;
        for p in 0..points.len() {
            if let Some(k) = last[p] {
                previous = k + 1;
            }
            anchors.push(previous);
        }
        let with_ts = |p: usize| points[p].ts.is_some();
        // In the order they are given at one position.
        let mut inserts: Vec<TimestampAt> = Vec::new();
        match placement {
            TsPlacement::First => {
                let mut with_facts: Vec<usize> =
                    (0..points.len()).filter(|&p| with_ts(p) && last[p].is_some()).collect();
                with_facts.sort_by_key(|&p| first[p]);
                let without = (0..points.len()).filter(|&p| with_ts(p) && last[p].is_none());
                inserts.extend(with_facts.into_iter().chain(without).map(|p| TimestampAt { pos: 0, point: p as u32 }));
            }
            TsPlacement::WithFacts => {
                inserts.extend((0..points.len()).filter(|&p| with_ts(p) && last[p].is_none()).map(|p| TimestampAt { pos: anchors[p], point: p as u32 }));
            }
            TsPlacement::Late => {
                let mut rng = sub_stream(seed, "late");
                for p in (0..points.len()).filter(|&p| with_ts(p)) {
                    let lag = rng.random_range(0..=knobs.ts_lag_max);
                    inserts.push(TimestampAt { pos: (anchors[p] + lag).min(n_f), point: p as u32 });
                }
            }
            TsPlacement::Shuffled => {
                let mut rng = sub_stream(seed, "shuffled");
                for p in (0..points.len()).filter(|&p| with_ts(p)) {
                    inserts.push(TimestampAt { pos: rng.random_range(0..=n_f), point: p as u32 });
                }
            }
        }
        inserts.sort_by_key(|t| t.pos); // stable: the order made within a position
        let carry_ts = placement == TsPlacement::WithFacts;
        let mut items = Vec::with_capacity(n_f + inserts.len());
        let mut f_to_d = Vec::with_capacity(n_f + 1);
        let mut pending = inserts.into_iter().peekable();
        let mut spans = spans.into_iter();
        for k in 0..=n_f {
            while let Some(t) = pending.next_if(|t| t.pos == k) {
                items.push(Delivery::Timestamp { point: t.point });
            }
            f_to_d.push(items.len());
            if let Some(span) = spans.next() {
                let with_ts = carry_ts && with_ts(span.point as usize);
                items.push(Delivery::Facts { span, with_ts });
            }
        }
        Placed { items, f_to_d }
    }
}

/// Step 3 (`islands`): hold points back. Each held point except the highest
/// (each with probability `hold_fraction`; one uniform pick when none was
/// drawn and there are at least three points) has its deliveries moved, as one
/// block, right after the last delivery of the point one up to `hold_span`
/// points later (the next later point that has deliveries; the end if none).
/// Timestamps placed `first` stay in front: they are not part of the stream.
fn hold_back(items: &mut Vec<Delivery>, trace: &Trace, placement: TsPlacement, knobs: &ScheduleKnobs, seed: u64) {
    let n = trace.points().len();
    if n < 2 {
        return;
    }
    let mut rng = sub_stream(seed, "islands");
    let mut held: Vec<usize> = (0..n - 1).filter(|_| rng.random::<f64>() < knobs.hold_fraction).collect();
    if held.is_empty() && n >= 3 {
        held.push(rng.random_range(0..n - 1));
    }
    let movable = |d: &Delivery, h: usize| match d {
        Delivery::Facts { span, .. } => span.point as usize == h,
        Delivery::Timestamp { point } => *point as usize == h && placement != TsPlacement::First,
        Delivery::Claim(_) => false,
    };
    for h in held {
        let target = (h + rng.random_range(1..=knobs.hold_span.max(1))).min(n - 1);
        let (block, rest): (Vec<Delivery>, Vec<Delivery>) = std::mem::take(items).into_iter().partition(|d| movable(d, h));
        *items = rest;
        if block.is_empty() {
            continue;
        }
        let mut last = vec![None; n];
        for (i, d) in items.iter().enumerate() {
            if let Some(p) = d.point() {
                last[p as usize] = Some(i);
            }
        }
        let at = (target..n).filter(|&t| t != h).find_map(|t| last[t]).map_or(items.len(), |i| i + 1);
        items.splice(at..at, block);
    }
}

/// Position after each point's last delivery in `items` (0 without one).
fn delivery_ends(items: &[Delivery], points: usize) -> Vec<usize> {
    let mut ends = vec![0; points];
    for (i, d) in items.iter().enumerate() {
        if let Some(p) = d.point() {
            ends[p as usize] = i + 1;
        }
    }
    ends
}

/// A claim placed before D[pos]; at one position ELAPSED and file claims
/// (rank 0) come before WATERMARKs (rank 1), each in the order made.
struct PlacedClaim {
    pos: usize,
    rank: u8,
    claim: ClaimLine,
}

/// Step 4, `epoch`: the file's claims, each at its historical position or
/// later, at its earliest truthful position.
fn epoch_claims(trace: &Trace, order: &FactOrder, placed: &Placed, ends: &[usize]) -> Vec<PlacedClaim> {
    // reach[j]: the position after which points 0..j are all delivered.
    let mut reach = Vec::with_capacity(ends.len() + 1);
    reach.push(0);
    for e in ends {
        reach.push((*reach.last().unwrap()).max(*e));
    }
    trace
        .file_claims()
        .iter()
        .filter_map(|fc| {
            let legacy = placed.f_to_d[order.legacy.position(fc)?];
            let truthful = match fc.claim {
                ClaimLine::Watermark(w) => {
                    let w = w.max(0) as usize;
                    reach[trace.points().partition_point(|p| p.tp < w)]
                }
                ClaimLine::Elapsed(tp) => ends[trace.point_of_tp(tp).expect("claim of a known point")],
            };
            Some(PlacedClaim { pos: legacy.max(truthful), rank: 0, claim: fc.claim })
        })
        .collect()
}

/// Step 4, `elapsed`: `>ELAPSED tp<` for every point of the trace once it is
/// complete (after its last delivery, its timestamp included), plus
/// `U{0..=claim_lag_max}` deliveries. A claim gives no timestamp: under the
/// timestamp contract every point has one, delivered before its claim. Under
/// `--tp-eq-ts` a point the trace gives no timestamp is complete once its
/// facts are delivered, and from the start when it has none.
fn elapsed_claims(trace: &Trace, ends: &[usize], len: usize, knobs: &ScheduleKnobs, seed: u64) -> Vec<PlacedClaim> {
    let mut rng = sub_stream(seed, "claim-lag");
    trace
        .points()
        .iter()
        .enumerate()
        .map(|(p, point)| {
            let lag = rng.random_range(0..=knobs.claim_lag_max);
            PlacedClaim { pos: (ends[p] + lag).min(len), rank: 0, claim: ClaimLine::Elapsed(point.tp) }
        })
        .collect()
}

/// Step 4, `watermark`: whenever w, the smallest tp of a point not yet
/// settled (or max tp + 1), grows, `>WATERMARK w<`, which settles every
/// tp < w. `settled[p]` is the position after which point p is complete.
fn watermark_claims(trace: &Trace, settled: &[usize]) -> Vec<PlacedClaim> {
    let points = trace.points();
    let (Some(min_tp), Some(max_tp)) = (trace.min_tp(), trace.max_tp()) else {
        return Vec::new();
    };
    let mut out: Vec<PlacedClaim> = Vec::new();
    let mut reach = 0usize;
    for j in 0..=points.len() {
        if j > 0 {
            reach = reach.max(settled[j - 1]);
        }
        let w = if j < points.len() { points[j].tp } else { max_tp + 1 };
        if w <= min_tp {
            continue;
        }
        let w = i64::try_from(w).expect("watermark beyond i64");
        match out.last_mut() {
            Some(last) if last.pos == reach => last.claim = ClaimLine::Watermark(w),
            _ => out.push(PlacedClaim { pos: reach, rank: 1, claim: ClaimLine::Watermark(w) }),
        }
    }
    out
}

/// D with the claims merged in.
fn merge(items: Vec<Delivery>, mut claims: Vec<PlacedClaim>) -> Vec<Delivery> {
    claims.sort_by_key(|c| (c.pos, c.rank));
    let mut out = Vec::with_capacity(items.len() + claims.len());
    let mut claims = claims.into_iter().peekable();
    for (i, item) in items.into_iter().enumerate() {
        while let Some(c) = claims.next_if(|c| c.pos <= i) {
            out.push(Delivery::Claim(c.claim));
        }
        out.push(item);
    }
    out.extend(claims.map(|c| Delivery::Claim(c.claim)));
    out
}

/// The walk `check_truthful` and the statistics share: what each point has
/// received so far and which points the claims settled.
struct Audit<'a> {
    trace: &'a Trace,
    timestamps: TimestampSource,
    /// facts of each point not delivered yet
    left: Vec<u32>,
    /// first global fact index of each point
    offset: Vec<usize>,
    delivered: Vec<bool>,
    ts_given: Vec<bool>,
    elapsed: Vec<bool>,
    /// every tp < watermark is settled
    watermark: usize,
    /// points with tp < watermark
    below: usize,
    /// lowest point not settled by a claim
    lowest_open: usize,
    stats: ScheduleStats,
}

impl<'a> Audit<'a> {
    fn new(trace: &'a Trace, timestamps: TimestampSource) -> Audit<'a> {
        let points = trace.points();
        let mut offset = Vec::with_capacity(points.len());
        let mut total = 0;
        for p in points {
            offset.push(total);
            total += p.facts.len();
        }
        Audit {
            trace,
            timestamps,
            left: points.iter().map(|p| p.facts.len() as u32).collect(),
            offset,
            delivered: vec![false; total],
            ts_given: vec![false; points.len()],
            elapsed: vec![false; points.len()],
            watermark: 0,
            below: 0,
            lowest_open: 0,
            stats: ScheduleStats::default(),
        }
    }

    fn settled(&self, p: usize) -> bool {
        p < self.below || self.elapsed[p]
    }

    /// Point p has its timestamp: delivered, or under `--tp-eq-ts` its
    /// number when the trace gives it none.
    fn has_timestamp(&self, p: usize) -> bool {
        self.ts_given[p] || (self.timestamps == TimestampSource::Identity && self.trace.points()[p].ts.is_none())
    }

    fn complete(&self, p: usize) -> bool {
        self.left[p] == 0 && self.has_timestamp(p)
    }

    /// The first time point below `w` that the trace does not have, looking
    /// from point `from` on (the points below it are time points 0 to
    /// `from - 1`). The trace runs from time point 0, so point i must be
    /// time point i; a time point it does not have never gets a timestamp.
    /// Under `--tp-eq-ts` every time point of the trace has one, so none.
    fn first_missing(&self, from: usize, w: usize) -> Option<usize> {
        if self.timestamps == TimestampSource::Identity {
            return None;
        }
        let points = self.trace.points();
        let upto = points.partition_point(|p| p.tp < w);
        (from..upto).find(|&i| points[i].tp != i).or((upto < w).then_some(upto))
    }

    fn point(&self, p: u32) -> Result<usize, String> {
        let p = p as usize;
        if p < self.left.len() {
            Ok(p)
        } else {
            Err(format!("point index {p} beyond the trace's {} points", self.left.len()))
        }
    }

    fn open(&self, p: usize, what: &str) -> Result<(), String> {
        if self.settled(p) {
            Err(format!("{what} for tp {} after a claim settled it", self.trace.points()[p].tp))
        } else {
            Ok(())
        }
    }

    fn step(&mut self, item: &Delivery) -> Result<(), String> {
        let points = self.trace.points();
        match item {
            Delivery::Facts { span, with_ts } => {
                let p = self.point(span.point)?;
                if span.facts.is_empty() || span.facts.end as usize > points[p].facts.len() {
                    return Err(format!("facts {:?} of tp {} do not exist", span.facts, points[p].tp));
                }
                self.open(p, "facts")?;
                for f in span.facts.clone() {
                    let g = self.offset[p] + f as usize;
                    if std::mem::replace(&mut self.delivered[g], true) {
                        return Err(format!("fact {f} of tp {} delivered twice", points[p].tp));
                    }
                }
                self.left[p] -= span.facts.len() as u32;
                self.stats.facts += span.facts.len();
                if *with_ts {
                    if points[p].ts.is_none() {
                        return Err(format!("facts of tp {} carry a timestamp it does not have", points[p].tp));
                    }
                    self.ts_given[p] = true;
                }
            }
            Delivery::Timestamp { point } => {
                let p = self.point(*point)?;
                if points[p].ts.is_none() {
                    return Err(format!("timestamp for tp {}, which has none", points[p].tp));
                }
                self.open(p, "timestamp")?;
                self.ts_given[p] = true;
                self.stats.timestamps += 1;
            }
            Delivery::Claim(ClaimLine::Watermark(w)) => {
                let w = (*w).max(0) as usize;
                if w < self.watermark {
                    return Err(format!("watermark {w} regresses from {}", self.watermark));
                }
                if let Some(tp) = self.first_missing(self.below, w) {
                    return Err(format!("watermark {w} settles tp {tp}, which the trace skips"));
                }
                let upto = points.partition_point(|p| p.tp < w);
                for p in self.below..upto {
                    if !self.complete(p) {
                        return Err(format!("watermark {w} settles tp {}, which is not complete", points[p].tp));
                    }
                }
                self.watermark = w;
                self.below = self.below.max(upto);
                self.stats.watermarks += 1;
            }
            Delivery::Claim(ClaimLine::Elapsed(tp)) => {
                let p = self
                    .trace
                    .point_of_tp(*tp)
                    .ok_or_else(|| format!("ELAPSED for tp {tp}, which the trace does not have"))?;
                if !self.complete(p) {
                    return Err(format!("ELAPSED settles tp {tp}, which is not complete"));
                }
                while self.lowest_open < self.left.len() && self.settled(self.lowest_open) {
                    self.lowest_open += 1;
                }
                if self.lowest_open < p {
                    self.stats.island_claims += 1;
                }
                self.elapsed[p] = true;
                self.stats.elapsed += 1;
            }
        }
        Ok(())
    }

    /// The end of the input settles every time point of the trace.
    fn end(&self) -> Result<(), String> {
        for (p, point) in self.trace.points().iter().enumerate() {
            if self.left[p] > 0 {
                return Err(format!("{} fact(s) of tp {} never delivered", self.left[p], point.tp));
            }
            if !self.has_timestamp(p) {
                return Err(match point.ts {
                    Some(_) => format!("the timestamp of tp {} never delivered", point.tp),
                    None => format!("tp {} never gets a timestamp: the trace gives it none", point.tp),
                });
            }
        }
        match self.first_missing(0, self.trace.max_tp().map_or(0, |tp| tp + 1)) {
            Some(tp) => Err(format!("tp {tp} never gets a timestamp: the trace skips it")),
            None => Ok(()),
        }
    }

    /// The statistics of `items`, or the first untruthful position.
    fn run(trace: &Trace, timestamps: TimestampSource, items: &[Delivery]) -> Result<ScheduleStats, String> {
        let mut audit = Audit::new(trace, timestamps);
        for (pos, item) in items.iter().enumerate() {
            audit.step(item).map_err(|e| format!("position {pos}: {e}"))?;
        }
        audit.end().map_err(|e| format!("at the end: {e}"))?;
        Ok(audit.stats)
    }
}

impl Schedule {
    /// The schedule of `cell` under `seed`, and the drawn fact permutation
    /// (a `.order` file) for `ooo-epoch`, `ooo-tuple` and `delay`.
    /// `replay_order` replaces that draw; its length must be
    /// [`replay_order_len`]. `timestamps` says where the run takes its
    /// timestamps from, which the truthfulness check needs.
    pub fn build(
        trace: &Trace,
        cell: &Cell,
        knobs: &ScheduleKnobs,
        seed: u64,
        replay_order: Option<&[usize]>,
        timestamps: TimestampSource,
    ) -> (Schedule, Option<Vec<usize>>) {
        let order = FactOrder::draw(trace, cell.order, &knobs.delay, seed, replay_order);
        let placed = Placed::place(trace, order.spans.clone(), cell.placement, knobs, seed);
        let n = trace.points().len();
        let claims = match cell.claims {
            ClaimMode::None => (placed.items, Vec::new()),
            ClaimMode::Epoch => {
                let ends = delivery_ends(&placed.items, n);
                let claims = epoch_claims(trace, &order, &placed, &ends);
                (placed.items, claims)
            }
            ClaimMode::Watermark => {
                let ends = delivery_ends(&placed.items, n);
                let claims = watermark_claims(trace, &ends);
                (placed.items, claims)
            }
            ClaimMode::Elapsed | ClaimMode::Both | ClaimMode::Islands => {
                let mut items = placed.items;
                if cell.claims == ClaimMode::Islands {
                    hold_back(&mut items, trace, cell.placement, knobs, seed);
                }
                let ends = delivery_ends(&items, n);
                let mut claims = elapsed_claims(trace, &ends, items.len(), knobs, seed);
                if cell.claims == ClaimMode::Both {
                    claims.extend(watermark_claims(trace, &ends));
                }
                (items, claims)
            }
        };
        let items = merge(claims.0, claims.1);
        let mut schedule = Schedule { items, cell: *cell, seed, stats: ScheduleStats::default() };
        schedule.stats = schedule.assert_truthful(trace, timestamps);
        (schedule, order.drawn)
    }

    pub fn items(&self) -> &[Delivery] {
        &self.items
    }

    pub fn stats(&self) -> &ScheduleStats {
        &self.stats
    }

    pub fn cell(&self) -> &Cell {
        &self.cell
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Panics, naming the cell, the seed and the position, unless the schedule
    /// is truthful; returns its statistics.
    fn assert_truthful(&self, trace: &Trace, timestamps: TimestampSource) -> ScheduleStats {
        Audit::run(trace, timestamps, &self.items).unwrap_or_else(|e| {
            panic!("untruthful schedule for cell {} seed {} on {}: {e}", self.cell.key(), self.seed, trace.source().describe())
        })
    }

    /// The `.schedule` file (v2): three header lines, then one line per
    /// delivery: `F\t<tp>\t<lo>\t<hi>\t<0|1>` (facts lo..hi of the time
    /// point in file order, with the timestamp or not), `T\t<tp>`, `W\t<w>`,
    /// `E\t<tp>`.
    pub fn write(&self, trace: &Trace, path: &Path) -> io::Result<()> {
        let mut out = String::new();
        let _ = writeln!(out, "# verify schedule v2");
        let _ = writeln!(out, "# trace {}", trace.source().describe());
        let _ = writeln!(out, "# cell {} seed {}", self.cell.key(), self.seed);
        for item in &self.items {
            let _ = match item {
                Delivery::Facts { span, with_ts } => writeln!(
                    out,
                    "F\t{}\t{}\t{}\t{}",
                    trace.point(span.point).tp,
                    span.facts.start,
                    span.facts.end,
                    *with_ts as u8
                ),
                Delivery::Timestamp { point } => writeln!(out, "T\t{}", trace.point(*point).tp),
                Delivery::Claim(ClaimLine::Watermark(w)) => writeln!(out, "W\t{w}"),
                Delivery::Claim(ClaimLine::Elapsed(tp)) => writeln!(out, "E\t{tp}"),
            };
        }
        let mut f = std::fs::File::create(path)?;
        f.write_all(out.as_bytes())
    }

    /// Reads a `.schedule` file recorded on this trace and checks that it is
    /// truthful for a run that takes its timestamps from `timestamps`.
    pub fn read(trace: &Trace, path: &Path, timestamps: TimestampSource) -> Result<Schedule, String> {
        let file = std::fs::File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
        let at = |no: usize| format!("{}:{}", path.display(), no + 1);
        let mut lines = BufReader::new(file).lines().enumerate();
        let mut header = |want: &str| -> Result<String, String> {
            let (no, line) = lines.next().ok_or_else(|| format!("{}: truncated header", path.display()))?;
            let line = line.map_err(|e| format!("{}: {e}", at(no)))?;
            line.strip_prefix(want)
                .map(str::to_string)
                .ok_or_else(|| format!("{}: expected `{want}...`, found `{line}`", at(no)))
        };
        header("# verify schedule v2")?;
        let recorded = header("# trace ")?;
        if recorded != trace.source().describe() {
            return Err(format!(
                "{} was recorded on trace `{recorded}`, not `{}`",
                path.display(),
                trace.source().describe()
            ));
        }
        let cell_line = header("# cell ")?;
        let (key, seed) = cell_line
            .split_once(" seed ")
            .ok_or_else(|| format!("{}: bad cell line `{cell_line}`", path.display()))?;
        let cell = Cell::parse(key)?;
        let seed: u64 = seed.trim().parse().map_err(|e| format!("{}: bad seed: {e}", path.display()))?;
        let point_of = |tp: &str, no: usize| -> Result<u32, String> {
            let tp: usize = tp.parse().map_err(|e| format!("{}: bad tp `{tp}`: {e}", at(no)))?;
            trace.point_of_tp(tp).map(|p| p as u32).ok_or_else(|| format!("{}: tp {tp} is not in the trace", at(no)))
        };
        let num = |s: &str, no: usize| -> Result<u64, String> {
            s.parse().map_err(|e| format!("{}: bad number `{s}`: {e}", at(no)))
        };
        let mut items = Vec::new();
        for (no, line) in lines {
            let line = line.map_err(|e| format!("{}: {e}", at(no)))?;
            let f: Vec<&str> = line.split('\t').collect();
            let item = match f[..] {
                ["F", tp, lo, hi, ts] => Delivery::Facts {
                    span: FactSpan { point: point_of(tp, no)?, facts: num(lo, no)? as u32..num(hi, no)? as u32 },
                    with_ts: num(ts, no)? == 1,
                },
                ["T", tp] => Delivery::Timestamp { point: point_of(tp, no)? },
                ["W", w] => Delivery::Claim(ClaimLine::Watermark(
                    w.parse().map_err(|e| format!("{}: bad watermark `{w}`: {e}", at(no)))?,
                )),
                ["E", tp] => Delivery::Claim(ClaimLine::Elapsed(num(tp, no)? as usize)),
                [""] => continue,
                _ => return Err(format!("{}: bad line `{line}`", at(no))),
            };
            items.push(item);
        }
        let stats = Audit::run(trace, timestamps, &items).map_err(|e| format!("{} is not truthful: {e}", path.display()))?;
        Ok(Schedule { items, cell, seed, stats })
    }
}

#[cfg(test)]
mod legacy;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::trace::TraceSource;

    fn fixtures() -> Vec<Trace> {
        crate::tools::verify::trace::tracked_fixtures()
            .into_iter()
            .map(|p| Trace::read(&TraceSource::new(p), &[]).unwrap())
            .collect()
    }

    /// Every cell builds a truthful schedule on every tracked fixture
    /// (seeds 0..10 for the randomized cells); `islands` leaves islands when
    /// the trace has three points with timestamps.
    #[test]
    fn every_cell_is_truthful_on_every_fixture() {
        let knobs = ScheduleKnobs::default();
        for trace in fixtures() {
            let with_ts = trace.points().iter().filter(|p| p.ts.is_some()).count();
            for cell in Cell::all() {
                let seeds = if cell.is_randomized() { 0..10 } else { 0..1 };
                for seed in seeds {
                    let (s, _) = Schedule::build(&trace, &cell, &knobs, seed, None, TimestampSource::Deliveries);
                    if cell.claims == ClaimMode::Islands && with_ts >= 3 {
                        assert!(
                            s.stats().island_claims > 0,
                            "{} seed {seed} on {}: no island claim",
                            cell.key(),
                            trace.source().describe()
                        );
                    }
                }
            }
        }
    }

    /// `elapsed` on `as-is` with no lag claims each point right after its
    /// last delivery (disorder.py's rule): reproduces a stream whose claims
    /// already follow it.
    #[test]
    fn elapsed_as_is_claims_right_after_the_last_fact() {
        let path = std::env::temp_dir().join(format!("verify_sched_{}_disorder.csv", std::process::id()));
        std::fs::write(
            &path,
            "A, tp=1, ts=10, x0=1\nA, tp=0, ts=5, x0=1\nB, tp=1, ts=10, x0=2\nA, tp=2, ts=12, x0=3\nB, tp=0, ts=5, x0=4\n",
        )
        .unwrap();
        let trace = Trace::read(&TraceSource::new(path), &[]).unwrap();
        let cell = Cell::parse("as-is/with-facts/elapsed").unwrap();
        let (s, _) = Schedule::build(&trace, &cell, &ScheduleKnobs::default(), 0, None, TimestampSource::Deliveries);
        let shape: Vec<String> = s
            .items()
            .iter()
            .map(|d| match d {
                Delivery::Facts { span, .. } => format!("F{}", trace.point(span.point).tp),
                Delivery::Timestamp { point } => format!("T{}", trace.point(*point).tp),
                Delivery::Claim(c) => c.to_string(),
            })
            .collect();
        assert_eq!(
            shape,
            ["F1", "F0", "F1", ">ELAPSED 1<", "F2", ">ELAPSED 2<", "F0", ">ELAPSED 0<"]
        );
        assert_eq!(s.stats().island_claims, 2);
    }

    /// The audit requires a timestamp for every time point before anything
    /// settles it. Without `--tp-eq-ts` the trace runs from time point 0: a
    /// claim on a point the trace gives no timestamp, a WATERMARK over a time
    /// point it skips and an end that leaves either are untruthful, and such
    /// a schedule is not built. Under the flag those time points have their
    /// numbers, so `elapsed` claims every point once its facts are in.
    #[test]
    fn every_time_point_has_its_timestamp_before_it_is_settled() {
        let read = |name: &str, text: &str| {
            let path = std::env::temp_dir().join(format!("verify_sched_{}_{name}.csv", std::process::id()));
            std::fs::write(&path, text).unwrap();
            Trace::read(&TraceSource::new(path), &[]).unwrap()
        };
        let no_ts = read("no_ts", "A, tp=0, ts=0, x0=1\nA, tp=1, x0=2\nA, tp=2, ts=5, x0=3\n");
        let skipped = read("skipped", "A, tp=0, ts=0, x0=1\nA, tp=2, ts=5, x0=3\n");
        let build = |trace: &Trace, key: &str, timestamps: TimestampSource| {
            Schedule::build(trace, &Cell::parse(key).unwrap(), &ScheduleKnobs::default(), 0, None, timestamps).0
        };
        let shape = |trace: &Trace, s: &Schedule| -> Vec<String> {
            s.items()
                .iter()
                .map(|d| match d {
                    Delivery::Facts { span, .. } => format!("F{}", trace.point(span.point).tp),
                    Delivery::Timestamp { point } => format!("T{}", trace.point(*point).tp),
                    Delivery::Claim(c) => c.to_string(),
                })
                .collect()
        };
        let plain = |trace: &Trace, s: &Schedule| Audit::run(trace, TimestampSource::Deliveries, s.items()).unwrap_err();
        let claimed = build(&no_ts, "as-is/with-facts/elapsed", TimestampSource::Identity);
        assert_eq!(shape(&no_ts, &claimed), ["F0", ">ELAPSED 0<", "F1", ">ELAPSED 1<", "F2", ">ELAPSED 2<"]);
        assert_eq!(plain(&no_ts, &claimed), "position 3: ELAPSED settles tp 1, which is not complete");
        let ended = build(&no_ts, "as-is/with-facts/none", TimestampSource::Identity);
        assert_eq!(plain(&no_ts, &ended), "at the end: tp 1 never gets a timestamp: the trace gives it none");
        let watermarked = build(&skipped, "as-is/with-facts/watermark", TimestampSource::Identity);
        assert_eq!(shape(&skipped, &watermarked), ["F0", ">WATERMARK 2<", "F2", ">WATERMARK 3<"]);
        assert_eq!(plain(&skipped, &watermarked), "position 1: watermark 2 settles tp 1, which the trace skips");
        let ended = build(&skipped, "as-is/with-facts/none", TimestampSource::Identity);
        assert_eq!(plain(&skipped, &ended), "at the end: tp 1 never gets a timestamp: the trace skips it");
        let refused = std::panic::catch_unwind(|| build(&no_ts, "as-is/with-facts/elapsed", TimestampSource::Deliveries));
        assert!(refused.is_err(), "an untruthful schedule is not built");
    }

    /// On the Nokia stream, whose ELAPSED claims disorder.py placed right
    /// after each time point's last event, `elapsed` claims reproduce the
    /// file's own claims delivery for delivery. Skipped when absent.
    #[test]
    fn elapsed_claims_reproduce_the_nokia_stream() {
        let path = crate::tools::external_inputs::agreed::NOKIA_STREAM_ELAPSED_NO_TS.path();
        if !path.exists() {
            eprintln!("skipped: {} not present", path.display());
            return;
        }
        let trace = Trace::read(&TraceSource::new(path), &[]).unwrap();
        let knobs = ScheduleKnobs::default();
        let file = Schedule::build(&trace, &Cell::parse("as-is/with-facts/epoch").unwrap(), &knobs, 0, None, TimestampSource::Deliveries).0;
        let generated = Schedule::build(&trace, &Cell::parse("as-is/with-facts/elapsed").unwrap(), &knobs, 0, None, TimestampSource::Deliveries).0;
        assert_eq!(file.stats().elapsed, 997);
        assert_eq!(generated.items(), file.items());
    }

    #[test]
    fn watermarks_name_the_first_open_point_and_settle_below_it() {
        let path = std::env::temp_dir().join(format!("verify_sched_{}_wm.csv", std::process::id()));
        std::fs::write(&path, "A, tp=0, ts=0, x0=1\nA, tp=2, ts=2, x0=1\nA, tp=1, ts=1, x0=1\nA, tp=3, ts=3, x0=1\n").unwrap();
        let trace = Trace::read(&TraceSource::new(path), &[]).unwrap();
        let (s, _) = Schedule::build(&trace, &Cell::parse("as-is/with-facts/watermark").unwrap(), &ScheduleKnobs::default(), 0, None, TimestampSource::Deliveries);
        let claims: Vec<String> = s.items().iter().map(|d| match d {
            Delivery::Claim(c) => c.to_string(),
            Delivery::Facts { span, .. } => format!("F{}", trace.point(span.point).tp),
            Delivery::Timestamp { .. } => "T".into(),
        }).collect();
        assert_eq!(claims, ["F0", ">WATERMARK 1<", "F2", "F1", ">WATERMARK 3<", "F3", ">WATERMARK 4<"]);
    }

    #[test]
    fn schedules_round_trip_through_files() {
        let knobs = ScheduleKnobs::default();
        let trace = fixtures().into_iter().find(|t| t.source().path.ends_with("soak_flake_168.csv")).unwrap();
        for key in ["ooo-tuple/late/both", "reverse/shuffled/islands", "as-is/first/epoch", "delay/with-facts/elapsed"] {
            let cell = Cell::parse(key).unwrap();
            let (s, _) = Schedule::build(&trace, &cell, &knobs, 7, None, TimestampSource::Deliveries);
            let path = std::env::temp_dir().join(format!("verify_sched_{}_{}.schedule", std::process::id(), key.replace('/', "_")));
            s.write(&trace, &path).unwrap();
            let back = Schedule::read(&trace, &path, TimestampSource::Deliveries).unwrap();
            assert_eq!(back.items(), s.items(), "{key}");
            assert_eq!((back.cell(), back.seed(), back.stats()), (s.cell(), s.seed(), s.stats()), "{key}");
        }
    }

    #[test]
    fn an_untruthful_schedule_file_is_rejected() {
        let trace = fixtures().into_iter().find(|t| t.source().path.ends_with("t3_ties.csv")).unwrap();
        let (s, _) = Schedule::build(&trace, &Cell::parse("in-order/with-facts/watermark").unwrap(), &ScheduleKnobs::default(), 0, None, TimestampSource::Deliveries);
        let path = std::env::temp_dir().join(format!("verify_sched_{}_bad.schedule", std::process::id()));
        s.write(&trace, &path).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        // move the first watermark to the front
        let mut lines: Vec<&str> = text.lines().collect();
        let w = lines.iter().position(|l| l.starts_with("W\t")).unwrap();
        let wl = lines.remove(w);
        lines.insert(3, wl);
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        let err = Schedule::read(&trace, &path, TimestampSource::Deliveries).unwrap_err();
        assert!(err.contains("not complete"), "{err}");
    }

    /// One seed gives the same fact order in every placement and claim mode.
    #[test]
    fn the_fact_order_does_not_depend_on_placement_or_claims() {
        let trace = fixtures().into_iter().find(|t| t.source().path.ends_with("t11_rand.csv")).unwrap();
        let facts = |s: &Schedule| -> Vec<FactSpan> {
            s.items().iter().filter_map(|d| match d {
                Delivery::Facts { span, .. } => Some(span.clone()),
                _ => None,
            }).collect()
        };
        let knobs = ScheduleKnobs::default();
        let base = facts(&Schedule::build(&trace, &Cell::parse("ooo-tuple/first/none").unwrap(), &knobs, 11, None, TimestampSource::Deliveries).0);
        for key in ["ooo-tuple/late/watermark", "ooo-tuple/shuffled/both", "ooo-tuple/with-facts/elapsed"] {
            assert_eq!(facts(&Schedule::build(&trace, &Cell::parse(key).unwrap(), &knobs, 11, None, TimestampSource::Deliveries).0), base, "{key}");
        }
    }
}

#[cfg(test)]
mod seed_pins {
    use super::*;

    /// Pins verify's seed derivations: these values are what recorded seeds,
    /// `.schedule` files and the ledger's cells mean (`derived_seed` also
    /// reproduces 292eba6d's per-run seeds). A change here must be deliberate.
    #[test]
    fn derivations_are_pinned() {
        let derived = [derived_seed(1, "ooo-tuple", 0), derived_seed(42, "ooo-epoch", 3), derived_seed(1, "", 7)];
        assert_eq!(derived, [8256921355780189279, 12636959837867454648, 6018027440424182930]);
        let streams = [sub_stream(1, "late").random::<u64>(), sub_stream(0x7E57, "claim-lag").random::<u64>()];
        assert_eq!(streams, [10037867061456630391, 9945073002671213518]);
    }
}
