use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimestampLookup};
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::cycle::CyclePorts;
use crate::types::Intervals::{Interval, Literal};
use crate::types::TDataTime::TimePoint;
use crate::types::TransmissionRange::{Multiple, Single};
use crate::Expr;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt::{self, Display, Formatter};
use std::ops::{Range, RangeInclusive};
use timely::progress::timestamp::Refines;
use timely::progress::{PathSummary, Timestamp};
use timely::PartialOrder;

#[derive(Clone, Debug, Hash, PartialOrd, Serialize, Deserialize)]
pub enum TransmissionRange {
    Single(usize),
    Multiple(usize, usize),
}

impl TransmissionRange {
    pub fn stringify(self) -> String {
        match self {
            Single(x) => x.to_string(),
            Multiple(x, y) => {
                format!("{}-{}", x.to_string(), y.to_string())
            }
        }
    }
}

/// The inverse of `stringify`: `a` or `a-b`, ASCII digits only (the time
/// points of a `-m 1` verdict line).
impl std::str::FromStr for TransmissionRange {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let number = |part: &str| -> Result<usize, String> {
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("not a time point range: `{s}`"));
            }
            part.parse().map_err(|e| format!("`{s}`: {e}"))
        };
        match s.split_once('-') {
            None => Ok(Single(number(s)?)),
            Some((lo, hi)) => Ok(Multiple(number(lo)?, number(hi)?)),
        }
    }
}

pub fn merge_and_sort_ranges(ranges: &mut Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    // Step 1: Sort the ranges by their start value
    ranges.sort_unstable_by(|a, b| a.start().cmp(&b.start()));

    // Step 2: Merge overlapping or bordering ranges
    let initial_capacity = (ranges.len() / 2).max(1);
    let mut merged_ranges: Vec<TransmissionRange> = Vec::with_capacity(initial_capacity);
    for range in ranges {
        if let Some(last) = merged_ranges.last_mut() {
            if range.start() <= last.end() + 1 {
                // Merge the ranges by updating the end value
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
            } else {
                // No overlap or adjacency, add the current range as a new entry
                merged_ranges.push(range.clone());
            }
        } else {
            // First range, just add it
            merged_ranges.push(range.clone());
        }
    }

    merged_ranges
}

impl TransmissionRange {
    // Getter for the start value
    pub fn start(&self) -> usize {
        match self {
            Single(start) | Multiple(start, _) => *start,
        }
    }

    // Getter for the end value
    pub fn end(&self) -> usize {
        match self {
            Single(end) | Multiple(_, end) => *end,
        }
    }

    // Setter to update the range
    pub fn set_range(&mut self, new_start: usize, new_end: usize) {
        *self = if new_start == new_end {
            Single(new_start)
        } else {
            Multiple(new_start, new_end)
        };
    }

    pub fn is_single(&self) -> bool {
        if let Single(_) = self {
            true
        } else {
            false
        }
    }

    pub fn length(self) -> usize {
        (self.end() - self.start()) + 1
    }
}

pub fn range_to_transmission_range(input: Range<usize>) -> Option<TransmissionRange> {
    if input.start >= input.end {
        None
    } else if input.start + 1 == input.end {
        Some(Single(input.start))
    } else {
        Some(Multiple(input.start, input.end - 1))
    }
}

pub fn transmission_range_to_interval(v: &TransmissionRange) -> Intervals {
    match v {
        Single(a) => Literal(*a),
        Multiple(a, b) => Interval(*a, *b),
    }
}

impl TransmissionRange {
    /// The time points the range holds, as a run, or `None` when it holds
    /// none. A `Multiple(lo, hi)` holds `lo..hi + 1`: a reversed range holds
    /// none, and so does a range ending at `usize::MAX` in a build without
    /// overflow checks, where `hi + 1` wraps (a build with overflow checks
    /// panics there). `flatten_transmission_ranges`, the range's iterator and
    /// the range-insert driver walk these time points.
    pub fn time_points(&self) -> Option<Run> {
        match *self {
            Single(tp) => Some(Run::point(tp)),
            Multiple(lo, hi) => {
                let end = hi + 1;
                (lo < end).then(|| Run::new(lo, end - 1))
            }
        }
    }

    /// The time points the range holds (`time_points`) as a range to walk,
    /// empty (`1..=0`) when it holds none.
    pub fn points(&self) -> RangeInclusive<usize> {
        self.time_points().map_or(1..=0, |r| r.lo..=r.hi)
    }

    fn to_vec(self: Self) -> Vec<usize> {
        self.time_points().map_or_else(Vec::new, |r| (r.lo..=r.hi).collect())
    }
}

pub fn flatten_transmission_ranges(vec: Vec<TransmissionRange>) -> Vec<usize> {
    vec.into_iter().flat_map(|t| t.to_vec()).collect()
}

pub fn flatten_ranges(vec: Vec<Range<usize>>) -> Vec<usize> {
    vec.into_iter()
        .flat_map(|t| t.collect::<Vec<usize>>())
        .collect()
}

pub fn get_first_and_last(vec: &Vec<TransmissionRange>) -> (usize, usize) {
    if vec.len() == 1 {
        match vec.first().unwrap() {
            Single(a) => (*a, *a),
            Multiple(a, b) => (*a, *b),
        }
    } else {
        let first = match vec.first().unwrap() {
            Single(a) | Multiple(a, _) => *a,
        };
        let last = match vec.last().unwrap() {
            Single(b) | Multiple(_, b) => *b,
        };
        (first, last)
    }
}

pub fn get_last_elem(vec: &Vec<TransmissionRange>) -> usize {
    match vec.last().unwrap() {
        Single(b) | Multiple(_, b) => *b,
    }
}

impl PartialEq for TransmissionRange {
    fn eq(&self, other: &Self) -> bool {
        match self {
            Single(a) => match other {
                Single(x) => a == x,
                Multiple(_, _) => false,
            },
            Multiple(a, b) => match other {
                Single(_) => false,
                Multiple(x, y) => x == a && y == b,
            },
        }
    }
}

impl IntoIterator for TransmissionRange {
    type Item = usize;
    type IntoIter = Box<dyn Iterator<Item = usize>>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.time_points().into_iter().flat_map(|r| r.lo..=r.hi))
    }
}

#[cfg(test)]
mod range_points {
    use super::flatten_transmission_ranges;
    use super::TransmissionRange::{self, Multiple, Single};
    use std::panic::{catch_unwind, AssertUnwindSafe};

    const MAX: usize = usize::MAX;

    /// `points` walks the time points `flatten_transmission_ranges` lists,
    /// for every `Single(t)` and `Multiple(lo, hi)` on 0..=6, reversed ones
    /// included, and next to `usize::MAX`: `Single(usize::MAX)` holds it,
    /// and a `Multiple` that ends there holds none in a build without
    /// overflow checks, while both sides panic in a build with them.
    #[test]
    fn points_walk_the_time_points_the_flattening_lists() {
        let mut ranges: Vec<TransmissionRange> = (0..=6).map(Single).collect();
        ranges.extend((0..=6).flat_map(|lo| (0..=6).map(move |hi| Multiple(lo, hi))));
        ranges.extend([Single(MAX), Single(MAX - 1), Multiple(MAX - 2, MAX - 1), Multiple(MAX, 0)]);
        ranges.extend([Multiple(MAX - 1, MAX), Multiple(MAX, MAX), Multiple(0, MAX)]);
        for range in ranges {
            let points = catch_unwind(AssertUnwindSafe(|| range.points().collect::<Vec<usize>>())).ok();
            let flat = catch_unwind(AssertUnwindSafe(|| flatten_transmission_ranges(vec![range.clone()]))).ok();
            assert_eq!(points, flat, "{range:?}");
        }
        assert_eq!(Single(MAX).points().collect::<Vec<usize>>(), [MAX]);
    }
}

pub type TransmissionType = (Valuation, Vec<TransmissionRange>);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum TDataTime {
    /// An exact time-point, i.e. the closed interval `[t, t]`.
    TimePoint(usize),
    /// A closed time-point interval `[lo, hi]`, `lo <= hi`.
    ///
    /// A capability at `Interval(a, b)` permits emitting anywhere inside it, so a
    /// frontier of pairwise non-nested intervals describes a LIVE set with GAPS,
    /// and the settled set is its complement. `Interval(0, usize::MAX)` is the
    /// minimum; `TimePoint(t)` is `Interval(t, t)`.
    Interval(usize, usize),
    Top,
}

impl TDataTime {
    pub fn unwrap(&self) -> usize {
        self.bounds().map(|(lo, _)| lo).unwrap_or(0)
    }
}

#[derive(PartialEq, Clone)]
pub enum OutputMode {
    PushToReceiver,
    PrintToStdOut,
    Supress,
    FileWrite,
}

impl Display for TDataTime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TimePoint(x) => write!(f, "{}", format!("{:?}", x)),
            TDataTime::Interval(a, b) => write!(f, "[{a},{b}]"),
            TDataTime::Top => write!(f, "{}", format!("TDataTime Top")),
        }
    }
}

impl Ord for TDataTime {
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cmp(other).unwrap()
    }
}

impl std::hash::Hash for TDataTime {
    /// Over `bounds()`, to agree with the `bounds()`-based `PartialEq`.
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.bounds().hash(state)
    }
}

impl PartialOrd<TDataTime> for TDataTime {
    /// A linear EXTENSION of the partial order (lo ascending, hi descending),
    /// which is all `Timestamp` requires: `less_equal` implies `<=`, never the
    /// converse. Used only to organise antichain updates, never as semantics.
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(match (self.bounds(), other.bounds()) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater, // Top sorts last
            (Some(_), None) => Ordering::Less,
            (Some((a, b)), Some((c, d))) => a.cmp(&c).then(d.cmp(&b)),
        })
    }
}

impl PartialEq<TDataTime> for TDataTime {
    fn eq(&self, other: &Self) -> bool {
        self.bounds() == other.bounds()
    }
}


/// Reading a frontier as a conservative SCALAR, for sites that are not yet
/// set-aware.
///
/// Dropping `TotalOrder` turns every `as_option()` into a compile error, which is
/// the point: each one is a scalar read of something that can now have gaps. Most
/// want a GC horizon or a capability target, and for those the FLOOR -- the
/// smallest low end in the antichain -- is exactly today's value and stays
/// correct, just conservative. Only the release GATES need the whole set, and
/// they are upgraded individually to a set-shaped read.
pub trait FrontierScalar {
    /// The floor as a `TimePoint`, or `Top`/`None` as before. Never an interval:
    /// a caller of this is by definition not handling gaps yet.
    fn scalar(&self) -> Option<TDataTime>;
    /// The smallest time-point still live: the settled prefix's end + 1.
    fn floor_tp(&self) -> Option<usize>;
}

impl FrontierScalar for timely::progress::frontier::AntichainRef<'_, TDataTime> {
    fn scalar(&self) -> Option<TDataTime> {
        match self.floor_tp() {
            Some(f) => Some(TimePoint(f)),
            None => {
                if self.iter().next().is_some() {
                    Some(TDataTime::Top)
                } else {
                    None
                }
            }
        }
    }
    fn floor_tp(&self) -> Option<usize> {
        self.iter().filter_map(|t| t.bounds().map(|(a, _)| a)).min()
    }
}

impl FrontierScalar for timely::progress::Antichain<TDataTime> {
    fn scalar(&self) -> Option<TDataTime> {
        self.borrow().scalar()
    }
    fn floor_tp(&self) -> Option<usize> {
        self.borrow().floor_tp()
    }
}

impl Eq for TDataTime {}

impl TDataTime {
    /// Closed bounds, with `TimePoint(t)` read as `[t, t]`. `Top` has none.
    pub fn bounds(&self) -> Option<(usize, usize)> {
        match self {
            TimePoint(t) => Some((*t, *t)),
            TDataTime::Interval(a, b) => Some((*a, *b)),
            TDataTime::Top => None,
        }
    }
    /// True when this time permits emitting at time-point `tp`.
    /// The OPEN island "`tp` and everything after it is still live", which is
    /// what a HELD capability means. Under the interval order a bare
    /// `TimePoint(tp)` says the opposite about the tail: that only `tp` is live
    /// and every other time-point, including every later one, is settled. So a
    /// capability kept for future work downgrades to this, while a capability
    /// used to STAMP one message keeps the exact `TimePoint`.
    pub fn open(tp: usize) -> Self {
        TDataTime::Interval(tp, usize::MAX)
    }

    /// The covering stamp for a batch whose payload spans `[lo, hi]`.
    ///
    /// Normalises the degenerate case: a single-time-point cover IS that
    /// time-point and is spelled as one. `PartialEq` and `Hash` are by
    /// `bounds()`, so nothing can observe the difference semantically; what the
    /// normalisation preserves is the diagnostic invariant that an `Interval`
    /// stamp in a trace implies a genuinely multi-time-point payload, plus
    /// stable Debug output and serde bytes for the single-tp messages that
    /// dominate most streams. Every cover mint goes through here; see the
    /// producer-flip design points in OPERATOR_PROGRESS_STRATEGY.md.
    pub fn covering(lo: usize, hi: usize) -> Self {
        debug_assert!(lo <= hi, "covering stamp with lo {lo} > hi {hi}");
        if lo == hi {
            TimePoint(lo)
        } else {
            TDataTime::Interval(lo, hi)
        }
    }

    pub fn covers(&self, tp: usize) -> bool {
        matches!(self.bounds(), Some((a, b)) if a <= tp && tp <= b)
    }
}

impl PartialOrder for TDataTime {
    /// REVERSE CONTAINMENT: `[a,b] <= [c,d]` iff `[c,d]` is inside `[a,b]`.
    ///
    /// A capability permits its own interval, so a smaller interval is a
    /// stronger, later time. Distinct time-points are INCOMPARABLE, which is
    /// exactly what lets an antichain describe a live set with gaps -- and is
    /// why `TotalOrder` is deliberately NOT implemented for this type.
    fn less_equal(&self, other: &Self) -> bool {
        match (self.bounds(), other.bounds()) {
            (_, None) => true,                      // everything reaches Top
            (None, Some(_)) => false,               // Top reaches nothing else
            (Some((a, b)), Some((c, d))) => a <= c && d <= b,
        }
    }
}

impl Default for TDataTime {
    fn default() -> Self {
        TimePoint(0)
    }
}

/// A path summary: an OFFSET in time-points, which is NOT a time.
///
/// `Timestamp::Summary` used to be `TDataTime` itself. That conflation was
/// harmless while times were totally ordered and is fatal now. Timely keeps the
/// summaries between two locations as an ANTICHAIN and discards dominated ones,
/// and around a cycle it composes repeatedly. A `LETPAST` whose body contains a
/// `PREVIOUS` (summary +1) therefore generates offsets 1, 2, 3, ...: under a total
/// order `TimePoint(1)` dominates every later one and the antichain converges
/// after a single step, but under the interval order distinct time-points are
/// INCOMPARABLE, so nothing is ever dominated and both the summary antichain and
/// the runtime worklist grow without bound. Offsets keep their own total order.
///
/// The variants are declared lowest first: the derived order puts `Onward`
/// below every shift, so where timely keeps the smaller of two summaries it
/// keeps the more cautious one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TpOffset {
    /// The output may lie at the input's lowest time point or anywhere above
    /// it: a message at `[lo, hi]` reaches `open(lo)`. The summary of a
    /// LETPAST feedback port that is read at the output time point itself
    /// (the left operand of SINCE, a window starting at 0), where an arrival
    /// can cause output from `lo` on.
    Onward,
    /// Shift by `k` time-points. `By(0)` is the identity.
    By(usize),
    /// The path gives up: whatever comes out is beyond every time-point.
    Never,
}

impl Default for TpOffset {
    fn default() -> Self {
        TpOffset::By(0)
    }
}

impl PartialOrder for TpOffset {
    /// Offsets are TOTALLY ordered, which is the whole point of the type: it is
    /// what lets timely collapse the summary antichain around a cycle.
    fn less_equal(&self, other: &Self) -> bool {
        self <= other
    }
}

impl PathSummary<TDataTime> for TpOffset {
    /// `By(0)` is the identity, so an exact stamp stays exact along an ordinary
    /// edge. A NON-ZERO offset widens to the OPEN island at `floor + k`, because
    /// an operator that shifts by `k` may emit at `tp + k` OR LATER and cannot
    /// promise otherwise.
    ///
    /// The widening is not a convenience, it is what terminates cyclic progress.
    /// Propagating `TimePoint(t)` around a `+1` cycle gives `TimePoint(t+1)`,
    /// `TimePoint(t+2)`, ..., none of them dominated, so the frontier antichain
    /// grows for ever. Propagating `open(t+1)` gives `open(t+2)`, which IS
    /// dominated by `open(t+1)`, so the closure stops after one step exactly as it
    /// did under the total order.
    fn results_in(&self, src: &TDataTime) -> Option<TDataTime> {
        let lo = match (self, src.bounds()) {
            (TpOffset::Never, _) | (_, None) => return Some(TDataTime::Top),
            (_, Some((lo, _))) => lo,
        };
        match self {
            TpOffset::Onward => Some(TDataTime::open(lo)),
            TpOffset::By(0) => Some(src.clone()),
            TpOffset::By(k) => lo.checked_add(*k).map(TDataTime::open),
            TpOffset::Never => unreachable!("handled above"),
        }
    }

    /// Each arm is what applying `self` and then `other` does to every
    /// time: `Onward` widens to `open(lo)`, which `By(0)` and `Onward` keep
    /// and `By(k)` with `k >= 1` turns into `open(lo + k)`, as it does any
    /// time starting at `lo`. Anything followed by or following `Never` is
    /// `Never`.
    fn followed_by(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (TpOffset::Never, _) | (_, TpOffset::Never) => Some(TpOffset::Never),
            (TpOffset::By(a), TpOffset::By(b)) => a.checked_add(*b).map(TpOffset::By),
            (TpOffset::Onward, TpOffset::By(0))
            | (TpOffset::By(0), TpOffset::Onward)
            | (TpOffset::Onward, TpOffset::Onward) => Some(TpOffset::Onward),
            (TpOffset::Onward, TpOffset::By(k)) | (TpOffset::By(k), TpOffset::Onward) => {
                Some(TpOffset::By(*k))
            }
        }
    }
}

#[cfg(test)]
mod path_summary {
    use super::{TDataTime, TpOffset};
    use timely::order::PartialOrder;
    use timely::progress::PathSummary;

    fn summaries() -> Vec<TpOffset> {
        let mut s = vec![TpOffset::Onward, TpOffset::Never];
        s.extend((0..4).map(TpOffset::By));
        s
    }

    fn times() -> Vec<TDataTime> {
        let mut t = vec![TDataTime::Top];
        for lo in 0..6 {
            t.push(TDataTime::open(lo));
            for hi in lo..6 {
                t.push(TDataTime::covering(lo, hi));
            }
        }
        t
    }

    /// `Onward` widens every bounded time to the open time from its lowest
    /// time point, and leaves `Top` alone.
    #[test]
    fn onward_reaches_everything_from_the_lowest_time_point() {
        for t in times() {
            let want = t.bounds().map_or(TDataTime::Top, |(lo, _)| TDataTime::open(lo));
            assert_eq!(TpOffset::Onward.results_in(&t), Some(want), "{t:?}");
        }
    }

    /// Composing two summaries is applying one after the other, for every
    /// pair and every time on 0..=5.
    #[test]
    fn followed_by_is_applying_one_after_the_other() {
        for a in summaries() {
            for b in summaries() {
                let ab = a.followed_by(&b).unwrap();
                for t in times() {
                    let stepwise = a.results_in(&t).and_then(|u| b.results_in(&u));
                    assert_eq!(ab.results_in(&t), stepwise, "{a:?} then {b:?} on {t:?}");
                }
            }
        }
    }

    /// `Onward` is below every other summary in the order timely keeps the
    /// smaller of two summaries by, and its results are below theirs.
    #[test]
    fn onward_is_the_most_cautious_summary() {
        for s in summaries() {
            assert!(TpOffset::Onward.less_equal(&s), "{s:?}");
            for t in times() {
                let (low, high) = (TpOffset::Onward.results_in(&t).unwrap(), s.results_in(&t).unwrap());
                assert!(low.less_equal(&high), "{t:?}: Onward gives {low:?}, {s:?} gives {high:?}");
            }
        }
    }
}

impl Timestamp for TDataTime {
    type Summary = TpOffset;

    /// The one time below every other: the interval covering everything. Under the
    /// interval order `TimePoint(0)` is NOT a bottom, it is the single settled
    /// point 0 and is incomparable with every other time-point.
    fn minimum() -> Self {
        TDataTime::Interval(0, usize::MAX)
    }
}

impl Refines<()> for TDataTime {
    fn to_inner(_: ()) -> Self {
        <TDataTime as Timestamp>::minimum()
    }

    fn to_outer(self) -> () {
        ()
    }

    fn summarize(_: <Self as Timestamp>::Summary) -> <() as Timestamp>::Summary {
        ()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeFlowValues {
    Timestamp(usize),
    EOS,
}

pub type Valuation = Vec<Constant>;

pub struct Profiling {
    pub(crate) op_name: String,
    pub(crate) worker_id: u64,
    pub(crate) aggregated_time: u128,
    pub(crate) received_events: u64,
}

impl Display for Profiling {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", format!("\nOperation {} at worker {}: \naggregated time in micros {} \nreceived events {}\n", self.op_name.to_string(), self.worker_id.to_string(), self.aggregated_time.to_string(), self.received_events.to_string()).to_string())
    }
}

pub fn default_options() -> OperatorOptions {
    let mut ops = OperatorOptions::new();
    ops.set_output_mode(0);
    ops
}

pub struct OperatorOptions {
    workers: usize,
    step: usize,
    output_mode: usize,
    output_file: Option<String>,
    output_batch: usize,
    signature_file: Option<String>,
    is_in_let_past: bool,
    check: bool,
    batch_delimiter: String,
    min_max_depth: (usize, usize),
    merged_connectives: bool,
    /// Set per operator by the dataflow constructor: every producer in the
    /// negated side's subtree is COVERING (payload within the stamp), so the
    /// settled set is a valid oracle. This is the SOLE gate on set-shaped
    /// release now that the `--settled-set-antijoin` flag is gone: a covering
    /// negated side releases against the settled set, a non-covering one (a
    /// LETPAST binding) against the prefix, both automatically. Recursive
    /// check; see `subtree_is_covering`.
    rhs_is_covering: bool,
    /// Set by the dataflow constructor for the one operator it is building:
    /// the data ports whose operand reads the LETPAST feedback, each with the
    /// fewest strict-past guards between a read of the feedback and the port.
    /// Cleared on entry to every plan node.
    ///
    /// `is_in_let_past` cannot answer this. It is one bool for the whole
    /// definition, identical for both operands of every binary operator,
    /// whereas the rule that matters is per port: a port on the cycle must not
    /// be waited on, because its floor holds this operator's own capability
    /// coming back round the loop.
    cycle_ports: CyclePorts,
    future_temporal_clean_up: f64,
    past_temporal_clean_up: f64,
    relational_clean_up: f64,
    clean_up_threshold: f64,
    clean_up_step: f64,
    samples: Option<usize>,
    /// How this operator looks timestamps up. `Given` without `--tp-eq-ts`.
    /// Under the flag the timestamp of every time point of the trace is its
    /// number; the trace runs from the lowest to the highest time point the
    /// input names (`progress::trace_domain`), and the time stream names them
    /// all, the empty ones and the ones only a claim settles included
    /// (`progress::input`). SINCE, UNTIL, their negations and aggregations,
    /// EVENTUALLY, its aggregation and NEXT then answer by `Identity`: they do
    /// not wait for the time messages, which only name the trace's time points
    /// to them, and skip their per-timestamp sweep (`operators::skipped_sweep`);
    /// those that put a verdict before their operand hold it while it lies
    /// below the trace (`operators::start_rule`). A bounded ONCE answers by
    /// `Identity` only where the constructor leaves it so, under a
    /// `domain_cut`; every other ONCE, PREVIOUS and a LETPAST body answer by
    /// `IdentityInTrace`: they know the timestamps of the time points the time
    /// messages named, as a store fed one time point at a time would.
    lookup: TimestampLookup,
    /// Set per operand by the dataflow constructor under tp = ts: the consumer
    /// of the subformula being built discards every verdict it gives at a time
    /// point no fact names (after the trace, an empty one, or one only a claim
    /// settles), because it meets the verdicts with a side that holds only at
    /// time points facts name. Only there may a bounded ONCE answer by
    /// arithmetic, which also answers for time points after the trace. Read
    /// and cleared on entry to every plan node.
    domain_cut: bool,
    /// `B AND ((NOT A) SINCE C)` with B free of temporal operators: each fact
    /// of B asks the negated SINCE at its own time point instead of joining
    /// with every verdict of it (operators::past_temporal::lazy_neg_since_join).
    /// On by default; `--eager-neg-since` turns it off.
    lazy_neg_since: bool,
}

impl OperatorOptions {
    // Empty constructor
    pub fn new() -> Self {
        Self {
            workers: 1,
            step: 1000,
            output_mode: 1,
            output_file: None,
            output_batch: 1000,
            signature_file: None,
            is_in_let_past: false,
            check: false,
            batch_delimiter: String::from("#"),
            min_max_depth: (1, 5),
            merged_connectives: false,
            rhs_is_covering: false,
            cycle_ports: CyclePorts::NONE,
            future_temporal_clean_up: 0.1,
            past_temporal_clean_up: 0.001,
            relational_clean_up: 0.1,
            clean_up_threshold: 0.1,
            clean_up_step: 0.025,
            samples: None,
            lookup: TimestampLookup::Given,
            domain_cut: false,
            lazy_neg_since: true,
        }
    }

    pub fn clone(&self) -> OperatorOptions {
        Self {
            workers: self.workers,
            step: self.step,
            output_mode: self.output_mode,
            output_file: self.output_file.clone(),
            output_batch: self.output_batch,
            signature_file: self.signature_file.clone(),
            is_in_let_past: self.is_in_let_past.clone(),
            check: self.check.clone(),
            batch_delimiter: self.batch_delimiter.clone(),
            min_max_depth: self.min_max_depth.clone(),
            merged_connectives: self.merged_connectives,
            rhs_is_covering: self.rhs_is_covering,
            cycle_ports: self.cycle_ports,
            future_temporal_clean_up: self.future_temporal_clean_up.clone(),
            past_temporal_clean_up: self.past_temporal_clean_up.clone(),
            relational_clean_up: self.relational_clean_up.clone(),
            clean_up_threshold: self.clean_up_threshold.clone(),
            clean_up_step: self.clean_up_step.clone(),
            samples: self.samples.clone(),
            lookup: self.lookup,
            domain_cut: self.domain_cut,
            lazy_neg_since: self.lazy_neg_since,
        }
    }

    // Getters
    pub fn get_workers(&self) -> usize {
        self.workers
    }
    pub fn get_min_max_depth(&self) -> (usize, usize) {
        self.min_max_depth.clone()
    }
    /// Phase-2 merged-operator revival flag (`--merged-connectives`): when
    /// set, route_merged() rewrites eligible AND / OR / AND-NOT shapes whose
    /// sides are unary ONCE / EVENTUALLY into the fused
    /// TemporalConnective{Join,Union,AntiJoin} operators. Default off; off is
    /// guaranteed plan-identical to the unflagged planner (route_merged is a
    /// pure no-op then). MultiTemporal towers are NOT covered by this flag.
    pub fn get_merged_connectives(&self) -> bool {
        self.merged_connectives
    }
    /// True only when the flag is on AND this operator's negated side is a
    /// covering subtree. Both halves are required: the set-shaped release is
    /// sound only where every stamp on the stream covers its payload.
    /// Set-shaped release is used exactly when the negated side is covering;
    /// there is no separate flag (removed 2026-08-02, made standard).
    pub fn get_settled_set_release(&self) -> bool {
        self.rhs_is_covering
    }

    pub fn set_cycle_ports(&mut self, ports: CyclePorts) {
        self.cycle_ports = ports;
    }

    pub fn cycle_ports(&self) -> CyclePorts {
        self.cycle_ports
    }
    pub fn set_rhs_is_covering(&mut self, v: bool) {
        self.rhs_is_covering = v
    }
    pub fn get_output_batch(&self) -> usize {
        self.output_batch
    }
    pub fn get_step(&self) -> usize {
        self.step
    }
    pub fn get_check(&self) -> bool {
        self.check
    }
    /// Number of random tp->ts pairs pre-fed to the dataflow's time stream
    /// before the file-mode segment loop (`--tssamples`). Defaults to 1000,
    /// the value that was hardcoded before the flag existed; a refactor made
    /// this `unwrap_or(0)`, silently turning the warm-up into a no-op. The
    /// sampled pairs are a subset of what the segment loop feeds inline
    /// anyway (verdict-neutral on logs with inline timestamps); the warm-up
    /// only makes tp->ts knowledge available to temporal operators earlier.
    /// `--tssamples 0` disables it explicitly.
    pub fn get_samples(&self) -> usize {
        self.samples.unwrap_or(1000)
    }
    pub fn get_batch_delimiter(&self) -> String {
        self.batch_delimiter.clone()
    }
    pub fn get_output_mode(&self) -> usize {
        self.output_mode
    }
    pub fn get_output_file(&self) -> Option<String> {
        self.output_file.clone()
    }
    pub fn get_signature_file(&self) -> Option<String> {
        self.signature_file.clone()
    }
    pub fn get_is_in_let_past(&self) -> bool {
        self.is_in_let_past
    }
    pub fn get_future_temporal_clean_up(&self) -> f64 {
        self.future_temporal_clean_up
    }
    pub fn get_past_temporal_clean_up(&self) -> f64 {
        self.past_temporal_clean_up
    }
    pub fn get_relational_clean_up(&self) -> f64 {
        self.relational_clean_up
    }
    pub fn get_clean_up_step(&self) -> f64 {
        self.clean_up_step
    }
    pub fn get_clean_up_threshold(&self) -> f64 {
        self.clean_up_threshold
    }

    // Setters
    pub fn set_workers(&mut self, workers: usize) {
        self.workers = workers;
    }
    pub fn set_min_max_depth(&mut self, min_max: (usize, usize)) {
        self.min_max_depth = min_max
    }
    pub fn set_merged_connectives(&mut self, on: bool) {
        self.merged_connectives = on;
    }
    pub fn set_output_batch(&mut self, output_batch: usize) {
        self.output_batch = output_batch;
    }
    pub fn set_step(&mut self, step: usize) {
        self.step = step;
    }
    pub fn set_check(&mut self, check: bool) {
        self.check = check;
    }
    pub fn set_samples(&mut self, samples: Option<usize>) { self.samples = samples; }
    /// Whether this operator answers timestamps by the identity everywhere
    /// (`TimestampLookup::Identity`): at the top of the dataflow, whether the
    /// run is under `--tp-eq-ts`.
    pub fn tp_eq_ts(&self) -> bool {
        self.lookup == TimestampLookup::Identity
    }
    /// The run is under `--tp-eq-ts` or not: `Identity` or `Given`.
    pub fn set_tp_eq_ts(&mut self, tp_eq_ts: bool) {
        self.lookup = TimestampLookup::for_run(tp_eq_ts);
    }
    pub fn lookup(&self) -> TimestampLookup {
        self.lookup
    }
    pub fn set_lookup(&mut self, lookup: TimestampLookup) {
        self.lookup = lookup;
    }
    pub fn domain_cut(&self) -> bool {
        self.domain_cut
    }
    pub fn set_domain_cut(&mut self, domain_cut: bool) {
        self.domain_cut = domain_cut;
    }
    /// A copy for an operand, with `domain_cut` set.
    pub fn with_domain_cut(&self, domain_cut: bool) -> OperatorOptions {
        let mut options = self.clone();
        options.domain_cut = domain_cut;
        options
    }
    pub fn lazy_neg_since(&self) -> bool {
        self.lazy_neg_since
    }
    pub fn set_lazy_neg_since(&mut self, lazy_neg_since: bool) {
        self.lazy_neg_since = lazy_neg_since;
    }
    pub fn set_batch_delimiter(&mut self, batch_delimiter: String) {
        self.batch_delimiter = batch_delimiter
    }
    pub fn set_output_mode(&mut self, output_mode: usize) {
        self.output_mode = output_mode;
    }
    pub fn set_output_file(&mut self, output_file: Option<String>) {
        self.output_file = output_file;
    }
    pub fn set_signature_file(&mut self, path: Option<String>) {
        if path.is_none() {
            // stderr, not stdout: stdout is the verdict contract (WhyMyMon
            // consumes it in output mode 1).
            eprintln!("No valid signature, fall back to default Type System");
        }
        self.signature_file = path;
    }
    pub fn set_is_in_let_past(&mut self, is_in: bool) {
        self.is_in_let_past = is_in
    }
    pub fn set_future_temporal_clean_up(&mut self, val: f64) {
        self.future_temporal_clean_up = val;
    }
    pub fn set_past_temporal_clean_up(&mut self, val: f64) {
        self.past_temporal_clean_up = val;
    }
    pub fn set_relational_clean_up(&mut self, val: f64) {
        self.relational_clean_up = val;
    }
    pub fn set_clean_up_step(&mut self, val: f64) {
        self.clean_up_step = val;
    }
    pub fn set_clean_up_threshold(&mut self, val: f64) {
        self.clean_up_threshold = val;
    }
}

pub enum Conjunction {
    JOIN,
    ANTIJOIN,
    UNION,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Temporal {
    ONCE,
    EVENTUALLY,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum Intervals {
    Literal(usize),
    Interval(usize, usize),
}

impl Intervals {
    pub fn minimum_of(self) -> usize {
        match self {
            Literal(a) | Interval(a, _) => a,
        }
    }
    pub fn maximum_of(self) -> usize {
        match self {
            Literal(b) | Interval(_, b) => b,
        }
    }
    pub fn flatten(self) -> (usize, usize) {
        match self {
            Literal(a) => (a, a),
            Interval(a, b) => (a, b),
        }
    }
    pub(crate) fn intervals_to_transmission_ranges(self: Self) -> TransmissionRange {
        if self.is_literal() {
            Single(self.minimum_of())
        } else {
            Multiple(self.minimum_of(), self.maximum_of())
        }
    }

    pub(crate) fn set_low(self: Self, a: usize) -> Intervals {
        match self {
            Literal(b) | Interval(_, b) => {
                if a == b {
                    Literal(b)
                } else {
                    Interval(a, b)
                }
            }
        }
    }

    pub(crate) fn set_up(self: Self, b: usize) -> Intervals {
        match self {
            Literal(a) | Interval(a, _) => {
                if a == b {
                    Literal(b)
                } else {
                    Interval(a, b)
                }
            }
        }
    }

    pub(crate) fn is_literal(self: Self) -> bool {
        if let Literal(_) = self {
            true
        } else {
            false
        }
    }
}

impl Display for Intervals {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Literal(i) => i.to_string(),
                Interval(a, b) => format!("({}, {})", a.to_string(), b.to_string()).to_string(),
            }
        )
    }
}

#[derive(PartialEq)]
pub enum DistributeSide {
    LHS,
    RHS,
}

#[derive(PartialEq)]
pub enum DistributeOperator {
    Relational,
    Temporal,
}
#[derive(PartialEq)]
pub enum DistributeOperatorType {
    AntiJoin,
    Other,
}

pub fn extract_base_blue_prints(plan: Expr) -> Vec<Expr> {
    let mut res = Vec::new();
    extract_base(plan, &mut res);
    res
}

fn extract_base(plan: Expr, x: &mut Vec<Expr>) {
    match plan {
        Expr::Fact(_, _) => x.push(plan),

        Expr::SinceAgg(_, _, _, _, lhs, rhs, _)
        | Expr::UntilAgg(_, _, _, _, lhs, rhs, _)
        | Expr::TemporalConnectiveUnion(_, _, lhs, rhs)
        | Expr::TemporalConnectiveAntiJoin(_, _, lhs, rhs)
        | Expr::TemporalConnectiveJoin(_, _, lhs, rhs)
        | Expr::Join(lhs, rhs)
        | Expr::UnionJoin(lhs, rhs)
        | Expr::Antijoin(lhs, rhs)
        | Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _)
        | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            extract_base(*lhs, x);
            extract_base(*rhs, x)
        }

        Expr::LetPast(name, args, alpha, beta) => {
            // Recursive Let: same-name+arity uses inside BOTH alpha and beta
            // are bound occurrences (the recursion), not base predicates.
            // Leaving alpha unfiltered fabricated a phantom base predicate for
            // every LETPAST (signature-lookup panic when a sig file is given,
            // phantom-typed recursion otherwise).
            let mut tmp_res = Vec::new();
            extract_base(*alpha, &mut tmp_res);
            extract_base(*beta, &mut tmp_res);
            tmp_res.retain(|expr| match expr {
                Expr::Fact(n, vs) => !(*n == name && vs.len() == args.len()),
                _ => true,
            });
            x.append(&mut tmp_res);
        }
        Expr::LetSimple(name, args, alpha, beta) => {
            // Non-recursive Let: alpha's same-name uses refer to the OUTER
            // predicate and stay; only beta's bound uses are filtered.
            let mut tmp_res = Vec::new();
            extract_base(*alpha, x);
            extract_base(*beta, &mut tmp_res);
            tmp_res.retain(|expr| match expr.clone() {
                Expr::Fact(n, vs) => !(n == name && vs.len() == args.len()),
                _ => true,
            });
            x.append(&mut tmp_res);
        }

        Expr::OnceAgg(_, _, _, _, lhs, _)
        | Expr::EventuallyAgg(_, _, _, _, lhs, _)
        | Expr::MultiTemporal(_, lhs)
        | Expr::Not(lhs)
        | Expr::Once(lhs, _)
        | Expr::Eventually(lhs, _)
        | Expr::Next(lhs, _)
        | Expr::Prev(lhs, _) => extract_base(*lhs, x),

        Expr::Project(_, lhs)
        | Expr::ExtendVar(_, _, lhs)
        | Expr::ExtendVal(_, _, lhs)
        | Expr::Filter(_, _, lhs, _)
        | Expr::NegFilter(_, _, lhs) => extract_base(*lhs, x),

        Expr::Aggregation(_, _, _, _, lhs) => extract_base(*lhs, x),

        Expr::FULL
        | Expr::EMPTY
        | Expr::VarEquals(_, _, _)
        | Expr::Error(_)
        | Expr::Equals(_, _, _) => {}
    }
}

pub trait MultiTemporal {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    fn wrapper_update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>>;
    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize);
}

/// Advance a HELD capability to the open island at `to`, when that is forward.
///
/// Never call `downgrade(&TDataTime::open(t.unwrap()))` directly. Two things make
/// it unsafe now, and both abort the worker rather than degrade quietly:
///
/// * `unwrap()` reads `Top` back as `0`, so a `Top`-timed notification would ask
///   the capability to REOPEN at the bottom. Top means every time-point is
///   settled, so the capability retires to `Top` instead.
/// * timely panics on a backward downgrade rather than ignoring it, and with a
///   set-shaped frontier the times an operator is notified at are no longer
///   guaranteed to arrive in ascending order.
pub fn advance_held(cap: &mut timely::dataflow::operators::Capability<TDataTime>, to: &TDataTime) {
    match to.bounds() {
        None => {
            if cap.time().bounds().is_some() {
                cap.downgrade(&TDataTime::Top);
            }
        }
        Some((lo, _)) => advance_held_tp(cap, lo),
    }
}

/// `advance_held` by a time-point. A capability already at `Top` stays there:
/// nothing below Top is above it, so the move would be backward.
pub fn advance_held_tp(cap: &mut timely::dataflow::operators::Capability<TDataTime>, tp: usize) {
    if cap.time().bounds().is_some_and(|(lo, _)| lo < tp) {
        cap.downgrade(&TDataTime::open(tp));
    }
}

/// The settled cut a consumer offers a sequence structure: which time-points
/// are COMPLETE, as the complement of a live antichain.
///
/// This is the per-record generalisation of the single scalar frontier. A
/// reader that resolves one record at a time asks for a bound relative to that
/// record (`bound_from`), so a gap only blocks the records whose evidence
/// window actually crosses it, instead of collapsing every bound to the
/// straggler the way `scalar()` does.
///
/// `SettledCut::scalar(f)` reproduces the pre-gap behaviour EXACTLY: with no
/// islands, `bound_from(x)` is `f` for every `x <= f`, and `ceiling`/`floor`
/// are both `f`. That is a structural equivalence, not a contingent one.
///
/// Replaced by `progress::settled::{SettledView, SettledCut}`, and frozen as
/// their oracle. Its only production readers left are the owed sets of the
/// three LETPAST relational operators (`from_frontiers` and
/// `settled_regions`); every other query compiles for the tests only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettledCut {
    /// Bounded live islands, sorted ascending.
    islands: Vec<(usize, usize)>,
    /// Floor of the open live tail, if the input still has one.
    tail: Option<usize>,
    /// Bound to use where nothing is live: the input has drained, so every
    /// observed time-point is settled.
    eos: usize,
}

impl SettledCut {
    /// The legacy scalar cut: `[0, frontier)` settled, `frontier` and up live.
    #[cfg(test)]
    pub fn scalar(frontier: usize) -> Self {
        Self { islands: Vec::new(), tail: Some(frontier), eos: frontier }
    }

    /// Read a live antichain. `eos` is the bound once nothing is live at all.
    /// `Top` carries no bounds and covers no time-point, so it contributes
    /// neither an island nor a tail, matching `scalar()`'s fall-through.
    #[cfg(test)]
    pub fn from_frontier(
        frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
        eos: usize,
    ) -> Self {
        let mut islands: Vec<(usize, usize)> = frontier
            .iter()
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi != usize::MAX)
            .collect();
        islands.sort_unstable();
        let tail = frontier
            .iter()
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi == usize::MAX)
            .map(|(lo, _)| lo)
            .min();
        Self { islands, tail, eos }
    }

    /// EXCLUSIVE resolution bound for evidence read upwards from `from`: the
    /// first LIVE time-point at or above `from`, so `[from, bound)` is settled
    /// and a reader may consume exactly that window. Equals `from` when `from`
    /// is itself live, which yields an empty window and blocks the record.
    #[cfg(test)]
    pub fn bound_from(&self, from: usize) -> usize {
        let mut best: Option<usize> = None;
        for (lo, hi) in self.islands.iter() {
            // An island covers a time-point at or above `from` iff `hi >= from`;
            // the first such point is `max(lo, from)`.
            if *hi >= from {
                let cand = (*lo).max(from);
                best = Some(best.map_or(cand, |b: usize| b.min(cand)));
            }
        }
        if let Some(t) = self.tail {
            let cand = t.max(from);
            best = Some(best.map_or(cand, |b| b.min(cand)));
        }
        best.unwrap_or(self.eos)
    }

    /// Read SEVERAL live antichains at once. The settled set of a set of inputs
    /// is the INTERSECTION of theirs, so the live set is the UNION: islands
    /// accumulate and the tail is the lowest. An input that has drained
    /// contributes no tail, and so constrains nothing.
    pub fn from_frontiers(
        frontiers: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
        eos: usize,
    ) -> Self {
        let mut islands: Vec<(usize, usize)> = Vec::new();
        let mut tail: Option<usize> = None;
        for f in frontiers {
            islands.extend(
                f.iter()
                    .filter_map(|el| el.bounds())
                    .filter(|(_, hi)| *hi != usize::MAX),
            );
            let t = f
                .iter()
                .filter_map(|el| el.bounds())
                .filter(|(_, hi)| *hi == usize::MAX)
                .map(|(lo, _)| lo)
                .min();
            tail = match (tail, t) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, b) => b,
            };
        }
        islands.sort_unstable();
        Self { islands, tail, eos }
    }

    /// The settled regions below the live tail, as CLOSED ranges.
    ///
    /// With no tail the input has DRAINED, and then everything outside the
    /// remaining islands is settled, up to `eos`. This used to return empty in
    /// that case, on the reasoning that a drained input means every other path
    /// already releases everything. That is false whenever an island persists:
    /// a straggler pins the scalar release at its own position, so nothing above
    /// it is ever released and it all piles up for the end-of-stream flush.
    pub fn settled_regions(&self) -> Vec<(usize, usize)> {
        let tail = self.tail.unwrap_or(self.eos);
        if tail == 0 {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut cur = 0usize;
        for (lo, hi) in self.islands.iter() {
            // CLAMP TO THE TAIL. `from_frontiers` UNIONS the islands of all
            // frontiers but takes the MIN of their tails, so an island
            // contributed by one frontier routinely sits ABOVE the tail
            // contributed by another. Unclamped, the gap below such an island
            // was reported settled all the way up to it, over-claiming
            // settledness for every position between the true tail and the
            // island (measured: tail 100 with an island at 150 reported
            // (0,149)). Both the erosion and the published floor read this, so
            // the over-claim released positions that could still receive input
            // AND promised their completion.
            if *lo > cur {
                let hi_clamped = (lo - 1).min(tail.saturating_sub(1));
                if crate::core::diag::diag().clamp_hit && lo - 1 > hi_clamped {
                    eprintln!(
                        "[CLAMP-HIT] island lo={lo} would have claimed up to {} but tail={tail} caps it at {hi_clamped}",
                        lo - 1
                    );
                }
                if cur <= hi_clamped {
                    out.push((cur, hi_clamped));
                }
            }
            if *lo >= tail {
                return out;
            }
            cur = cur.max(hi.saturating_add(1));
        }
        if cur < tail {
            out.push((cur, tail - 1));
        }
        out
    }

    /// Scan ceiling: no record whose evidence starts at or above this can ever
    /// make progress, because the open tail is live all the way up. Records are
    /// visited in ascending order, so a scan may STOP here.
    #[cfg(test)]
    pub fn ceiling(&self) -> usize {
        self.tail.unwrap_or(self.eos)
    }

    /// Evidence read DOWNWARDS from `x`, exclusive: the lowest `low <= x` such
    /// that every time-point in `[low, x)` is settled. `x` itself may be live.
    /// Equals `x` when `x - 1` is live (nothing below can be read) and `0`
    /// when nothing below `x` is live.
    ///
    /// The downward twin of `bound_from`, for readers whose verdicts need the
    /// time-points BELOW a record and not the record's own position, such as a
    /// witness of `NOT a UNTIL b`, which needs `a` absent only strictly before
    /// it.
    #[cfg(test)]
    pub fn settled_down_from(&self, x: usize) -> usize {
        if self.tail.is_some_and(|t| t < x) {
            return x;
        }
        self.islands
            .iter()
            .filter(|(lo, _)| *lo < x)
            .map(|(_, hi)| (*hi).min(x - 1) + 1)
            .max()
            .unwrap_or(0)
    }

    /// The lowest live time-point. Everything below it is settled and can never
    /// change again, which is the only thing a PERMANENT skip cursor may rely
    /// on: a record capped at an island can still progress once that island
    /// clears, so a cursor must not advance past the first island.
    #[cfg(test)]
    pub fn floor(&self) -> usize {
        self.islands
            .iter()
            .map(|(lo, _)| *lo)
            .chain(self.tail)
            .min()
            .unwrap_or(self.eos)
    }
}

/// Min-stamp a batch from a single held capability, clamping the stamp UP to
/// the capability's own floor when the batch reaches below it.
///
/// This is the terminal-emission clamp waiver applied at the stamping site: the
/// stamp under-covers the payload (the one recorded exception to
/// stamp-covers-payload), which downstream scalar readers tolerate by
/// construction. The alternative was a PANIC: the future family's held
/// capability is advanced from frontier notifications, which deliver above a
/// live straggler island, and under multi-worker exchange a batch computed from
/// in-flight data can reach below a floor advanced in an earlier activation.
/// Observed as `Attempted to delay Capability { time: Interval(239, MAX) } to
/// TimePoint(238)` aborting the worker in ~7% of loaded w4 runs, and as
/// whole-process zero-output runs (this formula shape emits everything in one
/// EOS burst, so any pre-EOS abort silences the run entirely).
///
/// The clamp fixes the CRASH, not the overshoot itself: a floor that advanced
/// past an owed time-point is still a progress over-claim, which a settled-SET
/// reader on the flag path could act on in the race window. That residue is
/// recorded in OPERATOR_PROGRESS_STRATEGY.md and belongs to the future
/// family's owed-set conversion.
pub fn min_stamp_clamped(
    cap: &timely::dataflow::operators::Capability<TDataTime>,
    lowest_tp: usize,
) -> timely::dataflow::operators::Capability<TDataTime> {
    let floor = cap.time().bounds().map(|(lo, _)| lo).unwrap_or(0);
    cap.delayed(&TDataTime::TimePoint(floor.max(lowest_tp)))
}

/// How far a HELD capability may advance, given what the notifications said and
/// what the frontiers actually settle.
///
/// Two failure modes have to be avoided at once and neither is avoidable with a
/// single `downgrade` inside the notification callback.
///
/// Going straight to the notified time PANICS. Under the interval order a
/// notification at `tp` says only that `tp` is settled, so notifications genuinely
/// arrive out of ascending order: an operator is told 5 is settled while 1 is
/// still in flight, and the later notification at 1 is a BACKWARD downgrade.
///
/// Clamping to the frontier floor inside the callback STALLS. The clamp is then
/// re-evaluated only when another notification arrives, so once the frontier
/// drains the capability is stuck below it, the output frontier never advances and
/// the dataflow never finishes.
///
/// So remember how far the notifications have got, and re-apply the clamp on every
/// activation.
#[derive(Debug, Default)]
pub struct HeldCapabilityAdvance {
    notified_up_to: Option<usize>,
}

impl HeldCapabilityAdvance {
    /// Record a notified time-point. Call from inside the notificator callback.
    pub fn notified(&mut self, tp: usize) {
        self.notified_up_to = Some(self.notified_up_to.map_or(tp, |n| n.max(tp)));
    }

    /// Advance the capability as far as both permit. Call once per activation,
    /// after the notificator loop, with the settled floor of the operator's inputs.
    /// A `None` floor means nothing is live, so the notifications are the only bound.
    pub fn apply(
        &self,
        cap: Option<&mut timely::dataflow::operators::Capability<TDataTime>>,
        settled: Option<usize>,
    ) {
        let (Some(cap), Some(n)) = (cap, self.notified_up_to) else {
            return;
        };
        advance_held_tp(cap, settled.map_or(n, |f| n.min(f)));
    }
}


/// End-of-activation downgrade of an owed capability set, tail-only form.
///
/// The set an operator holds IS its declaration of what it still owes. In this
/// pilot the owed antichain is the single open tail at the inputs' settled
/// floor: every result still derivable is at or above the floor of SOME input,
/// so `open(min over input floors)` covers all of it. `None` (no floors left on
/// any input) empties the set, which is what closes the output frontier; the
/// EOS `cap = None` drop and the post-EOS fallback emission both disappear,
/// because "results derivable but no capability" is no longer representable.
///
/// Call this as the LAST statement of the operator closure, so every emission
/// in the activation minted from the pre-downgrade set. Forward-only: the tail
/// never moves below the set's current floor (an operator constructed with a
/// `+1` summary starts at `open(1)` and must not be dragged to `open(0)`).
pub fn downgrade_owed(
    caps: &mut timely::dataflow::operators::CapabilitySet<TDataTime>,
    tail: Option<usize>,
) {
    match tail {
        Some(f) => {
            let cur = caps
                .iter()
                .filter_map(|c| c.time().bounds())
                .map(|(lo, _)| lo)
                .min();
            if let Some(c) = cur {
                caps.downgrade(&[TDataTime::open(f.max(c))]);
            }
        }
        None => caps.downgrade(&[] as &[TDataTime]),
    }
}

/// `downgrade_owed` for an operator inside the LETPAST feedback cycle.
///
/// Three arms, each pinned by a traced teardown of the retainer-era code
/// (2026-07-30, TM_LP_TRACE on the deadlock fixture) and by a refuted design:
///
/// * `eos` (EVERY input floorless, including the feedback-carrying one): empty
///   the set. Reachable in practice -- the trace shows both frontiers empty
///   while the capability is still held -- and required, or multi-worker
///   teardown deadlocks inside `scope.feedback`.
/// * safe inputs still live: the ordinary open tail, forward-only.
/// * safe inputs drained but the loop still live: FREEZE the tail where it is
///   (dropping this activation's islands). Emptying here was design 2's
///   mistake: later feedback rounds then held only exact islands that cannot
///   mint neighbouring time-points, and release builds silently dropped their
///   verdicts (the letpast-*-diff replays diverged from VeriMon). The frozen
///   floor is what the old code's capability did in the same state, and
///   sub-floor emissions clamp to it, the terminal-emission waiver.
///
/// Every capability in the set is OPEN: the initial one, every tail, and every
/// arrival mint of a feedback port (`CycleInputs::mint`). The tail never
/// moves below the lowest of them, which is its parent. A capability at an
/// exact time point would be no parent of an open tail (no open time lies at
/// or above an exact time point), and taking its time point as the lowest
/// would make the downgrade panic, so the set is checked to hold none.
pub fn downgrade_owed_letpast(
    caps: &mut timely::dataflow::operators::CapabilitySet<TDataTime>,
    safe_tail: Option<usize>,
    eos: bool,
) {
    if eos {
        caps.downgrade(&[] as &[TDataTime]);
        return;
    }
    let is_open = |(_, hi): &(usize, usize)| *hi == usize::MAX;
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    assert!(
        caps.iter().filter_map(|c| c.time().bounds()).all(|b| is_open(&b)),
        "a LETPAST operator's owed set holds a bounded capability: {:?}",
        caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
    );
    let cur = caps
        .iter()
        .filter_map(|c| c.time().bounds())
        .filter(is_open)
        .map(|(lo, _)| lo)
        .min();
    match (safe_tail, cur) {
        (Some(f), Some(c)) => caps.downgrade(&[TDataTime::open(f.max(c))]),
        (None, Some(c)) => caps.downgrade(&[TDataTime::open(c)]),
        (_, None) => {}
    }
}

/// The stamp the covering emission will mint for a payload spanning `[lo, hi]`,
/// as a pure function of the owed set's element bounds. `None` means nothing in
/// the set can carry the batch and the caller must skip (and assert), never
/// silently retime.
///
/// Two arms, mirroring `emit_from_set` with the decided clamp-cover semantics:
///
/// * Direct: some element reaches the whole cover (`el <= lo && hi <= eh`).
///   An open tail at or below `lo` does; an exact island does only for a
///   single-point cover, its own.
/// * Clamp-cover, the terminal-emission waiver generalised: cover
///   `[max(lo, f), max(hi, max(lo, f))]` where `f` is the minimal OPEN
///   element's floor. Open elements only: an island can never carry a span, so
///   clamping to an island's floor would mint nothing. A batch wholly below
///   the floor degenerates to `TimePoint(f)`, which is exactly the old exact
///   clamp. The waiver's soundness condition is unchanged: the stream's
///   consumers are terminal (see the LETPAST exclusion constraint in
///   OPERATOR_PROGRESS_STRATEGY.md).
pub fn cover_target<I: IntoIterator<Item = (usize, usize)>>(
    elements: I,
    lo: usize,
    hi: usize,
) -> Option<TDataTime> {
    let els: Vec<(usize, usize)> = elements.into_iter().collect();
    let reaches = |l: usize, h: usize| els.iter().any(|(el, eh)| *el <= l && h <= *eh);
    if reaches(lo, hi) {
        return Some(TDataTime::covering(lo, hi));
    }
    let f = els
        .iter()
        .filter(|(_, eh)| *eh == usize::MAX)
        .map(|(el, _)| *el)
        .min()?;
    let lo2 = lo.max(f);
    let hi2 = hi.max(lo2);
    if reaches(lo2, hi2) {
        // THE CLAMP IS THE RELABELLING PATH, and it is reached exactly when the
        // published floor has outrun an emission the operator still owed. The
        // partitioned emitter has carried a probe for its own waiver bucket
        // since that path was written; this is the same event on the
        // single-cover route, which `emit_cover_from_set` takes, so the two
        // together make "the owed set never outran an emission" checkable
        // rather than assumed. Relabelling keeps the verdict but detaches the
        // batch time from the positions inside it, which is what makes a
        // downstream `By(1)` consumer derive a time below its own capability
        // and abort the worker -- silent until it aborts, and on a LETPAST
        // cycle the waiver's stated precondition (terminal consumers) does not
        // hold at all.
        if lo2 != lo && std::env::var_os("TIMELYMON_COVERPROBE").is_some() {
            eprintln!("[CLAMP] payload [{lo},{hi}] relabelled to [{lo2},{hi2}] els={els:?}");
        }
        Some(TDataTime::covering(lo2, hi2))
    } else {
        None
    }
}

/// Covering emission from an owed set. Callers pass the batch's payload span;
/// this replaced the exact `emit_from_set(caps, lowest)` in the producer flip,
/// and the exact form is deleted.
///
/// One deliberate corner change relative to the exact form, for the sweep to
/// carry: with an exact island below the tail and a target between the two,
/// the exact form returned `None` (silent drop behind a compiled-out assert),
/// while this clamps to the tail and EMITS. Emitting clamped beats dropping.
pub fn emit_cover_from_set(
    caps: &timely::dataflow::operators::CapabilitySet<TDataTime>,
    lo: usize,
    hi: usize,
) -> Option<timely::dataflow::operators::Capability<TDataTime>> {
    let target = cover_target(caps.iter().filter_map(|c| c.time().bounds()), lo, hi)?;
    caps.try_delayed(&target)
}

#[cfg(test)]
mod covering_stamp {
    use super::TDataTime::{self, TimePoint};
    use timely::order::PartialOrder;

    /// The normalisation itself, structurally: `Interval` in a trace must imply
    /// a genuinely multi-time-point payload.
    #[test]
    fn degenerate_covers_are_spelled_as_time_points() {
        assert!(matches!(TDataTime::covering(4, 4), TimePoint(4)));
        assert!(matches!(TDataTime::covering(4, 9), TDataTime::Interval(4, 9)));
    }

    /// The semantic invisibility the decision leans on: equal and same-hash
    /// either way, so no observer can depend on the spelling.
    #[test]
    fn spelling_is_semantically_invisible() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let a = TDataTime::Interval(4, 4);
        let b = TimePoint(4);
        assert_eq!(a, b);
        let h = |t: &TDataTime| {
            let mut s = DefaultHasher::new();
            t.hash(&mut s);
            s.finish()
        };
        assert_eq!(h(&a), h(&b));
    }

    /// The flip's key mint condition, pinned: an open held capability reaches a
    /// covering stamp exactly when it reached the old exact stamp, `k <= lo`.
    #[test]
    fn mint_legality_matches_the_exact_stamp() {
        for k in 0..6usize {
            for lo in 0..6usize {
                for hi in lo..8usize {
                    assert_eq!(
                        TDataTime::open(k).less_equal(&TDataTime::covering(lo, hi)),
                        k <= lo,
                        "open({k}) vs covering({lo},{hi})"
                    );
                }
            }
        }
    }

    /// The cover round-trips through bounds(), both spellings.
    #[test]
    fn bounds_round_trip() {
        for (lo, hi) in [(3, 3), (3, 9), (0, 0)] {
            assert_eq!(TDataTime::covering(lo, hi).bounds(), Some((lo, hi)));
        }
    }
}

#[cfg(test)]
mod cover_target_arms {
    use super::TDataTime::{self, TimePoint};
    use super::cover_target;
    const MAX: usize = usize::MAX;

    /// The direct arm: an open tail at or below `lo` carries the whole cover.
    #[test]
    fn tail_carries_the_cover() {
        assert_eq!(cover_target([(2, MAX)], 4, 9), Some(TDataTime::Interval(4, 9)));
        assert_eq!(cover_target([(4, MAX)], 4, 9), Some(TDataTime::Interval(4, 9)));
    }

    /// The clamp-cover arm, the generalised waiver: payload below the floor is
    /// uncovered BELOW only, and a batch wholly below degenerates to the old
    /// exact clamp.
    #[test]
    fn clamp_cover_is_the_waiver() {
        assert_eq!(cover_target([(5, MAX)], 3, 9), Some(TDataTime::Interval(5, 9)));
        assert_eq!(cover_target([(7, MAX)], 3, 5), Some(TimePoint(7)));
    }

    /// Islands mint their own point exactly, and never carry a span: a
    /// multi-point cover below the tail clamps PAST the island to the tail.
    #[test]
    fn islands_mint_points_not_spans() {
        assert_eq!(cover_target([(4, 4), (9, MAX)], 4, 4), Some(TimePoint(4)));
        assert_eq!(cover_target([(4, 4), (9, MAX)], 4, 7), Some(TimePoint(9)));
    }

    /// No open element (or nothing at all): skip, never retime silently.
    #[test]
    fn no_open_element_means_none() {
        assert_eq!(cover_target([(4, 4)], 5, 6), None);
        assert_eq!(cover_target(std::iter::empty(), 3, 3), None);
    }

    /// Parity with the exact `emit_from_set` semantics on its whole domain:
    /// open-only sets and single-point targets, gridded. The sweep replaces the
    /// exact form with this one; on this domain nothing may change.
    #[test]
    fn single_point_open_tail_parity_with_the_exact_form() {
        for k in 0..6usize {
            for t in 0..8usize {
                let expect = TimePoint(t.max(k));
                assert_eq!(
                    cover_target([(k, MAX)], t, t),
                    Some(expect),
                    "open({k}), target {t}"
                );
            }
        }
    }
}

/// The part of an owed element the current capabilities can still mint, or
/// `None` when nothing held covers even its top.
///
/// An element reaching below the capability floor is not an INVALID claim, it
/// is an OUT OF RANGE one: everything under the floor was given up in an
/// earlier activation and cannot be emitted whatever the claim says, so the
/// live content of `[lo, hi]` is `[max(lo, floor), hi]`. Clipping to that keeps
/// the claim; the discarded part was never mintable in the first place, so
/// nothing is lost by not claiming it.
///
/// Dropping the whole element instead -- which is what the parenting filter
/// used to do whenever `less_equal` failed -- is unsound in the case that
/// matters. When EVERY element of the owed set is dropped the capability set
/// EMPTIES, and an empty set is a promise the operator is finished. It is not:
/// it keeps computing, and `emit_cover_partitioned` then has no element to mint
/// from and silently discards every later verdict. The future family makes that
/// routine rather than exotic, because `future_owed_hulls` falls back to
/// `lo = 0` whenever an island's downward reach is unboundable -- maximally
/// conservative as a claim, and maximally destructive as a dropped one. It
/// needs no gap in the trace, only an input frontier with no open tail, so that
/// no `open(floor)` element is published alongside to catch the emission.
///
/// Measured on `data/OpenBugs/t11_rand.csv` at 4 workers before this clip,
/// `B(x,y) UNTIL [0,6] A(x,y)` lost a TAIL SUFFIX of its verdicts in 28 of 200
/// runs (from a single time-point up to thirty), and never at 1 worker.
fn clip_to_held(current: &[TDataTime], el: &TDataTime) -> Option<TDataTime> {
    if current.iter().any(|c| c.less_equal(el)) {
        return Some(el.clone());
    }
    // An element with no bounds is `Top`, which the check above already
    // settled for every non-empty `current`.
    let (lo, hi) = el.bounds()?;
    // Only a capability covering the element's TOP can host the clipped claim;
    // among those the one with the lowest floor keeps the most of it. `Top`
    // holds nothing bounded and drops out with `bounds()`.
    let clipped = current
        .iter()
        .filter_map(|c| c.bounds())
        .filter(|(c_lo, c_hi)| *c_hi >= hi && *c_lo <= hi)
        .map(|(c_lo, _)| c_lo)
        .min()
        .map(|c_lo| TDataTime::covering(c_lo, hi));
    if clipped.is_some() {
        return clipped;
    }
    // Last resort: the claim lies ENTIRELY below the held floor, so there is
    // no overlap to clip to and the rule above finds no host. `cover_target`
    // still rescues it, by moving it up to the minimal OPEN element rather than
    // clipping into it. That over-claims -- the result is not a subset of the
    // original -- but it costs nothing, because the floor it moves to is a
    // position the set already holds, and it is the difference between a live
    // capability set and an EMPTY one. Emptying is the failure this whole
    // function exists to prevent, so a redundant claim is the right trade.
    //
    // This is the case the second independent report of this defect was built
    // on: `EVENTUALLY [0,3] B` owed [295,300] against caps [.., Interval(296,
    // MAX)] at the end-of-stream transition, where the island claim is derived
    // from the DATA tail while the time tail has already emptied, putting its
    // `lo` under the forward-only floor already published. Dropped, the set
    // emptied and the satisfaction computed one activation later for [296,299]
    // was discarded; the anti-join above then released the parked alpha at
    // tp 296 as settled and emitted a SPURIOUS verdict.
    //
    // The two rules are complementary and neither subsumes the other: this one
    // only rescues through an OPEN element, while the clip above is the only
    // one that can host a claim under a BOUNDED island.
    cover_target(current.iter().filter_map(|c| c.bounds()), lo, hi)
        .filter(|r| current.iter().any(|c| c.less_equal(r)))
}

#[cfg(test)]
mod clip_to_held_arms {
    use super::TDataTime::{self, TimePoint};
    use super::clip_to_held;
    use timely::order::PartialOrder;
    const MAX: usize = usize::MAX;

    /// An already-parentable element is returned untouched: the clip is a
    /// rescue path, never a rewrite of a claim that was fine.
    #[test]
    fn a_parented_element_is_unchanged() {
        let held = [TDataTime::open(7)];
        for el in [TDataTime::covering(7, 20), TimePoint(9), TDataTime::open(12)] {
            assert_eq!(clip_to_held(&held, &el), Some(el.clone()), "{el:?}");
        }
    }

    /// The defect this exists for: `future_owed_hulls` falls back to `lo = 0`
    /// when an island's downward reach is unboundable. Dropped, that claim
    /// empties the capability set; clipped, it keeps exactly the live part.
    #[test]
    fn the_unboundable_fallback_keeps_its_live_part() {
        let held = [TDataTime::open(278)];
        assert_eq!(
            clip_to_held(&held, &TDataTime::covering(0, 300)),
            Some(TDataTime::covering(278, 300))
        );
    }

    /// Whatever comes back is legal to downgrade to, which is the whole point:
    /// `CapabilitySet::downgrade` PANICS on an element beyond nothing held.
    #[test]
    fn the_clipped_element_is_always_mintable() {
        let held = [
            TDataTime::covering(7, 14),
            TDataTime::open(8),
            TimePoint(3),
        ];
        for lo in 0..12usize {
            for hi in lo..18usize {
                let el = TDataTime::covering(lo, hi);
                if let Some(clipped) = clip_to_held(&held, &el) {
                    assert!(
                        held.iter().any(|c| c.less_equal(&clipped)),
                        "{el:?} clipped to {clipped:?}, beyond nothing in {held:?}"
                    );
                }
            }
        }
    }

    /// The clip never invents coverage: it only ever raises the floor, so the
    /// result stays inside the claim it came from.
    #[test]
    fn the_clip_only_ever_raises_the_floor() {
        let held = [TDataTime::open(9)];
        for lo in 0..9usize {
            let el = TDataTime::covering(lo, 30);
            let (c_lo, c_hi) = clip_to_held(&held, &el).unwrap().bounds().unwrap();
            assert_eq!((c_lo, c_hi), (9, 30), "claim from {lo}");
        }
    }

    /// Lowest floor among the capabilities covering the TOP wins, so the clip
    /// keeps as much of the claim as any single held element can host.
    #[test]
    fn the_widest_host_wins() {
        let held = [TDataTime::open(20), TDataTime::open(11)];
        assert_eq!(
            clip_to_held(&held, &TDataTime::covering(0, 40)),
            Some(TDataTime::covering(11, 40))
        );
    }

    /// Nothing covering the element's top means there is genuinely nothing to
    /// hold: an empty set stays empty, and a bounded cap cannot host a claim
    /// reaching past its own ceiling.
    #[test]
    fn an_unhostable_claim_is_still_dropped() {
        assert_eq!(clip_to_held(&[], &TDataTime::covering(0, 5)), None);
        assert_eq!(
            clip_to_held(&[TDataTime::covering(2, 6)], &TDataTime::covering(0, 40)),
            None
        );
    }

    /// A claim lying ENTIRELY below the held floor has no overlap to clip into,
    /// so the clip rule finds no host and the `cover_target` fallback carries
    /// it. Without the fallback this returns None, and when it is the last
    /// element the capability set EMPTIES -- the failure the whole function
    /// exists to prevent.
    #[test]
    fn a_claim_wholly_below_the_floor_is_still_rescued() {
        let held = [TDataTime::open(8)];
        let rescued = clip_to_held(&held, &TDataTime::covering(0, 5)).expect("must not drop");
        assert!(
            held.iter().any(|c| c.less_equal(&rescued)),
            "{rescued:?} is not mintable from {held:?}"
        );
    }

    /// The two rules are complementary. Only the clip can host under a BOUNDED
    /// island (`cover_target` rescues solely through an open element), and only
    /// the fallback can rescue a claim wholly below the floor.
    #[test]
    fn the_clip_handles_what_cover_target_alone_cannot() {
        let held = [TDataTime::covering(5, 20)];
        assert_eq!(
            clip_to_held(&held, &TDataTime::covering(0, 10)),
            Some(TDataTime::covering(5, 10)),
            "a bounded island must be usable as a host"
        );
        assert_eq!(
            super::cover_target(held.iter().filter_map(|c| c.bounds()), 0, 10),
            None,
            "precondition: cover_target alone drops this, or the test proves nothing"
        );
    }
}

/// Downgrade an owed set to a computed HULL antichain (several islands plus an
/// optional open tail), the multi-island generalisation of `downgrade_owed`.
///
/// Guaranteed elements are CLIPPED to what the current set can still hold (see
/// `clip_to_held`) rather than dropped, so a claim reaching below the
/// capability floor keeps the part of itself that is still live.
pub fn downgrade_owed_hulls(
    caps: &mut timely::dataflow::operators::CapabilitySet<TDataTime>,
    owed: (Vec<TDataTime>, Vec<TDataTime>),
) {
    let (guaranteed, best_effort) = owed;
    let current: Vec<TDataTime> = caps.iter().map(|c| c.time().clone()).collect();
    let mut target: Vec<TDataTime> = guaranteed
        .into_iter()
        .filter_map(|el| {
            let held = clip_to_held(&current, &el);
            // A GUARANTEED element with nothing left to clip to is a LOST
            // claim: any output later computed inside it becomes unmintable.
            // Loud in debug so holes surface.
            debug_assert!(
                held.is_some(),
                "owed element {el:?} has no covering parent in caps {current:?}"
            );
            held
        })
        .collect();
    // Best-effort claims (feedback-input islands) are refinements over the
    // pre-hull mint-at-arrival coverage: a feedback island can legitimately
    // materialise BELOW the capability floor, where its claim has no parent;
    // dropping it silently restores exactly the pre-hull behaviour. These are
    // deliberately NOT clipped: a best-effort claim is the one class that can
    // sit inside a LETPAST cycle, where holding a capability that the pre-hull
    // code would have released risks a deadlock rather than a lost verdict.
    // The guaranteed claims above carry the soundness obligation, and the
    // future family -- which cannot sit on a cycle at all -- emits only those.
    target.extend(
        best_effort
            .into_iter()
            .filter(|el| current.iter().any(|c| c.less_equal(el))),
    );
    caps.downgrade(&target);
}

/// Test and checks builds: every position an operator still holds parked lies
/// under one of its capabilities, so the parked verdict can still go out before
/// the output frontier passes it. `parked` gives each holder (for the message)
/// with one closed span of parked positions; an aggregation calls this right
/// after it published its owed set.
#[cfg(any(test, debug_assertions, feature = "checks"))]
pub fn check_parked_covered<G: fmt::Debug>(
    caps: &timely::dataflow::operators::CapabilitySet<TDataTime>,
    parked: impl IntoIterator<Item = (G, (usize, usize))>,
) {
    let mut covers: Vec<(usize, usize)> = caps.iter().filter_map(|c| c.time().bounds()).collect();
    covers.sort_unstable();
    for (holder, (lo, hi)) in parked {
        // The covers are sorted by their low ends, so one pass carries `x`
        // past every cover that reaches it.
        let mut x = lo;
        for &(cl, ch) in &covers {
            if cl <= x && x <= ch {
                x = ch.saturating_add(1);
            }
        }
        assert!(x > hi, "the verdict of {holder:?} parked at {x} lies under no capability of the operator: {covers:?}");
    }
}

/// Partition a batch by the owed set's elements and mint ONE covering
/// capability per part: the batch-splitting upgrade of the flip's decision 1,
/// required once a set holds several islands, because a batch spanning two
/// islands has no single covering element. Ranges outside every bounded
/// element clamp-cover under the minimal OPEN element as before (the
/// terminal-emission waiver); with no open element those ranges are dropped
/// under a debug assertion, the pre-hull behaviour.
pub fn emit_cover_partitioned(
    caps: &timely::dataflow::operators::CapabilitySet<TDataTime>,
    batch: Vec<(Valuation, Vec<TransmissionRange>)>,
) -> Vec<(
    timely::dataflow::operators::Capability<TDataTime>,
    Vec<(Valuation, Vec<TransmissionRange>)>,
)> {
    let mut elements: Vec<(usize, usize)> =
        caps.iter().filter_map(|c| c.time().bounds()).collect();
    elements.sort_unstable();
    // one bucket per element, plus the waiver bucket (index = elements.len())
    let mut buckets: Vec<Vec<(Valuation, Vec<TransmissionRange>)>> =
        vec![Vec::new(); elements.len() + 1];
    let mut spans: Vec<Option<(usize, usize)>> = vec![None; elements.len() + 1];
    for (val, ranges) in batch {
        let mut per: Vec<Vec<TransmissionRange>> = vec![Vec::new(); elements.len() + 1];
        for r in ranges {
            let (mut lo, hi) = (r.start(), r.end());
            while lo <= hi {
                let ix = elements
                    .iter()
                    .position(|(el, eh)| *el <= lo && lo <= *eh)
                    .unwrap_or(elements.len());
                let cut = if ix < elements.len() {
                    elements[ix].1.min(hi)
                } else {
                    // run to the next element's start, or to the end
                    elements
                        .iter()
                        .filter(|(el, _)| *el > lo)
                        .map(|(el, _)| *el - 1)
                        .min()
                        .unwrap_or(hi)
                        .min(hi)
                };
                per[ix].push(if lo == cut {
                    TransmissionRange::Single(lo)
                } else {
                    TransmissionRange::Multiple(lo, cut)
                });
                spans[ix] = Some(match spans[ix] {
                    None => (lo, cut),
                    Some((a, b)) => (a.min(lo), b.max(cut)),
                });
                if cut == hi {
                    break;
                }
                lo = cut + 1;
            }
        }
        for (ix, rs) in per.into_iter().enumerate() {
            if !rs.is_empty() {
                buckets[ix].push((val.clone(), rs));
            }
        }
    }
    let mut out = Vec::new();
    for (ix, bucket) in buckets.into_iter().enumerate() {
        if bucket.is_empty() {
            continue;
        }
        let (lo, hi) = spans[ix].unwrap();
        let cap = if ix < elements.len() {
            caps.try_delayed(&TDataTime::covering(lo, hi))
        } else {
            // THE WAIVER BUCKET IS THE SILENT LOSS PATH. A position lands here
            // when NO held capability covers it, and `cover_target` then mints
            // it under the floor instead -- relabelling it upward. That keeps
            // the verdict but detaches the batch time from the positions inside
            // it, which is what makes a downstream `By(1)` consumer derive an
            // illegal time, and it is invisible to every other check: the
            // assert below only fires when even the relabelling fails.
            //
            // Under a CORRECT owed set nothing reaches here, so this is the
            // detector for "the published floor outran the emission". It is an
            // env-gated print rather than a debug_assert because HEAD relies on
            // this path today; the fix that removes that reliance is verified by
            // requiring this to stay silent.
            if std::env::var_os("TIMELYMON_COVERPROBE").is_some() {
                eprintln!(
                    "[WAIVER] uncovered span [{lo},{hi}] caps={:?}",
                    caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
                );
            }
            // waiver bucket: clamp-cover under the minimal open element
            cover_target(
                caps.iter().filter_map(|c| c.time().bounds()),
                lo,
                hi,
            )
            .and_then(|t| caps.try_delayed(&t))
        };
        if let Some(cap) = cap {
            out.push((cap, bucket));
        } else {
            if std::env::var_os("TIMELYMON_COVERPROBE").is_some() {
                eprintln!("[DROPPED] span [{lo},{hi}] caps={:?}",
                    caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>());
            }
            debug_assert!(
                false,
                "partitioned emission with no mintable cover for [{lo},{hi}]: caps={:?} bucket_tps={:?}",
                caps.iter().map(|c| c.time()).collect::<Vec<_>>(),
                bucket.iter().map(|(_, rs)| rs.iter().map(|r| (r.start(), r.end())).collect::<Vec<_>>()).collect::<Vec<_>>()
            );
        }
    }
    out
}

/// Readers the progress views replaced, frozen: the oracles of their tests.
#[cfg(test)]
pub(crate) mod legacy {
    use super::{FrontierScalar, TDataTime};

    /// The settled prefix implied by a set of input frontiers: every
    /// time-point strictly below this is settled on ALL of them (`Top`
    /// ignored). `SettledView::floor` replaced it, at the notification clamps
    /// (`min(notified, floor)`: a notification at `tp` is a claim about `tp`
    /// alone, so a frontier of `{TimePoint(3), TimePoint(7)}` delivers 5
    /// while 3 is still live) and at the LETPAST floors.
    pub(crate) fn settled_floor<'a, I>(frontiers: I) -> Option<usize>
    where
        I: IntoIterator<Item = timely::progress::frontier::AntichainRef<'a, TDataTime>>,
    {
        frontiers.into_iter().filter_map(|f| f.floor_tp()).min()
    }
}
