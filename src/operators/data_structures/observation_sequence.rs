#![allow(dead_code)]
use crate::building_blocks::fast_hash::FastMap;
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::core::gallop::prefix_end;
use crate::core::run::{Run, RunSet};
use crate::progress::time_message::TimeMessage;
use crate::progress::trace_domain::TraceDomain;
use crate::timeunits::TimeInterval;
use std::borrow::Cow;
use crate::operators::data_structures::observation_sequence::InfinityIntervals::{
    InfInterval, Interval, Literal,
};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Empty;
#[cfg(test)]
use std::collections::HashSet;

pub fn compare(interval: &InfinityIntervals, time_point: usize) -> i8 {
    match interval {
        Literal(a, _) => {
            if time_point < *a {
                -1
            } else if time_point > *a {
                1
            } else {
                0
            }
        }
        Interval(a, b, _, _) => {
            if time_point < *a {
                -1
            } else if time_point > *b {
                1
            } else {
                0
            }
        }
        InfInterval(a, _) => {
            if time_point < *a {
                -1
            } else {
                0
            }
        }
    }
}

pub fn compare_ts(interval: &InfinityIntervals, time_stamp: usize) -> i8 {
    match interval {
        Literal(_, a) => {
            if time_stamp < *a {
                -1
            } else if time_stamp > *a {
                1
            } else {
                0
            }
        }
        Interval(_, _, a, b) => {
            if time_stamp < *a {
                -1
            } else if time_stamp > *b {
                1
            } else {
                0
            }
        }
        InfInterval(_, a) => {
            if time_stamp < *a {
                -1
            } else {
                0
            }
        }
    }
}

pub fn inside_tp(interval: &InfinityIntervals, time_point: usize) -> bool {
    match interval {
        Literal(a, _) => *a == time_point,
        Interval(a, b, _, _) => time_point >= *a && time_point <= *b,
        InfInterval(a, _) => time_point >= *a,
    }
}

pub fn inside_ts(interval: &InfinityIntervals, time_stamp: usize) -> bool {
    match interval {
        Literal(_, a) => *a == time_stamp,
        Interval(_, _, a, b) => time_stamp >= *a && time_stamp <= *b,
        InfInterval(_, a) => time_stamp >= *a,
    }
}

fn search_lower_bound(tmp: &Vec<InfinityIntervals>, k: usize, lower_ts: usize) -> Option<usize> {
    // `k` is the binary-search landing/insertion point: every segment before it
    // is strictly below `lower_ts`. Scan forward for the first resolved Literal
    // with ts >= `lower_ts` (the successor when `lower_ts` itself is a ts-hole,
    // symmetric to the upper bound's predecessor fallback). The old `k == 0` arm
    // demanded an exact-ts Literal at index 0 and returned None otherwise, which
    // dropped the successor whenever the landing point was 0 (leading unresolved
    // gap, or query below the first resolved ts).
    for i in k..tmp.len() {
        if compare_ts(&tmp[i], lower_ts) <= 0 {
            if let Literal(_, tmp_ts) = tmp[i] {
                if tmp_ts >= lower_ts {
                    return Some(i);
                }
            }
        } else {
            break;
        }
    }
    None
}

fn search_upper_bound(tmp: &Vec<InfinityIntervals>, k: usize, lower_ts: usize) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    for i in 0..k + 1 {
        if compare_ts(&tmp[i], lower_ts) >= 0 {
            if let Literal(_, tmp_ts) = tmp[i] {
                if tmp_ts >= lower_ts {
                    last_literal_set = true;
                    last_literal = i;
                    break;
                }
            }
        } else {
            break;
        }
    }

    if last_literal_set {
        Some(last_literal)
    } else {
        None
    }
}

fn search_lowest_past(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    return if k > 0 {
        // k+2+1: 2 because for index k we want to search from index k+1 but the loop condition is "<", add 1 to match len (highest_index+1)
        let range = if k + 3 < tmp.len() {
            (0..k + 2).rev()
        } else {
            (0..k + 1).rev()
        };
        for i in range {
            if compare_ts(&tmp[i], lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = tmp[i] {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        match tmp[0] {
            Literal(tp, ts) => {
                // S2: at the stream start (tp 0) the sole candidate must also lie
                // within the window's UPPER bound. The k>0 arm and the future dual
                // both guard `ts <= upper_ts`; this arm historically checked only
                // the lower bound (`compare_ts(.., lower_ts) <= 0` == ts >= lower_ts),
                // so a literal ABOVE the window was returned as a false satisfaction.
                if tp == 0 && upper_ts < ts {
                    return None;
                }
                if compare_ts(&tmp[0], lower_ts) <= 0 {
                    Some(0)
                } else {
                    None
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

fn search_lowest_future(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
    cleaned_up: bool,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    return if k > 0 {
        // k+2+1: 2 because for index k we want to search from index k+1 but the loop condition is "<", add 1 to match len (highest_index+1)
        let range = if k + 3 < tmp.len() {
            (0..k + 2).rev()
        } else {
            (0..k + 1).rev()
        };
        for i in range {
            if compare_ts(&tmp[i], lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = tmp[i] {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        // if self.cleaned_up, value has to be exact, cannot default to zero,
        // preventing future operators to incorrectly assume that the sequence starts there
        match tmp[0] {
            Literal(tp, ts) => {
                if tp == 0 && upper_ts < ts {
                    return None;
                }
                let comp = compare_ts(&tmp[0], lower_ts);
                if cleaned_up {
                    if comp == 0 {
                        Some(0)
                    } else {
                        None
                    }
                } else {
                    if comp <= 0 {
                        Some(0)
                    } else {
                        None
                    }
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

fn search_highest(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    // if the index is the last element go left to find a literal as an upper bound
    if tmp.len() == k + 1 {
        for i in (0..k + 1).rev() {
            if compare_ts(&tmp[i], upper_ts) >= 0 {
                if let Literal(_, return_ts) = tmp[i] {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                        break;
                    }
                }
            } else {
                break;
            }
        }
    } else {
        // If k is not a literal then there is one literal to the right of k > 0
        let range = if k > 0 {
            k - 1..tmp.len()
        } else {
            k..tmp.len()
        };
        for i in range {
            if compare_ts(&tmp[i], upper_ts) >= 0 {
                if let Literal(_, return_ts) = tmp[i] {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }
    }

    if last_literal_set {
        Some(last_literal)
    } else {
        None
    }
}

/*
Assumptions:
    1. tmp is guaranteed to be not empty
    2. k is non-negative
    3. each tp is in tmp
 */
pub fn binary_search_tp(tmp: &Vec<InfinityIntervals>, k: usize) -> usize {
    let mut start = 0i64;
    // Safe form (mirrors satisfaction_sequence/shared_functions.rs): empty
    // input yields -1 instead of a usize underflow. Production callers
    // guarantee non-empty input (chunks are never empty; the flat store keeps
    // a trailing InfInterval sentinel).
    let mut end = tmp.len() as i64 - 1;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    // saturating: total on the (invariant-impossible) empty input — the miss
    // fallback is the last index, 0 when there is none.
    return tmp.len().saturating_sub(1);
}

pub fn find_index_tp(tmp: &Vec<InfinityIntervals>, k: usize) -> usize {
    let mut start = 0i64;
    // Safe form: empty input yields -1, loop is skipped, miss return is the
    // insertion point 0 — no usize underflow (debug panic) on the way there.
    let mut end = tmp.len() as i64 - 1;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return (end + 1) as usize;
}

pub fn find_index_tp_with_upper(tmp: &Vec<InfinityIntervals>, upper: usize, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = upper as i64;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return (end + 1) as usize;
}

/// The miss return `end + 1` is always in bounds on a valid store: the trailing
/// InfInterval sentinel matches every ts at or above its start
/// (compare_ts == 0), so a probe can never walk past the last index (S20).
fn find_index_ts(tmp: &Vec<InfinityIntervals>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    // Safe form: empty input yields -1 -> Some(0) instead of a usize underflow.
    let mut end = tmp.len() as i64 - 1;
    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 {
            return None;
        }

        let comp = compare_ts(&tmp[mid as usize], k);
        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

#[cfg(test)]
mod empty_input_search_tests {
    use super::*;

    // S17 regression: `(len - 1) as i64` underflowed on empty inputs (debug
    // panic; release only worked via wraparound to -1). The searches are now
    // total on empty inputs.
    #[test]
    fn find_index_tp_on_empty_returns_insertion_point_zero() {
        let empty: Vec<InfinityIntervals> = vec![];
        assert_eq!(find_index_tp(&empty, 0), 0);
        assert_eq!(find_index_tp(&empty, 17), 0);
    }

    #[test]
    fn binary_search_tp_on_empty_returns_zero() {
        let empty: Vec<InfinityIntervals> = vec![];
        assert_eq!(binary_search_tp(&empty, 0), 0);
        assert_eq!(binary_search_tp(&empty, 17), 0);
    }

    // S2 regression: the k==0 Literal arm of search_lowest_past checked only the
    // LOWER bound (compare_ts(.., lower_ts) <= 0 == ts >= lower_ts), so a
    // stream-start (tp 0) literal ABOVE the window's upper bound was returned as
    // a false satisfaction Some(0). It must return None, matching the k>0 arm
    // (ts >= lower_ts && ts <= upper_ts) and the future dual.
    #[test]
    fn search_lowest_past_k0_rejects_literal_above_upper_bound() {
        // sole observation tp 0 / ts 10, window [0,5]: 10 > 5 -> no satisfaction
        assert_eq!(search_lowest_past(&vec![Literal(0, 10)], 0, 0, 5), None);
        // inside the window is still found
        assert_eq!(search_lowest_past(&vec![Literal(0, 3)], 0, 0, 5), Some(0));
        // below the window is still rejected (unchanged lower-bound behavior)
        assert_eq!(search_lowest_past(&vec![Literal(0, 3)], 0, 5, 10), None);
    }

    #[test]
    fn search_lowest_past_g_k0_rejects_literal_above_upper_bound() {
        let above = vec![vec![Literal(0, 10)]];
        assert_eq!(search_lowest_past_g(&GlobalView::new(&above), 0, 0, 5), None);
        let inside = vec![vec![Literal(0, 3)]];
        assert_eq!(search_lowest_past_g(&GlobalView::new(&inside), 0, 0, 5), Some(0));
    }

    #[test]
    fn find_index_ts_on_empty_returns_insertion_point_zero() {
        let empty: Vec<InfinityIntervals> = vec![];
        assert_eq!(find_index_ts(&empty, 0), Some(0));
        assert_eq!(find_index_ts(&empty, 17), Some(0));
    }

    #[test]
    fn find_index_ts_g_on_empty_view_returns_insertion_point_zero() {
        let chunks: Vec<Vec<InfinityIntervals>> = vec![];
        let view = GlobalView::new(&chunks);
        assert_eq!(find_index_ts_g(&view, 0), Some(0));
        assert_eq!(find_index_ts_g(&view, 17), Some(0));
    }

    /// Traces of more time points than an i64 counts, as `--tp-eq-ts` names
    /// every time point up to the one a fact names: the search lands on the
    /// timestamp's own segment, or, at the lowest named time point, on the
    /// unknown stretch below it, whose timestamps reach it too; the lower
    /// bound is the timestamp, and a window of timestamps inside the trace
    /// spans its own time points, past and future alike. Above the highest
    /// named time point, up to the largest usize, there is no lower bound. In
    /// i64 the search overflowed on the first three and gave up at 0, and the
    /// lower bound walked every time point from there; the last two have one
    /// segment more than a usize counts, and their window searches stepped
    /// past the largest usize.
    #[test]
    fn a_search_over_a_trace_beyond_an_i64_lands_on_its_timestamp() {
        let top = usize::MAX - 1;
        for (lo, hi) in [(i64::MAX as usize - 1, top), (1 << 63, top), (1 << 62, top), (0, 1 << 62), (1, top), (0, top)] {
            let view = TraceView::new(Some((lo, hi)), 0);
            let below = usize::from(lo > 0);
            for ts in [lo, lo + 1, lo + (hi - lo) / 2, hi - 3, hi - 1, hi] {
                let at = || format!("trace {lo}..={hi}, timestamp {ts}");
                let own = below + ts - lo;
                let found = find_index_ts_g(&view, ts);
                assert!(found == Some(own) || (below == 1 && ts == lo && found == Some(0)), "{}: {found:?}", at());
                assert_eq!(lower_bound_on(&view, ts), InfinityIntervalsReturn::Literal(ts), "{}", at());
                for from in [ts, lo.max(ts.saturating_sub(2))] {
                    let want = if from == ts {
                        InfinityIntervalsReturn::Literal(ts)
                    } else {
                        InfinityIntervalsReturn::Interval(from, ts)
                    };
                    for is_past in [true, false] {
                        assert_eq!(ts_exact_on(&view, from, ts, is_past, false), want, "{}, from {from}, past {is_past}", at());
                    }
                }
            }
            for ts in [hi + 1, usize::MAX] {
                assert_eq!(lower_bound_on(&view, ts), InfinityIntervalsReturn::Empty, "trace {lo}..={hi}, timestamp {ts}");
            }
        }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum InfinityIntervals {
    Literal(usize, usize),
    Interval(usize, usize, usize, usize),
    InfInterval(usize, usize),
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum InfinityIntervalsReturn {
    Literal(usize),
    Interval(usize, usize),
    Empty,
}

pub trait TimeSeq {
    fn init() -> Self;
    fn insert(self: &mut Self, time_point: usize, time_stamp: usize);
    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervalsReturn;
    fn new_associated_interval_tp(&mut self, time_point: usize) -> Option<(usize, usize)>;
    fn associated_interval_ts_exact(
        &mut self,
        lower_ts: usize,
        upper_ts: usize,
        direction: TimeMode,
    ) -> InfinityIntervalsReturn;
    fn associated_lower_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn;
    fn associated_upper_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn;
    fn range_query(&mut self, low: usize, up: usize) -> Vec<InfinityIntervals>;
    fn clean_up_tp(&mut self, frontier_tp: usize);
    fn clean_up_ts(&mut self, frontier_tp: usize);
}

pub enum TimeMode {
    Future,
    Past,
}

/// The timestamps the window `interval` of a beta reads, as offsets from the
/// timestamp of its time point (`ObservationSequence::window_piece_end`):
/// that timestamp, and that timestamp plus a and plus b (`Past`) or less a
/// and less b (`Future`). A window without an end reads a alone.
pub(crate) fn window_offsets(interval: TimeInterval, mode: TimeMode) -> [isize; 3] {
    let (a, b) = (interval.get_start() as isize, interval.get_raw_end() as isize);
    match mode {
        TimeMode::Past => [0, a, b],
        TimeMode::Future => [0, -a, -b],
    }
}

/// The widest `range_query` under the identities, which answer it with one
/// segment per time point; its only caller under them asks for one.
const RANGE_QUERY_SPAN: usize = 1 << 16;

/// Maximum number of segments per inner chunk. Deliberately tiny in test builds so
/// chunk splits, whole-chunk drops and chunk-boundary searches are exercised
/// constantly by the existing unit tests and by the differential fuzz.
#[cfg(not(test))]
const MAX_CHUNK: usize = 256;
#[cfg(test)]
const MAX_CHUNK: usize = 4;

#[inline]
fn seg_start_tp(seg: &InfinityIntervals) -> usize {
    match seg {
        Literal(a, _) => *a,
        Interval(a, _, _, _) => *a,
        InfInterval(a, _) => *a,
    }
}

/// Chunk summary used for the first level of the two-level binary search: the start
/// tp of the chunk's first segment. Both the tp and the ts columns are monotone
/// across chunks, so first-segment summaries are enough to steer searches.
#[inline]
fn chunk_start_tp(chunk: &Vec<InfinityIntervals>) -> usize {
    seg_start_tp(&chunk[0])
}

/// Chunked segment store. Invariants:
///  - every inner chunk is non-empty and holds at most `max_chunk` segments
///    (a chunk that overflows on insert is split into two halves);
///  - concatenating the chunks yields exactly the flat sequence the old
///    `observations: Vec<InfinityIntervals>` held: sorted, disjoint,
///    tp-contiguous segments, both columns monotone, trailing `InfInterval`
///    sentinel (which therefore always lives in the last chunk);
///  - chunk boundaries carry no semantics whatsoever.
pub struct ObservationSequence {
    chunks: Vec<Vec<InfinityIntervals>>,
    cleaned_up: bool,
    // all tps < cleaned_below are cleaned up; received-tp membership is DERIVED from
    // the segment store: a tp >= cleaned_below is received iff its covering segment
    // is that tp's Literal (inserts always materialize Literal(tp); cleanups only
    // drop whole leading segments; segments never merge). The duplicate check in
    // `insert` reads membership there; `known` below holds the same set as runs
    // and is kept in step with the segments.
    cleaned_below: usize,
    // The time points that hold their own `Literal` segment, as runs: the
    // received time points from `cleaned_below` on. Between two of its runs
    // lies a gap segment, so a run of it is an unbroken run of `Literal`
    // segments, one per time point, and a search over such a run reaches its
    // end by arithmetic. Kept by `insert` and the clean-ups; the identities
    // leave it empty.
    known: RunSet,
    max_chunk: usize,
    // How a timestamp is looked up (see `TimestampLookup`). Under both
    // identities the store stays empty and every query is answered in closed
    // form; only `cleaned_up` and `cleaned_below` are kept, because pruning
    // stays observable (the future searches), plus `trace`.
    lookup: TimestampLookup,
    // Under the identities: the time points the time messages named. Under
    // `Identity` the lookups do not read it: which time points belong to the
    // trace is a question of the input, not of timestamps, and the operator
    // reads it where a verdict could fall outside the trace (`trace_domain`).
    // `highest_resolved_tp` answers its highest instead of an unbounded tp:
    // its callers bound a range end by it and add one, and
    // `time_domain_ceiling` closes the time domain there, at the highest time
    // point the input names, the end of the trace. Under `IdentityInTrace`
    // it is the domain of the timestamps (`TraceView`).
    trace: TraceDomain,
    // ---- query caches --------------------------------------------------------
    // Everything below is DERIVED from `chunks`/`cleaned_up` and is thrown away by
    // `touch()`, which every mutating path calls. Between two mutations the store
    // is immutable, and the operators' time-event sweeps ask the same few queries
    // once per satisfaction entry per key (keys x entries times), so a hit replaces
    // an offsets rebuild plus two binary searches and their scans with one lookup.
    //
    // Cached `GlobalView` offsets: valid iff `view_valid`.
    view_starts: Vec<usize>,
    view_total: usize,
    view_valid: bool,
    // Memo of the timestamp-directed queries, keyed by their exact arguments.
    ts_memo: FastMap<TsQuery, InfinityIntervalsReturn>,
    // Memo of `locate_bin` (the tp-directed lookups), keyed by tp.
    tp_memo: FastMap<usize, Pos>,
}

/// Key of a memoised timestamp-directed query (`ObservationSequence::ts_memo`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum TsQuery {
    /// `associated_interval_ts_exact(lower_ts, upper_ts, direction)`; the bool is
    /// `direction == Past`.
    Exact(usize, usize, bool),
    /// `associated_lower_bound_ts(ts)`
    Lower(usize),
    /// `associated_upper_bound_ts(ts)`
    Upper(usize),
}

/// How an operator looks up the timestamp of a time point.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TimestampLookup {
    /// Without `--tp-eq-ts`: the timestamps the time messages carry, kept in
    /// the store.
    #[default]
    Given,
    /// Under `--tp-eq-ts`: every time point's timestamp is its number, known
    /// before any time message names it.
    Identity,
    /// Under `--tp-eq-ts`: every time point of the trace has its number as its
    /// timestamp, and only those have one, as far as the time messages have
    /// named them. It answers as the store that one message per time point
    /// would fill (`TraceView`), whatever ranges the messages carry.
    IdentityInTrace,
}

impl TimestampLookup {
    /// The lookup of a run: `Identity` under `--tp-eq-ts`, else `Given`.
    pub fn for_run(tp_eq_ts: bool) -> Self {
        if tp_eq_ts {
            TimestampLookup::Identity
        } else {
            TimestampLookup::Given
        }
    }

    /// The lookup for an operator that knows a timestamp only once a time
    /// message names its time point: `Identity` becomes `IdentityInTrace`.
    pub fn in_trace(self) -> Self {
        match self {
            TimestampLookup::Identity => TimestampLookup::IdentityInTrace,
            other => other,
        }
    }

    /// Whether the run is under `--tp-eq-ts`.
    pub fn tp_eq_ts(self) -> bool {
        self != TimestampLookup::Given
    }
}

/// A run of time points that every timestamp query answers alike (`Same`), or
/// answers by the time point's own number (`Identity`): the timestamp of a
/// time point (`associated_interval_tp`, `new_associated_interval_tp`) and
/// the bounds its segment gives (`interval_at`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TimestampSpan {
    pub(crate) tps: Run,
    pub(crate) shape: SpanShape,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SpanShape {
    /// Every time point of the span gets the same answers.
    Same,
    /// Every time point's timestamp is its own number.
    Identity,
}

/// The spans that cover a range of time points, ascending
/// (`ObservationSequence::timestamp_spans`).
pub(crate) struct TimestampSpans<'a> {
    seq: &'a mut ObservationSequence,
    next: Option<usize>,
    hi: usize,
}

impl Iterator for TimestampSpans<'_> {
    type Item = TimestampSpan;

    fn next(&mut self) -> Option<TimestampSpan> {
        let from = self.next?;
        let span = self.seq.timestamp_span(from, self.hi);
        self.next = (span.tps.hi < self.hi).then(|| span.tps.hi + 1);
        Some(span)
    }
}

/// A sequence of segments read by global index: the store's chunks
/// (`GlobalView`) or the closed form of `IdentityInTrace` (`TraceView`). The
/// timestamp-directed queries run on either.
trait SegmentView {
    fn len(&self) -> usize;
    fn seg(&self, gi: usize) -> InfinityIntervals;

    /// The number of leading segments that satisfy `pred`, which holds on a
    /// prefix of them (as `slice::partition_point`).
    fn partition_point(&self, pred: impl Fn(&InfinityIntervals) -> bool) -> usize {
        let (mut lo, mut hi) = (0, self.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if pred(&self.seg(mid)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }
}

/// `IdentityInTrace` in closed form: the segments of the store fed
/// `insert(t, t)` for every time point `t` the time messages named, one at a
/// time. Before anything is named it is the sentinel `InfInterval(0, 0)`
/// alone. Afterwards: the unknown stretch from 0 to below the lowest named
/// time point, as long as no clean-up has passed it; one `Literal(t, t)` for
/// every named time point from `cleaned_below` on (a clean-up drops the ones
/// below, and the store refuses a time point below it later); the sentinel
/// above the highest. Its size does not grow with the number of time points.
#[derive(Clone, Copy, Debug)]
struct TraceView {
    /// The lowest and the highest named time point.
    bounds: Option<(usize, usize)>,
    cleaned_below: usize,
}

impl TraceView {
    fn new(bounds: Option<(usize, usize)>, cleaned_below: usize) -> Self {
        debug_assert!(
            bounds.map_or(cleaned_below == 0, |(_, hi)| cleaned_below <= hi + 1),
            "cleaned below {cleaned_below} of the trace {bounds:?}"
        );
        TraceView { bounds, cleaned_below }
    }

    /// The lowest named time point while the unknown stretch below it leads.
    fn below(&self) -> Option<usize> {
        self.bounds.map(|(lo, _)| lo).filter(|lo| *lo > 0 && self.cleaned_below == 0)
    }

    /// The first `Literal` and how many there are.
    fn literals(&self) -> (usize, usize) {
        match self.bounds {
            None => (0, 0),
            Some((lo, hi)) => {
                let first = lo.max(self.cleaned_below);
                (first, (hi + 1).saturating_sub(first))
            }
        }
    }

    /// The highest time point with a `Literal`.
    fn highest_literal(&self) -> Option<usize> {
        let (first, count) = self.literals();
        (count > 0).then(|| first + count - 1)
    }

    /// The index of the segment containing `tp`, or of the first one above it.
    fn locate_find(&self, tp: usize) -> usize {
        let Some((_, hi)) = self.bounds else {
            return 0;
        };
        if self.below().is_some_and(|lo| tp < lo) {
            return 0;
        }
        let base = usize::from(self.below().is_some());
        let (first, count) = self.literals();
        if tp < first {
            base
        } else if tp <= hi {
            base + (tp - first)
        } else {
            base + count
        }
    }

    /// The last time point of the span that holds `tp`, and its shape: the
    /// time points below the first `Literal` answer alike (the unknown
    /// stretch while it leads, else nothing), the `Literal`s answer by their
    /// number, and the time points above the highest answer alike.
    fn span_end(&self, tp: usize) -> (usize, SpanShape) {
        let Some((_, hi)) = self.bounds else {
            return (usize::MAX, SpanShape::Same);
        };
        let (first, count) = self.literals();
        if tp < first {
            (first - 1, SpanShape::Same)
        } else if count > 0 && tp <= hi {
            (hi, SpanShape::Identity)
        } else {
            (usize::MAX, SpanShape::Same)
        }
    }

    /// The index of the segment containing `tp`, or of the last one when none
    /// does.
    fn locate_bin(&self, tp: usize) -> usize {
        let contained = self.bounds.is_none() || self.below().is_some() || tp >= self.literals().0;
        if contained {
            self.locate_find(tp)
        } else {
            self.len() - 1
        }
    }
}

impl SegmentView for TraceView {
    /// Saturating: a trace from 0 or 1 to the time point below the largest
    /// usize has one segment more than a usize counts, and its sentinel sits
    /// at index usize::MAX, past the count. A search for a timestamp above
    /// every time point lands there and `seg` answers it; a scan bounded by
    /// the count stops below it, where it holds no `Literal` a scan looks for.
    fn len(&self) -> usize {
        match self.bounds {
            None => 1,
            Some(_) => usize::from(self.below().is_some()).saturating_add(self.literals().1).saturating_add(1),
        }
    }

    fn seg(&self, gi: usize) -> InfinityIntervals {
        debug_assert!(gi < self.len() || gi == usize::MAX && self.len() == usize::MAX, "segment {gi} of {self:?}");
        let Some((_, hi)) = self.bounds else {
            return InfInterval(0, 0);
        };
        let mut i = gi;
        if let Some(lo) = self.below() {
            if i == 0 {
                return Interval(0, lo - 1, 0, lo);
            }
            i -= 1;
        }
        let (first, count) = self.literals();
        if i < count {
            Literal(first + i, first + i)
        } else {
            InfInterval(hi + 1, hi)
        }
    }
}

impl ObservationSequence {
    /// A sequence that looks timestamps up by `lookup`.
    pub fn new(lookup: TimestampLookup) -> Self {
        let mut seq = Self::init();
        seq.lookup = lookup;
        seq
    }

    /// The tp = ts sequence: nothing is stored, `insert` only names its time
    /// point in the trace domain, and every time point has its number as its
    /// timestamp.
    pub fn init_identity() -> Self {
        Self::new(TimestampLookup::Identity)
    }

    pub fn lookup(&self) -> TimestampLookup {
        self.lookup
    }

    /// The time points of `m` have their timestamps: the store records the
    /// one it carries, the identities name them in their trace domain.
    pub fn name(&mut self, m: &TimeMessage) {
        if self.lookup == TimestampLookup::Given {
            debug_assert_eq!(m.lo, m.hi, "the store takes one time point per message");
            self.insert(m.lo, m.ts);
        } else {
            debug_assert_eq!(m.ts, m.lo, "tp = ts sequence fed a tp != ts");
            self.trace.name_range(m.lo, m.hi);
        }
    }

    /// The time points the time messages named, when timestamps are answered
    /// by the identity everywhere; `None` for the sequences that answer for
    /// the time points they hold a timestamp for.
    pub(crate) fn trace_domain(&self) -> Option<&TraceDomain> {
        (self.lookup == TimestampLookup::Identity).then_some(&self.trace)
    }

    /// The closed form of `IdentityInTrace`.
    fn trace_view(&self) -> TraceView {
        TraceView::new(self.trace.bounds(), self.cleaned_below)
    }

    /// Closed forms of the queries on the store {Literal(t, t) | t >= cleaned_below}.
    fn identity_tp(&self, tp: usize) -> InfinityIntervalsReturn {
        if tp < self.cleaned_below {
            Empty
        } else {
            InfinityIntervalsReturn::Literal(tp)
        }
    }

    fn identity_segment(&self, tp: usize) -> InfinityIntervals {
        let t = tp.max(self.cleaned_below);
        Literal(t, t)
    }

    /// `associated_interval_ts_exact` on that store, reduced from the searches
    /// it runs (`find_index_ts_g`, `search_lowest_past_g` /
    /// `search_lowest_future_g`, `search_highest_g`), degenerate queries included.
    fn identity_ts_exact(
        &self,
        lower_ts: usize,
        upper_ts: usize,
        direction: TimeMode,
    ) -> InfinityIntervalsReturn {
        let c = self.cleaned_below;
        let lower = if lower_ts > c {
            (lower_ts <= upper_ts).then_some(lower_ts)
        } else if matches!(direction, TimeMode::Future) && self.cleaned_up {
            // past a clean-up a future window's start must match exactly; the
            // first survivor of the pruned prefix is not one
            (lower_ts == c).then_some(c)
        } else {
            Some(c)
        };
        let upper = (upper_ts >= c && upper_ts >= lower_ts).then_some(upper_ts);
        match (lower, upper) {
            (Some(l), Some(u)) if l != u => InfinityIntervalsReturn::Interval(l, u),
            (Some(t), _) | (None, Some(t)) => InfinityIntervalsReturn::Literal(t),
            (None, None) => Empty,
        }
    }
}

impl ObservationSequence {
    /// The spans that cover `lo..=hi`, ascending; none for `lo > hi`.
    pub(crate) fn timestamp_spans(&mut self, lo: usize, hi: usize) -> TimestampSpans<'_> {
        TimestampSpans { seq: self, next: (lo <= hi).then_some(lo), hi }
    }

    /// The span that holds `from`, cut to `[from, hi]` (`from <= hi`).
    ///
    /// Under the store a span is one segment, or an unbroken run of known time
    /// points with equal timestamps: spans are cut by the kind of segment that
    /// holds the time points, never by timestamps alone, so a time point
    /// without a timestamp between two with equal ones is a span of its own.
    /// The run of equal timestamps is found by a galloping search, which
    /// assumes that timestamps do not decrease along the time points; on a
    /// store that took a decreasing timestamp a span may join known time
    /// points whose timestamps differ. Under the identities there are at most
    /// three spans: below the kept history or the trace, by number, above the
    /// trace.
    pub(crate) fn timestamp_span(&mut self, from: usize, hi: usize) -> TimestampSpan {
        debug_assert!(from <= hi, "a span from {from} to {hi}");
        let (last, shape) = match self.lookup {
            TimestampLookup::Identity => match self.cleaned_below.checked_sub(1) {
                // below the kept history nothing has a timestamp
                Some(below) if from <= below => (below, SpanShape::Same),
                _ => (usize::MAX, SpanShape::Identity),
            },
            TimestampLookup::IdentityInTrace => self.trace_view().span_end(from),
            TimestampLookup::Given => (self.stored_span_end(from), SpanShape::Same),
        };
        let span = TimestampSpan { tps: Run::new(from, last.min(hi)), shape };
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check_span(&span);
        span
    }

    /// The last time point of `[from, to]` (`from <= to`) whose beta gets the
    /// answers of the beta at `from` in their form, for a per-point rule that
    /// reads the timestamp `ts(t)` of its beta `t` and asks the timestamp
    /// queries about the timestamps `ts(t) + offset`, one for each of
    /// `offsets`; under the identities these are the timestamps of the time
    /// points `t + offset`. Inside a span whose time points all get the same
    /// answers every beta reads one timestamp, so the piece is the timestamp
    /// span that holds `from`. In a span answered by number it is the piece
    /// of that span that holds `from`, which ends before the first time point
    /// above `from` whose queries come within two time points of a place
    /// where the identities change how they answer
    /// ([`Self::identity_edges`]). Inside the piece the time points that the
    /// interval reaches from each beta move with the betas alike, so a
    /// predicate that is monotone in that form holds on a prefix of it. A
    /// rule that reads the timestamp of a neighbouring time point, as
    /// PREVIOUS reads its successor's, does not fit: the last beta of a span
    /// reads that timestamp in the next span ([`Self::neighbour_piece_end`]).
    pub(crate) fn window_piece_end(&mut self, from: usize, to: usize, offsets: &[isize]) -> usize {
        let span = self.timestamp_span(from, to);
        if span.shape == SpanShape::Same {
            return span.tps.hi;
        }
        let mut end = span.tps.hi;
        for edge in self.identity_edges() {
            for &offset in offsets {
                // the betas whose query `t + offset` lies within two time
                // points of the edge; a cut past the top of the domain cuts
                // nothing
                let centre = edge as i128 - offset as i128;
                for cut in centre - 2..=centre + 2 {
                    if cut > from as i128 && cut - 1 < end as i128 {
                        end = (cut - 1) as usize;
                    }
                }
            }
        }
        debug_assert!(from <= end, "the piece from {from} ends at {end}");
        end
    }

    /// The last time point of `[from, to]` (`from <= to`) whose beta reads
    /// the timestamps of its own time point and of its neighbour `t + offset`
    /// (`offset` 1, the successor, or -1, the predecessor, with `from` above
    /// 0) in the form the beta at `from` reads them: the betas whose time
    /// point and neighbour lie in the timestamp span that holds the lower of
    /// `from` and its neighbour. In a span whose time points all get the same
    /// answers they all read the same two answers, and in a span answered by
    /// number two timestamps one apart, so a per-point rule that reads only
    /// these two, as the probes of PREVIOUS and NEXT do, answers each of them
    /// as it answers the beta at `from`. `from` alone when its neighbour lies
    /// in another span.
    pub(crate) fn neighbour_piece_end(&mut self, from: usize, to: usize, offset: isize) -> usize {
        debug_assert!(offset == 1 || offset == -1, "a neighbour {offset} time points away");
        let below = usize::from(offset < 0);
        let above = usize::from(offset > 0);
        let span = self.timestamp_span(from - below, to.saturating_add(above));
        span.tps.hi.saturating_sub(above).max(from)
    }

    /// The time points where the identities change how they answer: the
    /// kept-history edge and, under `IdentityInTrace`, where the trace starts,
    /// where its first timestamp lies and where it ends. A query about time
    /// points on one side of all of them is answered in one form, by the
    /// numbers it asks about. None under the store, whose answers are read
    /// span by span.
    fn identity_edges(&self) -> Vec<usize> {
        match self.lookup {
            TimestampLookup::Given => Vec::new(),
            TimestampLookup::Identity => vec![self.cleaned_below],
            TimestampLookup::IdentityInTrace => {
                let mut edges = vec![self.cleaned_below];
                if let Some((lo, hi)) = self.trace.bounds() {
                    edges.extend([lo, lo.max(self.cleaned_below), hi.saturating_add(1)]);
                }
                edges
            }
        }
    }

    /// Under the store: the last time point of the span that holds `tp`.
    fn stored_span_end(&mut self, tp: usize) -> usize {
        let pos = self.locate_find(tp);
        match self.seg(pos) {
            // below the first kept segment
            seg if !inside_tp(&seg, tp) => seg_start_tp(&seg) - 1,
            Interval(_, last, _, _) => last,
            InfInterval(..) => usize::MAX,
            Literal(first, ts) => {
                // the known time points from `first` on hold Literals, one
                // each, and their timestamps do not decrease: those equal to
                // `ts` are a prefix of the run
                self.ensure_view();
                let view = self.view();
                let gi = self.view_starts[pos.0] + pos.1;
                let run_end = gi + (self.literal_run_end(first) - first);
                let end = prefix_end(gi, run_end, |i| matches!(view.seg(i), Literal(_, t) if t == ts));
                first + (end - gi)
            }
        }
    }

    /// The last time point of the run of known time points that holds the
    /// known time point `tp`. Each of them holds its own `Literal` and a gap
    /// segment lies between two runs, so its segments are an unbroken run of
    /// `Literal`s, one per time point.
    fn literal_run_end(&self, tp: usize) -> usize {
        let run = self.known.successor(tp).filter(|run| run.lo <= tp);
        debug_assert!(run.is_some(), "the Literal of {tp} is not known");
        run.map_or(tp, |run| run.hi)
    }

    /// What the timestamp queries answer for `tp`: its timestamp, its bounds,
    /// and the bounds its segment gives.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn ts_reading(&mut self, tp: usize) -> (InfinityIntervalsReturn, Option<(usize, usize)>, (usize, Option<usize>)) {
        let bounds = crate::operators::due_clean::ts_bounds(self, tp);
        (self.associated_interval_tp(tp), self.new_associated_interval_tp(tp), bounds)
    }

    /// The first and the last time point of `span` answer as its shape says.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_span(&mut self, span: &TimestampSpan) {
        let Run { lo, hi } = span.tps;
        match span.shape {
            SpanShape::Same => {
                assert_eq!(self.ts_reading(lo), self.ts_reading(hi), "{span:?} under {:?}", self.lookup)
            }
            SpanShape::Identity => {
                for tp in [lo, hi] {
                    let by_number = (InfinityIntervalsReturn::Literal(tp), Some((tp, tp)), (tp, Some(tp)));
                    assert_eq!(self.ts_reading(tp), by_number, "{span:?} under {:?}", self.lookup);
                }
            }
        }
    }
}

impl ObservationSequence {
    fn new_with_max_chunk(max_chunk: usize) -> Self {
        let mut first = Vec::with_capacity(64.min(max_chunk + 2));
        first.push(InfInterval(0, 0));
        ObservationSequence {
            chunks: vec![first],
            cleaned_up: false,
            cleaned_below: 0,
            known: RunSet::new(),
            max_chunk,
            lookup: TimestampLookup::Given,
            trace: TraceDomain::default(),
            view_starts: Vec::new(),
            view_total: 0,
            view_valid: false,
            ts_memo: FastMap::default(),
            tp_memo: FastMap::default(),
        }
    }

    /// Invalidate every derived cache. MUST be called by every path that mutates
    /// `chunks`, `cleaned_up` or `cleaned_below`, and no memoised lookup may run
    /// between a mutation and its `touch()` (the mutating methods therefore call
    /// it BEFORE they mutate; their own lookups before that point are unmemoised
    /// or are cleared here anyway).
    #[inline]
    fn touch(&mut self) {
        self.view_valid = false;
        if !self.ts_memo.is_empty() {
            self.ts_memo.clear();
        }
        if !self.tp_memo.is_empty() {
            self.tp_memo.clear();
        }
    }

    /// Rebuild the cached chunk offsets if a mutation invalidated them. O(#chunks),
    /// once per mutation instead of once per query.
    #[inline]
    fn ensure_view(&mut self) {
        if !self.view_valid {
            self.view_starts.clear();
            let mut acc = 0usize;
            for c in &self.chunks {
                self.view_starts.push(acc);
                acc += c.len();
            }
            self.view_total = acc;
            self.view_valid = true;
        }
    }

    /// The global-index view over the current chunks, borrowing the cached
    /// offsets. Call `ensure_view()` first (asserted in debug builds).
    #[inline]
    fn view(&self) -> GlobalView<'_> {
        debug_assert!(self.view_valid, "view() before ensure_view()");
        GlobalView {
            chunks: &self.chunks,
            starts: Cow::Borrowed(&self.view_starts),
            total: self.view_total,
        }
    }

    /// Memoised `locate_bin`: positions stay valid until the next mutation.
    #[inline]
    fn locate_bin_memo(&mut self, time_point: usize) -> Pos {
        if let Some(pos) = self.tp_memo.get(&time_point) {
            return *pos;
        }
        let pos = self.locate_bin(time_point);
        self.tp_memo.insert(time_point, pos);
        pos
    }

    /// Test-only constructor with an explicit chunk bound (the differential fuzz
    /// uses 4, the scaling bench uses the production 256).
    #[cfg(test)]
    pub(crate) fn with_max_chunk(max_chunk: usize) -> Self {
        Self::new_with_max_chunk(max_chunk)
    }

    /// Test-only replacement for the old `obs.observations = vec![...]` fixture
    /// assignments: chunks the flat input verbatim (no invariant repair).
    /// Received-tp membership is derived from the fixture's Literals: the
    /// segments hold it as given, and `known` is built from them, the same set
    /// as runs.
    #[cfg(test)]
    pub(crate) fn from_flat(observations: Vec<InfinityIntervals>) -> Self {
        let mut s = Self::new_with_max_chunk(MAX_CHUNK);
        s.chunks = observations
            .chunks(s.max_chunk)
            .map(|c| c.to_vec())
            .collect();
        s.known = known_of(&s.chunks);
        s.touch();
        s
    }

    /// Flatten the chunked store back into the exact segment sequence the old
    /// flat representation held. Used by tests and the differential fuzz.
    pub(crate) fn to_flat(&self) -> Vec<InfinityIntervals> {
        self.chunks.iter().flat_map(|c| c.iter().copied()).collect()
    }

    /// The highest timestamp known: that of the highest time point whose
    /// timestamp is resolved, since timestamps never decrease.
    pub(crate) fn highest_timestamp(&mut self) -> Option<usize> {
        let tp = self.highest_resolved_tp()?;
        match self.interval_at(tp) {
            InfinityIntervals::Literal(at, ts) if at == tp => Some(ts),
            _ => None,
        }
    }

    /// Highest timepoint whose timestamp is already resolved. The sequence keeps a
    /// trailing unresolved sentinel, so the last `Literal` sits at (or next to) the end.
    pub(crate) fn highest_resolved_tp(&self) -> Option<usize> {
        match self.lookup {
            TimestampLookup::Identity => return self.trace.highest(),
            TimestampLookup::IdentityInTrace => return self.trace_view().highest_literal(),
            TimestampLookup::Given => {}
        }
        self.chunks
            .iter()
            .rev()
            .flat_map(|c| c.iter().rev())
            .find_map(|obs| {
                if let Literal(tp, _) = obs {
                    Some(*tp)
                } else {
                    None
                }
            })
    }

    /// The first time point at or above `from` that has its timestamp: one
    /// whose timestamp a time message delivered and the store still holds
    /// (it has its own `Literal`), under the identities one of the time
    /// points they answer for. `None` when none has one yet. A time point
    /// can have its timestamp while it is still live on the time input; a
    /// settled one has it.
    pub(crate) fn first_resolved_tp(&self, from: usize) -> Option<usize> {
        match self.lookup {
            TimestampLookup::Identity => Some(from.max(self.cleaned_below)),
            TimestampLookup::IdentityInTrace => {
                let (first, count) = self.trace_view().literals();
                (count > 0 && from < first + count).then(|| from.max(first))
            }
            TimestampLookup::Given => self.known.successor(from).map(|run| run.lo.max(from)),
        }
    }

    /// The first time point of the run of time points without a timestamp
    /// that ends right below `tp`: one past the highest time point below
    /// `tp` that has its timestamp ([`first_resolved_tp`](Self::first_resolved_tp)),
    /// the clean-up floor when none from there on has one, and `tp` itself
    /// when the time point below it has one, as every time point does under
    /// the identities.
    pub(crate) fn undated_run_below(&self, tp: usize) -> usize {
        match self.lookup {
            TimestampLookup::Identity | TimestampLookup::IdentityInTrace => tp,
            TimestampLookup::Given => self.known.last_below(tp).map_or(self.cleaned_below.min(tp), |r| r + 1),
        }
    }

    /// The first time point that has a timestamp above `ts`
    /// ([`first_resolved_tp`](Self::first_resolved_tp)), `None` when none
    /// has. Timestamps ascend with the time points, so each time point below
    /// it has a timestamp of at most `ts` or none yet.
    pub(crate) fn first_resolved_beyond(&self, ts: usize) -> Option<usize> {
        let above = ts.checked_add(1)?;
        if self.lookup != TimestampLookup::Given {
            // under the identities a time point's timestamp is its number
            return self.first_resolved_tp(above);
        }
        // The first segment that can hold a timestamp above `ts` (the
        // trailing sentinel always can), then the first `Literal` from there
        // on: a gap holds no timestamp, and a `Literal` or the sentinel
        // follows it.
        let ci = self.chunks.partition_point(|c| ts_max(c.last().expect("chunks are not empty")) <= ts);
        let mut pos = (ci, self.chunks.get(ci)?.partition_point(|s| ts_max(s) <= ts));
        while pos.0 < self.chunks.len() {
            match self.seg(pos) {
                Literal(tp, _) => return Some(tp),
                InfInterval(..) => return None,
                Interval(..) => pos = self.next_pos(pos),
            }
        }
        None
    }
}

/// The highest timestamp the time points of a segment can have: a
/// `Literal`'s own, the upper bound of a gap's, and no bound above the last
/// known time point.
fn ts_max(seg: &InfinityIntervals) -> usize {
    match *seg {
        Literal(_, ts) | Interval(_, _, _, ts) => ts,
        InfInterval(..) => usize::MAX,
    }
}

/// The lowest timestamp the time points of a segment can have: a
/// `Literal`'s own, and the lower bound of a gap's or of the time points
/// above the last known one.
fn ts_min(seg: &InfinityIntervals) -> usize {
    match *seg {
        Literal(_, ts) | Interval(_, _, ts, _) | InfInterval(_, ts) => ts,
    }
}

/// A (chunk index, offset within chunk) position. Ordered lexicographically,
/// which coincides with the global segment order because chunks are non-empty.
type Pos = (usize, usize);

impl ObservationSequence {
    /// Two-level equivalent of `find_index_tp` on the flattened sequence: the
    /// position of the segment containing `time_point`, or — mirroring the flat
    /// miss behavior (`end + 1`, the insertion point) — the position of the first
    /// segment lying entirely above `time_point`. That insertion point can be
    /// one-past-the-end, encoded as `(chunks.len(), 0)`; dereferencing it panics
    /// exactly like the flat code's out-of-bounds `observations[len]` did.
    fn locate_find(&self, time_point: usize) -> Pos {
        let pp = self
            .chunks
            .partition_point(|c| chunk_start_tp(c) <= time_point);
        if pp == 0 {
            return (0, 0);
        }
        let ci = pp - 1;
        let si = find_index_tp(&self.chunks[ci], time_point);
        if si < self.chunks[ci].len() {
            (ci, si)
        } else {
            (ci + 1, 0)
        }
    }

    /// Two-level equivalent of `binary_search_tp`: the position of the segment
    /// containing `time_point`, or — mirroring the flat miss behavior — the LAST
    /// position (flat returned `len - 1`). Containment is unique because segments
    /// are disjoint, so a two-level search returns the same segment the flat
    /// binary search found.
    fn locate_bin(&self, time_point: usize) -> Pos {
        let pp = self
            .chunks
            .partition_point(|c| chunk_start_tp(c) <= time_point);
        if pp > 0 {
            let ci = pp - 1;
            let si = binary_search_tp(&self.chunks[ci], time_point);
            if compare(&self.chunks[ci][si], time_point) == 0 {
                return (ci, si);
            }
        }
        let last_ci = self.chunks.len() - 1;
        (last_ci, self.chunks[last_ci].len() - 1)
    }

    #[inline]
    fn seg(&self, pos: Pos) -> InfinityIntervals {
        self.chunks[pos.0][pos.1]
    }

    /// Successor position (may be one-past-the-end).
    #[inline]
    fn next_pos(&self, (ci, si): Pos) -> Pos {
        if si + 1 < self.chunks[ci].len() {
            (ci, si + 1)
        } else {
            (ci + 1, 0)
        }
    }

    /// Split chunk `ci` into two halves if an insertion pushed it over the bound.
    /// At most 2 segments are added per insert, so one split always suffices.
    fn maybe_split(&mut self, ci: usize) {
        if self.chunks[ci].len() > self.max_chunk {
            let mid = self.chunks[ci].len() / 2;
            let right = self.chunks[ci].split_off(mid);
            self.chunks.insert(ci + 1, right);
        }
    }

    /// Remove the first `n` segments: whole chunks below the cut are dropped in
    /// O(1) each, then the one partial chunk is trimmed. Never leaves an empty
    /// inner chunk behind.
    fn drop_prefix_global(&mut self, mut n: usize) {
        let mut whole = 0usize;
        for c in &self.chunks {
            if c.len() <= n {
                n -= c.len();
                whole += 1;
            } else {
                break;
            }
        }
        self.chunks.drain(..whole);
        if n > 0 {
            self.chunks[0].drain(..n);
        }
    }

    /// Flat-equivalent of `observations[find_index_tp(&observations, tp)]`:
    /// the segment containing `tp`, or the first segment above it when `tp` lies
    /// below the covered range (with the trailing sentinel every in-range tp is
    /// contained, so this is total in valid states).
    pub(crate) fn interval_at(&self, time_point: usize) -> InfinityIntervals {
        match self.lookup {
            TimestampLookup::Identity => return self.identity_segment(time_point),
            TimestampLookup::IdentityInTrace => {
                let view = self.trace_view();
                return view.seg(view.locate_find(time_point));
            }
            TimestampLookup::Given => {}
        }
        self.seg(self.locate_find(time_point))
    }

    /// Flat-equivalent of
    /// `observations[find_index_tp_with_upper(&observations, find_index_tp(&observations, frontier_tp), tp)]`.
    /// On a sorted, disjoint sequence the bounded search satisfies
    /// `find_index_tp_with_upper(obs, upper, k) == min(find_index_tp(obs, k), upper + 1)`:
    /// the bound is a search optimization that clamps the result to at most one
    /// position past the frontier segment. So: return the segment containing `tp`
    /// unless it lies after the frontier segment, in which case return the segment
    /// immediately following the frontier segment.
    pub(crate) fn interval_at_capped(
        &self,
        time_point: usize,
        frontier_tp: usize,
    ) -> InfinityIntervals {
        match self.lookup {
            TimestampLookup::Identity => {
                let target = time_point.max(self.cleaned_below);
                let frontier = frontier_tp.max(self.cleaned_below);
                return if target <= frontier {
                    Literal(target, target)
                } else {
                    Literal(frontier + 1, frontier + 1)
                };
            }
            TimestampLookup::IdentityInTrace => {
                let view = self.trace_view();
                let target = view.locate_find(time_point);
                let frontier = view.locate_find(frontier_tp);
                return view.seg(if target <= frontier { target } else { frontier + 1 });
            }
            TimestampLookup::Given => {}
        }
        let target = self.locate_find(time_point);
        let frontier = self.locate_find(frontier_tp);
        if target <= frontier {
            self.seg(target)
        } else {
            self.seg(self.next_pos(frontier))
        }
    }

    /// Whether no time point can carry a timestamp in `[lo_ts, hi_ts]`, now or
    /// later. Timestamps ascend with the time points, so the window is out of
    /// reach for good when two neighbouring time points hold known timestamps,
    /// the first below the window and the second above it, or when time point
    /// 0 holds a known timestamp above it and nothing has been pruned. A window
    /// that meets the bounds of an unknown timestamp, reaches the last known
    /// timestamp or lies below the kept history can still be met.
    pub(crate) fn holds_no_time_point(&self, lo_ts: usize, hi_ts: usize) -> bool {
        if self.lookup != TimestampLookup::Given {
            // under both identities every timestamp from the kept history up
            // is some time point's, now or once the trace reaches it
            return false;
        }
        // the first segment whose timestamps reach the window (the trailing
        // sentinel always does), and the one before it
        let ci = self.chunks.partition_point(|c| ts_max(c.last().expect("chunks are not empty")) < lo_ts);
        let si = self.chunks[ci].partition_point(|s| ts_max(s) < lo_ts);
        let seg = self.chunks[ci][si];
        if ts_min(&seg) <= hi_ts {
            return false;
        }
        let before = match (si, ci) {
            (0, 0) => None,
            (0, _) => self.chunks[ci - 1].last().copied(),
            _ => Some(self.chunks[ci][si - 1]),
        };
        match (before, seg) {
            (Some(Literal(..)), Literal(..)) => true,
            (None, Literal(0, _)) => !self.cleaned_up && self.cleaned_below == 0,
            _ => false,
        }
    }
}

/// Read-only global-index adapter over the chunks (O(#chunks) to build,
/// O(log #chunks) per access), over which the ts-directed queries run on
/// global indices. `find_index_ts_g` may land on any of several segments
/// whose ts-ranges tie on the probed ts, and which one depends on the exact
/// binary-search probe sequence. `ts_exact_on` and `lower_bound_on` scan from
/// that landing, so their searches keep the flat algorithms' index
/// arithmetic, and their answers stay those of the flat sequence.
/// `upper_bound_on` does not depend on the landing: it reads the prefix of
/// segments that can hold the timestamp (`SegmentView::partition_point`).
struct GlobalView<'a> {
    chunks: &'a [Vec<InfinityIntervals>],
    /// Chunk start offsets. Borrowed from `ObservationSequence::view_starts` on
    /// the query paths (see `view()`); owned only when built from raw chunks
    /// (tests).
    starts: Cow<'a, [usize]>,
    total: usize,
}

impl<'a> GlobalView<'a> {
    fn new(chunks: &'a [Vec<InfinityIntervals>]) -> Self {
        let mut starts = Vec::with_capacity(chunks.len());
        let mut acc = 0usize;
        for c in chunks {
            starts.push(acc);
            acc += c.len();
        }
        GlobalView {
            chunks,
            starts: Cow::Owned(starts),
            total: acc,
        }
    }
}

/// The time points that hold their own `Literal` among `chunks`: the received
/// time points as the segments hold them. `insert` rejects a duplicate and
/// picks the shape of its fragments by this membership, read straight from
/// the segments; `ObservationSequence::known` keeps the same set alongside
/// them. Built for test fixtures, and compared with `known` and with the flat
/// oracle's own set in the tests.
#[cfg(test)]
fn known_of(chunks: &[Vec<InfinityIntervals>]) -> RunSet {
    let mut known = RunSet::new();
    known.extend_sorted(chunks.iter().flatten().filter_map(|seg| match *seg {
        Literal(tp, _) => Some(Run::point(tp)),
        _ => None,
    }));
    known
}

impl SegmentView for GlobalView<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.total
    }

    #[inline]
    fn seg(&self, gi: usize) -> InfinityIntervals {
        let ci = self.starts.partition_point(|&s| s <= gi) - 1;
        self.chunks[ci][gi - self.starts[ci]]
    }
}

/// `find_index_ts` over the global view: the same midpoints, in usize. The
/// identity trace's view has a segment per time point, more than an i64
/// counts near the top of the domain: in i64 the midpoint overflowed there,
/// the search gave up at 0, and `search_lower_bound_g` then walked every
/// time point from 0 to the timestamp.
fn find_index_ts_g(view: &impl SegmentView, k: usize) -> Option<usize> {
    // `[start, end]` is what is left to search; it ends empty with `start`
    // at the insertion point.
    let (mut start, mut end) = match view.len().checked_sub(1) {
        Some(last) => (0, last),
        None => return Some(0),
    };
    loop {
        let mid = start + (end - start) / 2;
        let comp = compare_ts(&view.seg(mid), k);
        if comp == 0 {
            return Some(mid);
        } else if comp == 1 {
            start = mid + 1;
            if start > end {
                return Some(start);
            }
        } else {
            if mid == start {
                return Some(start);
            }
            end = mid - 1;
        }
    }
}

/// Verbatim copy of `search_lower_bound` over the global view.
fn search_lower_bound_g(view: &impl SegmentView, k: usize, lower_ts: usize) -> Option<usize> {
    // `k` is the binary-search landing/insertion point: every segment before it
    // is strictly below `lower_ts`. Scan forward for the first resolved Literal
    // with ts >= `lower_ts` (the successor when `lower_ts` itself is a ts-hole,
    // symmetric to the upper bound's predecessor fallback). The old `k == 0` arm
    // demanded an exact-ts Literal at index 0 and returned None otherwise, which
    // dropped the successor whenever the landing point was 0 (leading unresolved
    // gap, or query below the first resolved ts).
    for i in k..view.len() {
        if compare_ts(&view.seg(i), lower_ts) <= 0 {
            if let Literal(_, tmp_ts) = view.seg(i) {
                if tmp_ts >= lower_ts {
                    return Some(i);
                }
            }
        } else {
            break;
        }
    }
    None
}

/// `search_lowest_past` over the global view, its indices kept from
/// overflowing: the identity trace's view has indices up to usize::MAX.
fn search_lowest_past_g(
    view: &impl SegmentView,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    return if k > 0 {
        // From index k+1 down while k lies at least three segments below the
        // end (k+3 < len, written so that it cannot overflow), else from k.
        let range = if k < view.len().saturating_sub(3) {
            (0..=k + 1).rev()
        } else {
            (0..=k).rev()
        };
        for i in range {
            if compare_ts(&view.seg(i), lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = view.seg(i) {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        match view.seg(0) {
            Literal(tp, ts) => {
                // S2: mirror search_lowest_past — at the stream start the sole
                // candidate must also be within the window's UPPER bound.
                if tp == 0 && upper_ts < ts {
                    return None;
                }
                if compare_ts(&view.seg(0), lower_ts) <= 0 {
                    Some(0)
                } else {
                    None
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

/// `search_lowest_future` over the global view, its indices kept from
/// overflowing as in `search_lowest_past_g`.
fn search_lowest_future_g(
    view: &impl SegmentView,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
    cleaned_up: bool,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    return if k > 0 {
        // From index k+1 down while k lies at least three segments below the
        // end (k+3 < len, written so that it cannot overflow), else from k.
        let range = if k < view.len().saturating_sub(3) {
            (0..=k + 1).rev()
        } else {
            (0..=k).rev()
        };
        for i in range {
            if compare_ts(&view.seg(i), lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = view.seg(i) {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        // if self.cleaned_up, value has to be exact, cannot default to zero,
        // preventing future operators to incorrectly assume that the sequence starts there
        match view.seg(0) {
            Literal(tp, ts) => {
                if tp == 0 && upper_ts < ts {
                    return None;
                }
                let comp = compare_ts(&view.seg(0), lower_ts);
                if cleaned_up {
                    if comp == 0 {
                        Some(0)
                    } else {
                        None
                    }
                } else {
                    if comp <= 0 {
                        Some(0)
                    } else {
                        None
                    }
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

/// `search_highest` over the global view, its indices kept from overflowing
/// as in `search_lowest_past_g`.
fn search_highest_g(
    view: &impl SegmentView,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    // if the index is the last element go left to find a literal as an upper bound
    if view.len().checked_sub(1) == Some(k) {
        for i in (0..=k).rev() {
            if compare_ts(&view.seg(i), upper_ts) >= 0 {
                if let Literal(_, return_ts) = view.seg(i) {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                        break;
                    }
                    // Below the window: timestamps are monotone in tp, so no
                    // Literal further down can be inside it. Without this stop,
                    // a window beyond the last known timestamp (every fresh
                    // SINCE [a,b] beta with a > 0 asks for one) walked the whole
                    // sequence on every query.
                    if return_ts < lower_ts {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    } else {
        // If k is not a literal then there is one literal to the right of k > 0
        let range = if k > 0 {
            k - 1..view.len()
        } else {
            k..view.len()
        };
        for i in range {
            if compare_ts(&view.seg(i), upper_ts) >= 0 {
                if let Literal(_, return_ts) = view.seg(i) {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }
    }

    if last_literal_set {
        Some(last_literal)
    } else {
        None
    }
}

/// `associated_interval_ts_exact` on `view`.
fn ts_exact_on(
    view: &impl SegmentView,
    lower_ts: usize,
    upper_ts: usize,
    is_past: bool,
    cleaned_up: bool,
) -> InfinityIntervalsReturn {
    let new_ind_lower = match find_index_ts_g(view, lower_ts) {
        None => None,
        Some(x) => {
            if is_past {
                search_lowest_past_g(view, x, lower_ts, upper_ts)
            } else {
                search_lowest_future_g(view, x, lower_ts, upper_ts, cleaned_up)
            }
        }
    };

    let new_ind_upper = match find_index_ts_g(view, upper_ts) {
        None => None,
        Some(x) => search_highest_g(view, x, lower_ts, upper_ts),
    };

    match (new_ind_lower, new_ind_upper) {
        (Some(low_ind), Some(up_ind)) => {
            let lower_bound_tp = if let Literal(a, _) = view.seg(low_ind) {
                a
            } else {
                0
            };
            let upper_bound_tp = if let Literal(a, _) = view.seg(up_ind) {
                a
            } else {
                0
            };

            if lower_bound_tp != upper_bound_tp {
                InfinityIntervalsReturn::Interval(lower_bound_tp, upper_bound_tp)
            } else {
                InfinityIntervalsReturn::Literal(lower_bound_tp)
            }
        }
        (Some(ind), None) | (None, Some(ind)) => match view.seg(ind) {
            Literal(a, _) => InfinityIntervalsReturn::Literal(a),
            Interval(a, b, _, _) => InfinityIntervalsReturn::Interval(a, b),
            InfInterval(_, _) => Empty,
        },
        (None, None) => Empty,
    }
}

/// `associated_lower_bound_ts` on `view`.
fn lower_bound_on(view: &impl SegmentView, ts: usize) -> InfinityIntervalsReturn {
    let ind = find_index_ts_g(view, ts).unwrap_or(0);
    // Retreat for the exact-hit arms: the lower bound is the smallest
    // RESOLVED tp with ts(tp) >= `ts`. Under OOO resolution the equal-ts
    // Literal run can be interleaved with unresolved gap Intervals whose
    // low_ts bound already pins every tp inside them at >= `ts` (a gap's
    // ts range is [low_ts, up_ts] by ts monotonicity); such gaps are
    // crossed without becoming the answer. Stopping at the first gap
    // instead returned a too-high tp, which permanently parked
    // SINCE/ONCE [a,*) betas whose alpha reach ends between the true
    // bound and the gap (OOO verdict loss).
    let retreat = |mut best: usize, mut i: usize| -> usize {
        while i > 0 {
            match view.seg(i - 1) {
                Literal(a2, b2) if b2 == ts => {
                    best = a2;
                    i -= 1;
                }
                Interval(_, _, low_ts2, _) if low_ts2 >= ts => {
                    i -= 1;
                }
                _ => break,
            }
        }
        best
    };
    match view.seg(ind) {
        Literal(tp, a) => {
            if a == ts {
                // Exact hit: the binary search may land on any Literal of a
                // run of equal timestamps; retreat over the run (crossing
                // pinned gaps) to its smallest resolved tp.
                return InfinityIntervalsReturn::Literal(retreat(tp, ind));
            }
        }
        Interval(tp, _, a, _) => {
            if ind > 0 && a > 0 && a == ts && tp > 0 {
                // The gap's low_ts ties with the query, so the Literal run
                // ending at tp-1 (index ind-1) sits exactly at `ts`; retreat
                // over it to the run's smallest tp, mirroring the Literal arm.
                return InfinityIntervalsReturn::Literal(retreat(tp - 1, ind));
            }
        }
        _ => {}
    }

    if let Some(new_ind) = search_lower_bound_g(view, ind, ts) {
        match view.seg(new_ind) {
            Literal(a, _) => InfinityIntervalsReturn::Literal(a),
            Interval(a, _, _, _) => {
                if new_ind > 0 && a > 0 {
                    InfinityIntervalsReturn::Literal(a - 1)
                } else {
                    Empty
                }
            }
            _ => Empty,
        }
    } else {
        Empty
    }
}

/// `associated_upper_bound_ts` on `view`: the greatest time point with a
/// delivered timestamp at most `ts`, whatever time points without one lie
/// among those that share its timestamp. The lowest timestamp a segment's
/// time points can have rises along the segments, so the segments that can
/// hold `ts` or less are a prefix; the answer is the last `Literal` in it,
/// and every `Literal` after it has a timestamp above `ts`. Advancing from
/// the binary search's landing instead stopped at the first gap inside a run
/// of equal timestamps, and a landing on that gap read the run below it
/// only: the answer fell short of the run's last time point, and UNTIL
/// [a,*) gave a beta a window that ended too early and dropped its verdict.
fn upper_bound_on(view: &impl SegmentView, ts: usize) -> InfinityIntervalsReturn {
    let end = view.partition_point(|seg| ts_min(seg) <= ts);
    (0..end)
        .rev()
        .find_map(|gi| match view.seg(gi) {
            Literal(tp, _) => Some(InfinityIntervalsReturn::Literal(tp)),
            _ => None,
        })
        .unwrap_or(Empty)
}

impl TimeSeq for ObservationSequence {
    fn init() -> Self {
        Self::new_with_max_chunk(MAX_CHUNK)
    }

    fn insert(self: &mut Self, time_point: usize, time_stamp: usize) {
        if self.lookup != TimestampLookup::Given {
            debug_assert_eq!(time_point, time_stamp, "tp = ts sequence fed a tp != ts");
            self.trace.name(time_point);
            return;
        }
        // tps below cleaned_below were drained by clean_up_tp/clean_up_ts; reject
        // them like before. Duplicate (already-resolved) tps are rejected further
        // down straight from the segment store — a tp >= cleaned_below is received
        // iff its covering segment is that tp's Literal — so no HashSet is needed.
        if time_point < self.cleaned_below {
            return;
        }
        // Every path below may edit `chunks`; drop the derived caches up front.
        // (Nothing below uses a memoised lookup: the searches are `locate_find`,
        // `inside_tp` and `next_pos`.)
        self.touch();

        // max case: a received tp always lies strictly below the sentinel's start,
        // so no duplicate check is needed on this path (checking it first instead
        // of after the dup test is therefore behavior-preserving and keeps the
        // in-order append O(1)). The sentinel lives in the last chunk, so this is O(1) plus an
        // amortized split of the last chunk every ~max_chunk/2 appends
        let last_ci = self.chunks.len() - 1;
        let last_si = self.chunks[last_ci].len() - 1;
        if inside_tp(&self.chunks[last_ci][last_si], time_point) {
            //println!("Max case");
            match self.chunks[last_ci][last_si] {
                InfInterval(a_tp, b_ts) => {
                    if time_point == a_tp {
                        // new lower bound
                        //println!("     Left bound case");
                        let left_tp = Literal(time_point, time_stamp);
                        let right_tp = InfInterval(time_point + 1, time_stamp);

                        self.chunks[last_ci][last_si] = left_tp;
                        self.chunks[last_ci].push(right_tp);
                    } else {
                        // new mid element
                        //println!("     Right bound case");
                        let left_tp = Interval(a_tp, time_point - 1, b_ts, time_stamp);
                        let middle_tp = Literal(time_point, time_stamp);
                        let right_tp = InfInterval(time_point + 1, time_stamp);

                        self.chunks[last_ci][last_si] = left_tp;
                        self.chunks[last_ci].push(middle_tp);
                        self.chunks[last_ci].push(right_tp);
                    }
                    self.known.insert(Run::point(time_point));
                    self.maybe_split(last_ci);
                }
                _ => {} // last element is always InfInterval
            }
            return;
        }

        // min case fast path: the first segment is chunks[0][0]; skip the search.
        // Its old bespoke edit shapes were position-(0,0) instances of the general
        // body below (the old left-bound "[0][0]=right; insert(0,left)" and the
        // general "[ci][si]=left; insert(si+1,right)" both yield [left, right, ..]
        // in the same chunk), so both paths share one body.
        //println!("Min case / Search Case");
        let (ci, si) = if inside_tp(&self.chunks[0][0], time_point) {
            (0, 0)
        } else {
            // search case: locate the chunk via the summary column, then edit within
            // that chunk only (O(log #chunks) + O(max_chunk))
            self.locate_find(time_point)
        };
        match self.chunks[ci][si] {
            // duplicate insert: this tp is already resolved (its covering segment is
            // its own Literal) — the old code rejected it via received_tps up front
            Literal(_, _) => {}
            Interval(a_tp, b_tp, a_ts, b_ts) => {
                if time_point == a_tp {
                    //println!("   Left bound case");
                    let left_tp = Literal(time_point, time_stamp);
                    let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                    // Flat-equivalent of the old received_tps.contains(&(time_point + 1)):
                    // a received tp+1 inside this gap Interval is impossible, so tp+1 is
                    // received iff the gap is the singleton {tp} and the successor
                    // segment (which then starts at tp+1; matched exactly to stay safe on
                    // fixture states) is tp+1's Literal. Reuses the position already in
                    // hand: next_pos is O(1), and the successor always exists because an
                    // Interval is never the globally last segment (the sentinel is).
                    let next_received = a_tp == b_tp
                        && matches!(self.seg(self.next_pos((ci, si))), Literal(nt, _) if nt == time_point + 1);
                    if next_received {
                        self.chunks[ci][si] = left_tp;
                    } else {
                        self.chunks[ci][si] = left_tp;
                        self.chunks[ci].insert(si + 1, right_tp);
                    }
                } else if time_point == b_tp {
                    //println!("   Right bound case");
                    let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                    let right_tp = Literal(time_point, time_stamp);

                    self.chunks[ci][si] = left_tp;
                    self.chunks[ci].insert(si + 1, right_tp);
                } else {
                    //println!("   Middle case");
                    let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                    let middle_tp = Literal(time_point, time_stamp);
                    let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                    self.chunks[ci][si] = left_tp;
                    self.chunks[ci].splice(si + 1..si + 1, [middle_tp, right_tp]);
                }
                self.known.insert(Run::point(time_point));
                self.maybe_split(ci);
            }
            _ => {}
        }
    }

    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervalsReturn {
        let seg = match self.lookup {
            TimestampLookup::Identity => return self.identity_tp(time_point),
            TimestampLookup::IdentityInTrace => {
                let view = self.trace_view();
                view.seg(view.locate_bin(time_point))
            }
            TimestampLookup::Given => {
                let pos = self.locate_bin_memo(time_point);
                self.seg(pos)
            }
        };
        match seg {
            Literal(_, b) => InfinityIntervalsReturn::Literal(b),
            Interval(_, _, a, b) => InfinityIntervalsReturn::Interval(a, b),
            InfInterval(_, _) => Empty,
        }
    }

    fn new_associated_interval_tp(&mut self, time_point: usize) -> Option<(usize, usize)> {
        let seg = match self.lookup {
            TimestampLookup::Identity => {
                return (time_point >= self.cleaned_below).then_some((time_point, time_point))
            }
            TimestampLookup::IdentityInTrace => {
                let view = self.trace_view();
                view.seg(view.locate_bin(time_point))
            }
            TimestampLookup::Given => {
                let pos = self.locate_bin_memo(time_point);
                self.seg(pos)
            }
        };
        match seg {
            Literal(_, b) => Some((b, b)),
            Interval(_, _, a, b) => Some((a, b)),
            InfInterval(_, _) => None,
        }
    }

    fn associated_interval_ts_exact(
        &mut self,
        lower_ts: usize,
        upper_ts: usize,
        direction: TimeMode,
    ) -> InfinityIntervalsReturn {
        let is_past = matches!(direction, TimeMode::Past);
        match self.lookup {
            TimestampLookup::Identity => return self.identity_ts_exact(lower_ts, upper_ts, direction),
            TimestampLookup::IdentityInTrace => {
                return ts_exact_on(&self.trace_view(), lower_ts, upper_ts, is_past, self.cleaned_up)
            }
            TimestampLookup::Given => {}
        }
        let key = TsQuery::Exact(lower_ts, upper_ts, is_past);
        if let Some(hit) = self.ts_memo.get(&key) {
            return *hit;
        }
        self.ensure_view();
        let res = ts_exact_on(&self.view(), lower_ts, upper_ts, is_past, self.cleaned_up);
        self.ts_memo.insert(key, res);
        res
    }

    fn associated_lower_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
        match self.lookup {
            TimestampLookup::Identity => return InfinityIntervalsReturn::Literal(ts.max(self.cleaned_below)),
            TimestampLookup::IdentityInTrace => return lower_bound_on(&self.trace_view(), ts),
            TimestampLookup::Given => {}
        }
        if let Some(hit) = self.ts_memo.get(&TsQuery::Lower(ts)) {
            return *hit;
        }
        self.ensure_view();
        let res = lower_bound_on(&self.view(), ts);
        self.ts_memo.insert(TsQuery::Lower(ts), res);
        res
    }

    fn associated_upper_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
        match self.lookup {
            TimestampLookup::Identity => return self.identity_tp(ts),
            TimestampLookup::IdentityInTrace => return upper_bound_on(&self.trace_view(), ts),
            TimestampLookup::Given => {}
        }
        if let Some(hit) = self.ts_memo.get(&TsQuery::Upper(ts)) {
            return *hit;
        }
        self.ensure_view();
        let res = upper_bound_on(&self.view(), ts);
        self.ts_memo.insert(TsQuery::Upper(ts), res);
        res
    }

    /// Materializes a flat Vec exactly as the old implementation did; external
    /// consumers (truncation_functions.rs) keep running the flat module-level
    /// helpers over the returned Vec.
    fn range_query(&mut self, low: usize, up: usize) -> Vec<InfinityIntervals> {
        // Under the identities a segment per time point: only short ranges.
        match self.lookup {
            TimestampLookup::Identity => {
                let first = low.max(self.cleaned_below);
                let last = up.max(self.cleaned_below);
                debug_assert!(last - first < RANGE_QUERY_SPAN, "range_query({low}, {up}) under the identity");
                return (first..=last).map(|t| Literal(t, t)).collect();
            }
            TimestampLookup::IdentityInTrace => {
                let view = self.trace_view();
                let (first, last) = (view.locate_find(low), view.locate_find(up));
                debug_assert!(last.saturating_sub(first) < RANGE_QUERY_SPAN, "range_query({low}, {up}) in the trace");
                return (first..=last).map(|gi| view.seg(gi)).collect();
            }
            TimestampLookup::Given => {}
        }
        let lower = self.locate_find(low);
        let upper = self.locate_find(up);
        let mut res = Vec::new();
        let mut pos = lower;
        // flat: (lower..upper + 1) — inclusive of the upper segment, empty when
        // the low position lies above the up position
        while pos <= upper {
            res.push(self.seg(pos));
            pos = self.next_pos(pos);
        }
        res
    }

    /* Frontier tp is always a Literal */
    fn clean_up_tp(&mut self, frontier_tp: usize) {
        match self.lookup {
            TimestampLookup::Identity => {
                if frontier_tp > self.cleaned_below {
                    self.cleaned_below = frontier_tp;
                    self.cleaned_up = true;
                }
                return;
            }
            TimestampLookup::IdentityInTrace => {
                // The store drops the segments below the frontier's Literal.
                let view = self.trace_view();
                let pos = view.locate_bin(frontier_tp);
                if let Literal(_, _) = view.seg(pos) {
                    self.cleaned_up |= pos > 0;
                    self.cleaned_below = self.cleaned_below.max(frontier_tp);
                }
                return;
            }
            TimestampLookup::Given => {}
        }
        let (ci, si) = self.locate_bin(frontier_tp);
        // Drops segments and moves the bounds below: invalidate the derived caches
        // before touching the store.
        self.touch();
        if let Literal(_, _) = self.chunks[ci][si] {
            // whole chunks below the frontier segment are dropped in O(1) each,
            // then the frontier's own chunk is trimmed once
            let dropped_any = ci > 0 || si > 0;
            self.chunks.drain(..ci);
            self.chunks[0].drain(..si);
            self.cleaned_up = dropped_any || self.cleaned_up;
            // Advance the bound. The segments drop the drained received-tp
            // records below the frontier; `known` is cut at the same bound.
            if frontier_tp > self.cleaned_below {
                self.cleaned_below = frontier_tp;
            }
            self.known.remove_below(frontier_tp);
        };

        if let Some(first) = self.chunks.first_mut() {
            let target = first.len() + RESERVED_EXTRA_SPACE;
            first.shrink_to(target);
        }
        let cap_target = self.chunks.len() + RESERVED_EXTRA_SPACE;
        self.chunks.shrink_to(cap_target);
    }

    fn clean_up_ts(&mut self, frontier_ts: usize) {
        match self.lookup {
            TimestampLookup::Identity => {
                if frontier_ts >= self.cleaned_below {
                    self.cleaned_below = frontier_ts + 1;
                    self.cleaned_up = true;
                }
                return;
            }
            TimestampLookup::IdentityInTrace => {
                // The store's scan below drops the leading unknown stretch and
                // the Literals up to the bound, as long as each ends at most
                // at it: everything up to the bound, once the first does.
                let view = self.trace_view();
                let (first, count) = view.literals();
                let leads = match view.below() {
                    Some(lowest) => lowest <= frontier_ts,
                    None => count > 0 && first <= frontier_ts,
                };
                if let (true, Some(highest)) = (leads, view.highest_literal()) {
                    self.cleaned_below = self.cleaned_below.max(frontier_ts.min(highest) + 1);
                    self.cleaned_up = true;
                }
                return;
            }
            TimestampLookup::Given => {}
        }
        // Scan of the leading run of segments at or below the bound, over the
        // global view: known time points with a timestamp at most `frontier_ts`,
        // and unknown stretches (time points that never got a timestamp, which
        // only input outside the timestamp contract leaves below the bound)
        // whose upper bound, their next known neighbour's timestamp, is at most
        // it. Such a stretch lies below the watermark, so no timestamp can
        // arrive for it any more; stopping at it would end every later prune.
        // The highest tp of the last matched segment is captured during the
        // scan.
        let mut index: Option<(usize, usize)> = None;
        self.ensure_view();
        {
            let view = self.view();
            let mut running_index = 0usize;
            loop {
                match view.seg(running_index) {
                    Literal(tp, ts) if ts <= frontier_ts => {
                        index = Some((running_index, tp));
                    }
                    Interval(_, tp_hi, _, ts_hi) if ts_hi <= frontier_ts => {
                        index = Some((running_index, tp_hi));
                    }
                    _ => break,
                }
                // The trailing InfInterval sentinel (always present, always
                // last) breaks the Literal-run scan strictly before the last
                // index, so `view.get` above never goes out of bounds; the +1
                // makes the guard total even without relying on it (the old
                // `running_index < view.len()` was always true here and could
                // step to view.len()).
                if running_index + 1 < view.len() {
                    running_index += 1
                } else {
                    break;
                }
            }
        }

        if let Some((up, last_tp)) = index {
            // About to drop segments and move the bounds: invalidate the caches.
            self.touch();
            // the segment at `up` is the highest drained one; the drained prefix covers
            // consecutive tps, so every tp below its successor is cleaned
            if last_tp + 1 > self.cleaned_below {
                self.cleaned_below = last_tp + 1;
            }
            // the segments drop the drained records: drop_prefix_global removes
            // exactly the drained run, whose Literals are the received tps below
            // cleaned_below; `known` is cut at the same bound
            self.drop_prefix_global(up + 1);
            self.known.remove_below(last_tp + 1);
            self.cleaned_up = true;
        }
    }
}

#[cfg(test)]
#[path = "data_structure_tests/timestamp_span_tests.rs"]
mod timestamp_span_tests;

// ============================================================================
// Differential-testing support: the pre-chunking flat implementation, copied
// VERBATIM from the last commit (renamed to FlatObs) as the oracle.
// ============================================================================
#[cfg(test)]
pub(crate) mod flat_oracle {
    use super::*;

    pub struct FlatObs {
        pub(crate) observations: Vec<InfinityIntervals>,
        pub(crate) received_tps: HashSet<usize>,
        pub(crate) cleaned_up: bool,
        // all tps < cleaned_below are cleaned up; received_tps only tracks tps >= cleaned_below
        pub(crate) cleaned_below: usize,
    }

    impl FlatObs {
        /// Highest timepoint whose timestamp is already resolved. The sequence keeps a
        /// trailing unresolved sentinel, so the last `Literal` sits at (or next to) the end.
        pub(crate) fn highest_resolved_tp(&self) -> Option<usize> {
            self.observations.iter().rev().find_map(|obs| {
                if let Literal(tp, _) = obs {
                    Some(*tp)
                } else {
                    None
                }
            })
        }
    }

    impl TimeSeq for FlatObs {
        fn init() -> Self {
            let mut obs = Vec::with_capacity(64);
            obs.push(InfInterval(0, 0));
            FlatObs {
                observations: obs,
                received_tps: HashSet::new(),
                cleaned_up: false,
                cleaned_below: 0,
            }
        }

        fn insert(self: &mut Self, time_point: usize, time_stamp: usize) {
            // tps below cleaned_below were drained by clean_up_tp/clean_up_ts and their
            // received_tps entries pruned; reject them like the set-membership check did
            if time_point < self.cleaned_below || self.received_tps.contains(&time_point) {
                return;
            }
            self.received_tps.insert(time_point);

            // max case
            let length = self.observations.len() - 1;
            if inside_tp(&self.observations[length], time_point) {
                //println!("Max case");
                match self.observations[length] {
                    InfInterval(a_tp, b_ts) => {
                        if time_point == a_tp {
                            // new lower bound
                            //println!("     Left bound case");
                            let left_tp = Literal(time_point, time_stamp);
                            let right_tp = InfInterval(time_point + 1, time_stamp);

                            self.observations[length] = left_tp;
                            self.observations.push(right_tp);
                        } else {
                            // new mid element
                            //println!("     Right bound case");
                            let left_tp = Interval(a_tp, time_point - 1, b_ts, time_stamp);
                            let middle_tp = Literal(time_point, time_stamp);
                            let right_tp = InfInterval(time_point + 1, time_stamp);

                            self.observations[length] = left_tp;
                            self.observations.push(middle_tp);
                            self.observations.push(right_tp);
                        }
                    }
                    _ => {} // last element is always InfInterval
                }
                return;
            }

            // min case
            if inside_tp(&self.observations[0], time_point) {
                //println!("Min case");
                match self.observations[0] {
                    Interval(a_tp, b_tp, a_ts, b_ts) => {
                        if time_point == a_tp {
                            //println!("     Left bound case");
                            let left_tp = Literal(time_point, time_stamp);
                            let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                            if self.received_tps.contains(&(time_point + 1)) {
                                self.observations[0] = left_tp;
                            } else {
                                self.observations[0] = right_tp;
                                self.observations.insert(0, left_tp);
                            }
                        } else if time_point == b_tp {
                            //println!("     Right bound case");
                            let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                            let right_tp = Literal(time_point, time_stamp);

                            self.observations[0] = left_tp;
                            self.observations.insert(1, right_tp);
                        } else {
                            //println!("     Middle case");
                            let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                            let middle_tp = Literal(time_point, time_stamp);
                            let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                            self.observations[0] = left_tp;
                            self.observations.splice(1..1, [middle_tp, right_tp]);
                        }
                    }
                    _ => {}
                }
                return;
            }

            // search case
            //println!("Search Case");
            let index = find_index_tp(&self.observations, time_point);
            match self.observations[index] {
                Interval(a_tp, b_tp, a_ts, b_ts) => {
                    if time_point == a_tp {
                        //println!("   Left bound case");
                        let left_tp = Literal(time_point, time_stamp);
                        let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                        if self.received_tps.contains(&(time_point + 1)) {
                            self.observations[index] = left_tp;
                        } else {
                            self.observations[index] = left_tp;
                            self.observations.insert(index + 1, right_tp);
                        }
                    } else if time_point == b_tp {
                        //println!("   Right bound case");
                        let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                        let right_tp = Literal(time_point, time_stamp);

                        self.observations[index] = left_tp;
                        self.observations.insert(index + 1, right_tp);
                    } else {
                        //println!("   Middle case");
                        let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                        let middle_tp = Literal(time_point, time_stamp);
                        let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                        self.observations[index] = left_tp;
                        self.observations.splice(index + 1..index + 1, [middle_tp, right_tp]);
                    }
                }
                _ => {}
            }
        }

        fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervalsReturn {
            match self.observations[binary_search_tp(&self.observations, time_point)] {
                Literal(_, b) => InfinityIntervalsReturn::Literal(b),
                Interval(_, _, a, b) => InfinityIntervalsReturn::Interval(a, b),
                InfInterval(_, _) => Empty,
            }
        }

        fn new_associated_interval_tp(&mut self, time_point: usize) -> Option<(usize, usize)> {
            match self.observations[binary_search_tp(&self.observations, time_point)] {
                Literal(_, b) => Some((b, b)),
                Interval(_, _, a, b) => Some((a, b)),
                InfInterval(_, _) => None,
            }
        }

        fn associated_interval_ts_exact(
            &mut self,
            lower_ts: usize,
            upper_ts: usize,
            direction: TimeMode,
        ) -> InfinityIntervalsReturn {
            let new_ind_lower = match find_index_ts(&self.observations, lower_ts) {
                None => None,
                Some(x) => {
                    if let TimeMode::Past = direction {
                        search_lowest_past(&self.observations, x, lower_ts, upper_ts)
                    } else {
                        search_lowest_future(&self.observations, x, lower_ts, upper_ts, self.cleaned_up)
                    }
                }
            };

            let new_ind_upper = match find_index_ts(&self.observations, upper_ts) {
                None => None,
                Some(x) => search_highest(&self.observations, x, lower_ts, upper_ts),
            };

            match (new_ind_lower, new_ind_upper) {
                (Some(low_ind), Some(up_ind)) => {
                    let lower_bound_tp = if let Literal(a, _) = self.observations[low_ind] {
                        a
                    } else {
                        0
                    };
                    let upper_bound_tp = if let Literal(a, _) = self.observations[up_ind] {
                        a
                    } else {
                        0
                    };

                    if lower_bound_tp != upper_bound_tp {
                        InfinityIntervalsReturn::Interval(lower_bound_tp, upper_bound_tp)
                    } else {
                        InfinityIntervalsReturn::Literal(lower_bound_tp)
                    }
                }
                (Some(ind), None) | (None, Some(ind)) => match self.observations[ind] {
                    Literal(a, _) => InfinityIntervalsReturn::Literal(a),
                    Interval(a, b, _, _) => InfinityIntervalsReturn::Interval(a, b),
                    InfInterval(_, _) => Empty,
                },
                (None, None) => Empty,
            }
        }

        fn associated_lower_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
            let ind = find_index_ts(&self.observations, ts).unwrap_or(0);
            let obs = &self.observations;
            // Mirrors the chunked impl: retreat to the smallest resolved tp of
            // the equal-ts run, crossing unresolved gaps whose low_ts bound
            // already pins every tp inside them at >= `ts`.
            let retreat = |mut best: usize, mut i: usize| -> usize {
                while i > 0 {
                    match obs[i - 1] {
                        Literal(a2, b2) if b2 == ts => {
                            best = a2;
                            i -= 1;
                        }
                        Interval(_, _, low_ts2, _) if low_ts2 >= ts => {
                            i -= 1;
                        }
                        _ => break,
                    }
                }
                best
            };
            match obs[ind] {
                Literal(tp, a) => {
                    if a == ts {
                        // Exact hit: retreat over a run of equal timestamps to the
                        // smallest resolved tp with ts(tp) >= ts (mirrors chunked impl).
                        return InfinityIntervalsReturn::Literal(retreat(tp, ind));
                    }
                }
                Interval(tp, _, a, _) => {
                    if ind > 0 && a > 0 && a == ts && tp > 0 {
                        // Gap low_ts ties with the query: retreat over the tied
                        // Literal run ending at tp-1 (mirrors chunked impl).
                        return InfinityIntervalsReturn::Literal(retreat(tp - 1, ind));
                    }
                }
                _ => {}
            }

            if let Some(new_ind) = search_lower_bound(&self.observations, ind, ts) {
                match self.observations[new_ind] {
                    Literal(a, _) => InfinityIntervalsReturn::Literal(a),
                    Interval(a, _, _, _) => {
                        if new_ind > 0 && a > 0 {
                            InfinityIntervalsReturn::Literal(a - 1)
                        } else {
                            Empty
                        }
                    }
                    _ => Empty,
                }
            } else {
                Empty
            }
        }

        fn associated_upper_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
            // The rule read off every segment, not the chunked store's search:
            // the greatest time point with a delivered timestamp at most `ts`.
            self.observations
                .iter()
                .filter_map(|seg| match *seg {
                    Literal(tp, t) if t <= ts => Some(InfinityIntervalsReturn::Literal(tp)),
                    _ => None,
                })
                .last()
                .unwrap_or(Empty)
        }

        fn range_query(&mut self, low: usize, up: usize) -> Vec<InfinityIntervals> {
            let lower = find_index_tp(&self.observations, low);
            let upper = find_index_tp(&self.observations, up);
            (lower..upper + 1)
                .into_iter()
                .map(|ind| self.observations[ind])
                .collect()
        }

        /* Frontier tp is always a Literal */
        fn clean_up_tp(&mut self, frontier_tp: usize) {
            let ind = binary_search_tp(&self.observations, frontier_tp);
            if let Literal(_, _) = self.observations[ind].clone() {
                let x = self.observations.drain(..ind);
                self.cleaned_up = x.len() > 0 || self.cleaned_up;
                // Prune the set only when the bound advances; entries below the old
                // bound were already removed when it was set.
                if frontier_tp > self.cleaned_below {
                    self.cleaned_below = frontier_tp;
                    let bound = self.cleaned_below;
                    self.received_tps.retain(|&tp| tp >= bound);
                }
            };

            self.observations
                .shrink_to(self.observations.len() + RESERVED_EXTRA_SPACE);
        }

        fn clean_up_ts(&mut self, frontier_ts: usize) {
            let mut running_index = 0usize;
            let mut index: Option<usize> = None;

            loop {
                match self.observations[running_index] {
                    Literal(_, ts) if ts <= frontier_ts => index = Some(running_index),
                    Interval(_, _, _, ts_hi) if ts_hi <= frontier_ts => index = Some(running_index),
                    _ => break,
                }
                if running_index < self.observations.len() {
                    running_index += 1
                } else {
                    break;
                }
            }

            if let Some(up) = index {
                // observations[up] is the highest drained segment; the drained prefix covers
                // consecutive tps, so every tp below its successor is cleaned
                let last_tp = match self.observations[up] {
                    Literal(tp, _) => Some(tp),
                    Interval(_, tp_hi, _, _) => Some(tp_hi),
                    InfInterval(_, _) => None,
                };
                if let Some(last_tp) = last_tp {
                    if last_tp + 1 > self.cleaned_below {
                        self.cleaned_below = last_tp + 1;
                    }
                    let bound = self.cleaned_below;
                    self.received_tps.retain(|&tp| tp >= bound);
                }
                let _ = self.observations.drain(..=up);
                self.cleaned_up = true;
            }
        }
    }
}

#[cfg(test)]
mod chunked_differential_tests {
    use super::flat_oracle::FlatObs;
    use super::*;

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) as usize
        }
    }

    // Monotone tp -> ts ground truth with ties: ts is a running sum of 0..=2.
    fn ts_map(lcg: &mut Lcg, n: usize) -> Vec<usize> {
        let mut ts = Vec::with_capacity(n);
        let mut cur = lcg.next() % 3;
        for _ in 0..n {
            ts.push(cur);
            cur += lcg.next() % 3;
        }
        ts
    }

    fn assert_equivalent(cq: &mut ObservationSequence, f: &mut FlatObs, max_tp: usize, ctx: &str) {
        assert_eq!(cq.to_flat(), f.observations, "flat state diverged: {ctx}");
        // Hidden state that later inserts/cleanups depend on (accept/reject via
        // cleaned_below, fragment shapes via received_tps.contains(tp+1), the
        // Future-mode ts_exact branch via cleaned_up). Comparing it here turns
        // probabilistic detection-via-later-op into detection at every checkpoint.
        assert_eq!(cq.cleaned_below, f.cleaned_below, "cleaned_below diverged: {ctx}");
        assert_eq!(cq.cleaned_up, f.cleaned_up, "cleaned_up diverged: {ctx}");
        // The chunked store derives received-tp membership from its Literals now
        // (`known_of`). Comparing the oracle's INDEPENDENTLY maintained HashSet
        // against the chunked store's derived membership keeps full detection power: any
        // accept/reject or fragment-shape divergence still flows from membership
        // (and flat-state equality is asserted at every op), while this assert now
        // additionally verifies the derivation invariant itself — previously it
        // compared two sets maintained by identical bookkeeping, which a shared
        // bookkeeping bug would have passed.
        let mut received: Vec<usize> = f.received_tps.iter().copied().collect();
        received.sort_unstable();
        let mut oracle_received = RunSet::new();
        oracle_received.extend_sorted(received.into_iter().map(Run::point));
        assert_eq!(known_of(&cq.chunks), oracle_received, "received_tps diverged: {ctx}");
        // The store also keeps the received time points as runs (`known`), by
        // its own bookkeeping in insert and both clean-ups; it must hold the
        // oracle's set after every interleaving of them.
        assert_eq!(cq.known, oracle_received, "known diverged: {ctx}");
        assert_eq!(
            cq.highest_resolved_tp(),
            f.observations.iter().rev().find_map(|o| match o {
                Literal(tp, _) => Some(*tp),
                _ => None,
            }),
            "highest_resolved_tp diverged: {ctx}"
        );
        let max_ts = 3 * max_tp + 4;
        for tp in 0..=max_tp + 2 {
            assert_eq!(
                cq.associated_interval_tp(tp),
                f.associated_interval_tp(tp),
                "associated_interval_tp({tp}) diverged: {ctx}"
            );
            assert_eq!(
                cq.new_associated_interval_tp(tp),
                f.new_associated_interval_tp(tp),
                "new_associated_interval_tp({tp}) diverged: {ctx}"
            );
            assert_eq!(
                cq.interval_at(tp),
                f.observations[find_index_tp(&f.observations, tp)],
                "interval_at({tp}) diverged: {ctx}"
            );
            // interval_at_capped is the only re-derived (non-GlobalView) query and
            // feeds Past Once/Since/NegSince ts extraction; sweep it against the
            // flat expression it replaced at every (tp, frontier) pair.
            for ftp in [0, tp / 2, tp, max_tp] {
                assert_eq!(
                    cq.interval_at_capped(tp, ftp),
                    f.observations
                        [find_index_tp_with_upper(&f.observations, find_index_tp(&f.observations, ftp), tp)],
                    "interval_at_capped({tp},{ftp}) diverged: {ctx}"
                );
            }
        }
        for ts in (0..=max_ts).step_by(2) {
            assert_eq!(
                cq.associated_lower_bound_ts(ts),
                f.associated_lower_bound_ts(ts),
                "associated_lower_bound_ts({ts}) diverged: {ctx}"
            );
            assert_eq!(
                cq.associated_upper_bound_ts(ts),
                f.associated_upper_bound_ts(ts),
                "associated_upper_bound_ts({ts}) diverged: {ctx}"
            );
            for hi in [ts, ts + 1, ts + 3, max_ts] {
                for past in [true, false] {
                    let mk = |p: bool| if p { TimeMode::Past } else { TimeMode::Future };
                    assert_eq!(
                        cq.associated_interval_ts_exact(ts, hi, mk(past)),
                        f.associated_interval_ts_exact(ts, hi, mk(past)),
                        "ts_exact({ts},{hi},past={past}) diverged: {ctx}"
                    );
                }
            }
        }
        for lo in (0..=max_tp).step_by(3) {
            for hi in [lo, lo + 2, max_tp + 1] {
                assert_eq!(
                    cq.range_query(lo, hi),
                    f.range_query(lo, hi),
                    "range_query({lo},{hi}) diverged: {ctx}"
                );
            }
        }
    }

    /// A gap followed by a run of tps with equal timestamps (tps 9 and 10 both
    /// dated 6, tps 0..=8 undated, as on data/OpenBugs/soak_flake_168.csv): the
    /// upper-bound tp of ts 6 is the last tp of the run, 10, whether or not the
    /// gap below is dated. It returned 9 while tp 0 was undated, so a past
    /// window's claim grew from [0, 9] to [0, 10] once tp 0 was dated and was
    /// clipped; at 4 workers that gave a spurious NOT SINCE verdict and, behind
    /// a projection, duplicate verdicts.
    #[test]
    fn upper_bound_after_a_gap_is_the_last_tp_of_an_equal_ts_run() {
        let mut chunked = ObservationSequence::init();
        let mut flat = FlatObs::init();
        // the fixture's dates in arrival order, up to tp 10's
        let dates = [(23, 25), (25, 27), (9, 6), (35, 45), (31, 42), (11, 11), (15, 15), (41, 58), (34, 44), (10, 6)];
        for (tp, ts) in dates {
            chunked.insert(tp, ts);
            flat.insert(tp, ts);
        }
        assert_eq!(chunked.associated_upper_bound_ts(6), InfinityIntervalsReturn::Literal(10));
        assert_eq!(flat.associated_upper_bound_ts(6), InfinityIntervalsReturn::Literal(10));
        chunked.insert(0, 0);
        flat.insert(0, 0);
        assert_eq!(chunked.associated_upper_bound_ts(6), InfinityIntervalsReturn::Literal(10));
        assert_eq!(flat.associated_upper_bound_ts(6), InfinityIntervalsReturn::Literal(10));
    }

    /// A run of equal timestamps with a time point inside it whose timestamp
    /// is not delivered yet (233, 235 and 236 at 317 with 234 held, as on
    /// data/OpenBugs/t11_rand.csv at two workers): the upper-bound time point
    /// of 317 is the greatest time point with a delivered timestamp at most
    /// 317, the run's last, 236, wherever the binary search lands in the run,
    /// and it stays 236 once 234's timestamp arrives. Under both landings
    /// below it was 233: advancing from 233 stopped at 234, and the gap at 234
    /// read the run below it only. UNTIL [2,*) then gave a beta at 237 the
    /// window [0, 233] and dropped its verdict.
    #[test]
    fn upper_bound_is_the_last_delivered_time_point_of_an_equal_timestamp_run() {
        let run = [(233, 317), (235, 317), (236, 317)];
        // the timestamps delivered below the run, and the segment the binary
        // search for 317 lands on
        let landings = [
            (vec![], Interval(234, 234, 317, 317)),
            (vec![(230, 300), (231, 310), (232, 316)], Literal(233, 317)),
        ];
        for (below, landing) in landings {
            let mut chunked = ObservationSequence::init();
            let mut flat = FlatObs::init();
            for (tp, ts) in below.into_iter().chain(run) {
                chunked.insert(tp, ts);
                flat.insert(tp, ts);
            }
            let at = find_index_ts(&flat.observations, 317).expect("the run holds 317");
            assert_eq!(flat.observations[at], landing);
            let last = InfinityIntervalsReturn::Literal(236);
            assert_eq!(chunked.associated_upper_bound_ts(317), last, "landing on {landing:?}");
            assert_eq!(flat.associated_upper_bound_ts(317), last, "landing on {landing:?}");
            chunked.insert(234, 317);
            flat.insert(234, 317);
            assert_eq!(chunked.associated_upper_bound_ts(317), last, "234 delivered");
            assert_eq!(flat.associated_upper_bound_ts(317), last, "234 delivered");
        }
    }

    #[test]
    fn differential_fuzz_vs_flat_oracle() {
        let mut lcg = Lcg(0x0b5e55eed);
        for trial in 0..1500 {
            let domain = 8 + lcg.next() % 48;
            let ts = ts_map(&mut lcg, domain + 1);
            let mut chunked = ObservationSequence::init(); // MAX_CHUNK = 4 under test
            let mut flat = FlatObs::init();
            let ops = 30 + lcg.next() % 90;
            let mut cursor = 0usize; // ordered progress; OOO inserts trail behind it
            for op in 0..ops {
                let ctx = format!("trial {trial} op {op}");
                let roll = lcg.next() % 100;
                if roll < 70 {
                    // insert: mostly near the moving frontier, sometimes a stale
                    // revisit (duplicate) or a far-behind straggler
                    let tp = if roll < 50 {
                        cursor = (cursor + lcg.next() % 3).min(domain);
                        cursor.saturating_sub(lcg.next() % 6)
                    } else {
                        lcg.next() % (cursor + 1).min(domain)
                    };
                    chunked.insert(tp, ts[tp]);
                    flat.insert(tp, ts[tp]);
                } else if roll < 80 {
                    let bound = lcg.next() % (cursor + 2);
                    chunked.clean_up_tp(bound);
                    flat.clean_up_tp(bound);
                } else if roll < 85 {
                    let bound_ts = ts[(lcg.next() % (cursor + 1)).min(domain)];
                    chunked.clean_up_ts(bound_ts);
                    flat.clean_up_ts(bound_ts);
                } else {
                    // query-only op: covered by the equivalence sweep below
                }
                if op % 5 == 0 || op + 1 == ops {
                    assert_equivalent(&mut chunked, &mut flat, domain, &ctx);
                } else {
                    assert_eq!(chunked.to_flat(), flat.observations, "{ctx}");
                }
            }
        }
    }

    #[test]
    #[ignore]
    fn ooo_insert_scaling() {
        use std::time::Instant;
        for n in [10_000usize, 50_000, 100_000] {
            let mut lcg = Lcg(0xacce55);
            // shuffled insertion order over 0..n (Fisher-Yates with LCG)
            let mut order: Vec<usize> = (0..n).collect();
            for i in (1..n).rev() {
                order.swap(i, lcg.next() % (i + 1));
            }
            let ts: Vec<usize> = (0..n).map(|tp| tp * 2).collect();

            let t0 = Instant::now();
            let mut chunked = ObservationSequence::with_max_chunk(256);
            for &tp in &order {
                chunked.insert(tp, ts[tp]);
            }
            let d_chunked = t0.elapsed();

            let t0 = Instant::now();
            let mut flat = FlatObs::init();
            for &tp in &order {
                flat.insert(tp, ts[tp]);
            }
            let d_flat = t0.elapsed();

            assert_eq!(chunked.to_flat(), flat.observations);
            println!(
                "n={n:>7}: flat {:>10.3?}  chunked {:>10.3?}  speedup {:>6.1}x",
                d_flat,
                d_chunked,
                d_flat.as_secs_f64() / d_chunked.as_secs_f64()
            );
        }
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    struct XorShift(u64);

    impl XorShift {
        fn below(&mut self, n: usize) -> usize {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            (x % n as u64) as usize
        }
    }

    /// The tp = ts sequence answers every query exactly as a dated store does
    /// once it holds Literal(t, t) for every time point, through any sequence of
    /// clean-ups. Queries stay clear of the dated store's end sentinel, beyond
    /// which only the identity keeps answering; `highest_resolved_tp` is the
    /// highest inserted tp in both.
    #[test]
    fn identity_matches_a_store_with_every_time_point_dated() {
        for seed in 1..400u64 {
            let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 40 + rng.below(120);
            let limit = n - 30;
            let mut order: Vec<usize> = (0..=n).collect();
            for i in (1..order.len()).rev() {
                let j = rng.below(i + 1);
                order.swap(i, j);
            }
            let mut real = ObservationSequence::init();
            let mut ident = ObservationSequence::init_identity();
            for &t in &order {
                real.insert(t, t);
                ident.insert(t, t);
            }
            for step in 0..300 {
                let a = rng.below(limit);
                let b = rng.below(limit);
                let ctx = format!("seed {seed}, step {step}, a {a}, b {b}, cleaned_below {}", real.cleaned_below);
                match rng.below(12) {
                    0 => {
                        real.clean_up_tp(a);
                        ident.clean_up_tp(a);
                    }
                    1 => {
                        real.clean_up_ts(a);
                        ident.clean_up_ts(a);
                    }
                    2 => assert_eq!(real.associated_interval_tp(a), ident.associated_interval_tp(a), "interval_tp: {ctx}"),
                    3 => assert_eq!(real.new_associated_interval_tp(a), ident.new_associated_interval_tp(a), "new_interval_tp: {ctx}"),
                    4 => assert_eq!(
                        real.associated_interval_ts_exact(a, b, TimeMode::Past),
                        ident.associated_interval_ts_exact(a, b, TimeMode::Past),
                        "ts_exact past: {ctx}"
                    ),
                    5 => assert_eq!(
                        real.associated_interval_ts_exact(a, b, TimeMode::Future),
                        ident.associated_interval_ts_exact(a, b, TimeMode::Future),
                        "ts_exact future: {ctx}"
                    ),
                    6 => assert_eq!(real.associated_lower_bound_ts(a), ident.associated_lower_bound_ts(a), "lower_bound: {ctx}"),
                    7 => assert_eq!(real.associated_upper_bound_ts(a), ident.associated_upper_bound_ts(a), "upper_bound: {ctx}"),
                    8 => assert_eq!(real.interval_at(a), ident.interval_at(a), "interval_at: {ctx}"),
                    9 => assert_eq!(real.interval_at_capped(a, b), ident.interval_at_capped(a, b), "interval_at_capped: {ctx}"),
                    10 => assert_eq!(real.range_query(a.min(b), a.max(b)), ident.range_query(a.min(b), a.max(b)), "range_query: {ctx}"),
                    _ => {
                        real.insert(a, a);
                        ident.insert(a, a);
                    }
                }
                assert_eq!(real.cleaned_below, ident.cleaned_below, "cleaned_below: {ctx}");
                assert_eq!(real.cleaned_up, ident.cleaned_up, "cleaned_up: {ctx}");
                assert_eq!(real.highest_resolved_tp(), ident.highest_resolved_tp(), "highest_resolved_tp: {ctx}");
            }
        }
    }

    /// `IdentityInTrace` answers every query as the store fed `insert(t, t)`
    /// for every time point the time messages named, one time point at a
    /// time. The domain grows by ranges from a random start, upwards and
    /// downwards, as the source names them; an activation reads its messages
    /// in the order of their stamps; clean-ups, queries and growth interleave,
    /// growth below a clean-up included. The states are compared between
    /// activations, as the operators read them.
    #[test]
    fn identity_in_trace_matches_a_store_fed_one_time_point_at_a_time() {
        for seed in 1..400u64 {
            let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let start = rng.below(40);
            let mut domain: Option<(usize, usize)> = None;
            let mut real = ObservationSequence::init();
            let mut trace = ObservationSequence::new(TimestampLookup::IdentityInTrace);
            for step in 0..300 {
                let top = domain.map_or(start, |(_, hi)| hi) + 8;
                let a = rng.below(top);
                let b = rng.below(top);
                let ctx = format!(
                    "seed {seed}, step {step}, a {a}, b {b}, domain {domain:?}, cleaned_below {}",
                    real.cleaned_below
                );
                match rng.below(16) {
                    0..=2 => {
                        // One activation: the ranges the source named since
                        // the last one, read in the order of their stamps.
                        let mut batch = Vec::new();
                        for _ in 0..1 + rng.below(3) {
                            let range = match domain {
                                None => (start, start + rng.below(4)),
                                Some((lo, _)) if lo > 0 && rng.below(3) == 0 => {
                                    (lo - 1 - rng.below(lo.min(5)), lo - 1)
                                }
                                Some((_, hi)) => (hi + 1, hi + 1 + rng.below(5)),
                            };
                            domain = Some(domain.map_or(range, |(lo, hi)| (lo.min(range.0), hi.max(range.1))));
                            batch.push(range);
                        }
                        batch.sort_unstable();
                        for (lo, hi) in batch {
                            for t in lo..=hi {
                                real.insert(t, t);
                            }
                            trace.name(&TimeMessage::identity(lo, hi));
                        }
                    }
                    3 => {
                        real.clean_up_tp(a);
                        trace.clean_up_tp(a);
                    }
                    4 => {
                        real.clean_up_ts(a);
                        trace.clean_up_ts(a);
                    }
                    5 => assert_eq!(real.associated_interval_tp(a), trace.associated_interval_tp(a), "interval_tp: {ctx}"),
                    6 => assert_eq!(real.new_associated_interval_tp(a), trace.new_associated_interval_tp(a), "new_interval_tp: {ctx}"),
                    7 => assert_eq!(
                        real.associated_interval_ts_exact(a, b, TimeMode::Past),
                        trace.associated_interval_ts_exact(a, b, TimeMode::Past),
                        "ts_exact past: {ctx}"
                    ),
                    8 => assert_eq!(
                        real.associated_interval_ts_exact(a, b, TimeMode::Future),
                        trace.associated_interval_ts_exact(a, b, TimeMode::Future),
                        "ts_exact future: {ctx}"
                    ),
                    9 => assert_eq!(real.associated_lower_bound_ts(a), trace.associated_lower_bound_ts(a), "lower_bound: {ctx}"),
                    10 => assert_eq!(real.associated_upper_bound_ts(a), trace.associated_upper_bound_ts(a), "upper_bound: {ctx}"),
                    11 => assert_eq!(real.interval_at(a), trace.interval_at(a), "interval_at: {ctx}"),
                    12 => assert_eq!(real.interval_at_capped(a, b), trace.interval_at_capped(a, b), "interval_at_capped: {ctx}"),
                    13 => assert_eq!(real.range_query(a.min(b), a.max(b)), trace.range_query(a.min(b), a.max(b)), "range_query: {ctx}"),
                    _ => {
                        // a time point the trace already has: named again
                        if let Some((lo, hi)) = domain {
                            let t = lo + a % (hi - lo + 1);
                            real.insert(t, t);
                            trace.name(&TimeMessage::identity(t, t));
                        }
                    }
                }
                assert_eq!(real.cleaned_below, trace.cleaned_below, "cleaned_below: {ctx}");
                assert_eq!(real.cleaned_up, trace.cleaned_up, "cleaned_up: {ctx}");
                assert_eq!(real.highest_resolved_tp(), trace.highest_resolved_tp(), "highest_resolved_tp: {ctx}");
                let flat = real.to_flat();
                let view = trace.trace_view();
                assert_eq!(flat, (0..view.len()).map(|gi| view.seg(gi)).collect::<Vec<_>>(), "segments: {ctx}");
            }
        }
    }

    /// The closed form stays small: a range of 10^10 time points is three
    /// segments, and the queries answer without walking it.
    #[test]
    fn identity_in_trace_names_a_far_range_in_constant_space() {
        let far = 10_000_000_000usize;
        let mut trace = ObservationSequence::new(TimestampLookup::IdentityInTrace);
        trace.name(&TimeMessage::identity(5, 5));
        trace.name(&TimeMessage::identity(6, far));
        assert_eq!(trace.trace_view().len(), 1 + (far - 4) + 1);
        assert_eq!(trace.associated_interval_tp(far - 3), InfinityIntervalsReturn::Literal(far - 3));
        assert_eq!(trace.associated_interval_tp(far + 3), Empty);
        assert_eq!(trace.associated_interval_tp(2), InfinityIntervalsReturn::Interval(0, 5));
        assert_eq!(
            trace.associated_interval_ts_exact(far - 7, far - 2, TimeMode::Past),
            InfinityIntervalsReturn::Interval(far - 7, far - 2)
        );
        assert_eq!(trace.associated_upper_bound_ts(far + 9), InfinityIntervalsReturn::Literal(far));
        assert_eq!(trace.associated_lower_bound_ts(3), InfinityIntervalsReturn::Literal(5));
        trace.clean_up_ts(far - 1);
        assert_eq!((trace.cleaned_below, trace.highest_resolved_tp()), (far, Some(far)));
        trace.clean_up_tp(far);
        assert_eq!(trace.interval_at(far + 1), InfInterval(far + 1, far));
    }
}

#[cfg(test)]
mod window_reach_tests {
    use super::{ObservationSequence, TimeSeq};

    /// Whether some time point can carry a timestamp in `[lo, hi]`, from the
    /// known timestamps `known` (time point -> timestamp) of time points
    /// 0..len: a known one, an unknown one between its known neighbours (0
    /// below the first), or one after them (from the last known up).
    fn reachable(known: &[Option<usize>], lo: usize, hi: usize) -> bool {
        let meets = |a: usize, b: usize| a <= hi && lo <= b;
        let len = known.len();
        (0..=len).any(|t| match known.get(t).copied().flatten() {
            Some(ts) => meets(ts, ts),
            None => {
                let below = known[..t.min(len)].iter().rev().find_map(|k| *k).unwrap_or(0);
                let above = known.get(t + 1..).and_then(|r| r.iter().find_map(|k| *k)).unwrap_or(usize::MAX);
                meets(below, above)
            }
        })
    }

    /// On every subset of known timestamps of time points 0..=4 under four
    /// patterns, inserted ascending and descending, the query is exactly the
    /// complement of `reachable` for every window in 0..=14. After a prune
    /// below a known time point it answers only for windows that are out of
    /// reach.
    #[test]
    fn holds_no_time_point_is_exactly_out_of_reach() {
        let patterns: [[usize; 5]; 4] = [[0, 2, 3, 7, 8], [1, 1, 4, 4, 9], [0, 0, 0, 5, 5], [2, 5, 6, 6, 12]];
        let mut dead = 0usize;
        for ts in patterns {
            for subset in 0u32..32 {
                let known: Vec<Option<usize>> = (0..5).map(|t| (subset & (1 << t) != 0).then_some(ts[t])).collect();
                for descending in [false, true] {
                    let mut obs = ObservationSequence::init();
                    let order: Vec<usize> = if descending { (0..5).rev().collect() } else { (0..5).collect() };
                    for t in order.into_iter().filter(|t| known[*t].is_some()) {
                        obs.insert(t, ts[t]);
                    }
                    for lo in 0..=14 {
                        for hi in lo..=14 {
                            let expected = !reachable(&known, lo, hi);
                            assert_eq!(obs.holds_no_time_point(lo, hi), expected, "ts={ts:?} known={known:?} [{lo}, {hi}]");
                            dead += expected as usize;
                        }
                    }
                    for f in (1..5).filter(|f| known[*f].is_some()) {
                        let mut pruned = ObservationSequence::init();
                        for t in (0..5).filter(|t| known[*t].is_some()) {
                            pruned.insert(t, ts[t]);
                        }
                        pruned.clean_up_tp(f);
                        for lo in 0..=14 {
                            for hi in lo..=14 {
                                if pruned.holds_no_time_point(lo, hi) {
                                    assert!(!reachable(&known, lo, hi), "pruned at {f}: ts={ts:?} known={known:?} [{lo}, {hi}]");
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(dead > 0);
    }
}

#[cfg(test)]
mod first_resolved_tests {
    use super::{InfinityIntervals, ObservationSequence, TimeSeq, TimestampLookup};
    use crate::progress::time_message::TimeMessage;

    /// The timestamp of `tp` when it has one: it holds its own `Literal`, as
    /// `resolved_ts` reads it.
    fn timestamp(obs: &ObservationSequence, tp: usize) -> Option<usize> {
        match obs.interval_at(tp) {
            InfinityIntervals::Literal(a, ts) if a == tp => Some(ts),
            _ => None,
        }
    }

    /// Both queries against the time points read one by one up to 40: every
    /// start in 0..=12 and every timestamp in 0..=20.
    fn check(obs: &ObservationSequence, at: &str) {
        for from in 0..=12 {
            let want = (from..=40).find(|t| timestamp(obs, *t).is_some());
            assert_eq!(obs.first_resolved_tp(from), want, "first_resolved_tp({from}), {at}");
        }
        for ts in 0..=20 {
            let want = (0..=40).find(|t| timestamp(obs, *t).is_some_and(|own| own > ts));
            assert_eq!(obs.first_resolved_beyond(ts), want, "first_resolved_beyond({ts}), {at}");
        }
    }

    /// Whether a time point has its timestamp is read off the delivered
    /// timestamps, and the first one above a timestamp does not depend on
    /// where a search lands in a run of equal timestamps: on every subset of
    /// time points 0..=5 delivered under four patterns with ties (so a run of
    /// equal timestamps can hold a time point without one), inserted
    /// ascending and descending, after a prune below each delivered time
    /// point and after a prune up to each timestamp; and under both
    /// identities, named in pieces and pruned both ways.
    #[test]
    fn first_resolved_reads_the_delivered_timestamps() {
        let patterns: [[usize; 6]; 4] = [[0, 2, 2, 2, 5, 5], [1, 1, 1, 4, 9, 9], [3, 3, 6, 6, 6, 6], [0, 1, 2, 3, 4, 5]];
        for ts in patterns {
            for subset in 0u32..64 {
                let delivered: Vec<usize> = (0..6).filter(|t| subset & (1 << t) != 0).collect();
                for descending in [false, true] {
                    let mut obs = ObservationSequence::init();
                    let mut order = delivered.clone();
                    if descending {
                        order.reverse();
                    }
                    for &t in &order {
                        obs.insert(t, ts[t]);
                    }
                    let at = format!("ts={ts:?} delivered={delivered:?} descending={descending}");
                    check(&obs, &at);
                    let rebuilt = || {
                        let mut obs = ObservationSequence::init();
                        for &t in &order {
                            obs.insert(t, ts[t]);
                        }
                        obs
                    };
                    for &f in &delivered {
                        let mut pruned = rebuilt();
                        pruned.clean_up_tp(f);
                        check(&pruned, &format!("{at}, pruned below {f}"));
                    }
                    for bound in 0..=10 {
                        let mut pruned = rebuilt();
                        pruned.clean_up_ts(bound);
                        check(&pruned, &format!("{at}, pruned up to timestamp {bound}"));
                    }
                }
            }
        }
        for lookup in [TimestampLookup::Identity, TimestampLookup::IdentityInTrace] {
            let mut obs = ObservationSequence::new(lookup);
            check(&obs, &format!("{lookup:?}, nothing named"));
            obs.name(&TimeMessage::identity(3, 5));
            check(&obs, &format!("{lookup:?}, 3..=5 named"));
            obs.name(&TimeMessage::identity(6, 9));
            check(&obs, &format!("{lookup:?}, 3..=9 named"));
            obs.clean_up_tp(6);
            check(&obs, &format!("{lookup:?}, pruned below 6"));
            obs.clean_up_ts(7);
            check(&obs, &format!("{lookup:?}, pruned up to timestamp 7"));
        }
    }
}
