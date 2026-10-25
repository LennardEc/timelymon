use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::temporal_shared_functions::{build_range, message_selector, with_undated_neighbours};
use crate::progress::time_message::TimeMessage;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use std::ops::Range;

pub fn relevant_range_since_a_b(
    lower: Option<usize>,
    upper: Option<usize>,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    let mut range = Some(0..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
            Literal(a) => range = Some(build_range(a..a + 1, tp)),
            InfinityIntervalsReturn::Interval(a, b) => range = Some(build_range(a..b + 1, tp)),
            _ => {}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => range = Some(build_range(0..a + 1, tp)),
            InfinityIntervalsReturn::Interval(a, b) => range = Some(build_range(a..b + 1, tp)),
            _ => {}
        }
    };
    range
}

/// Same query as [`relevant_range_since_a_b`]; kept as a named alias so the
/// four a>0 ONCE / SINCE-[a,inf) / agg call sites keep reading naturally.
///
/// Historically this copy fell back to the near-empty point selector `tp..tp`
/// when the observation-sequence query could not resolve the window (query
/// returned `Empty`, or the window lay entirely below timestamp 0). `Empty`
/// also fires in incomplete-knowledge OOO states, where skipping the
/// re-examination leaves stale run state: differentially confirmed missing AND
/// spurious verdicts on `A SINCE [2,*) B` under ooo-tuple/ooo-epoch that
/// vanish under the semantically identical `A SINCE [2,10000] B`, whose only
/// range-layer difference is the full-rescan fallback. The returned range is
/// only a SELECTOR of runs/parked seqs to re-examine (per-run updates
/// recompute from obs_seq and are bound-monotone), so the wide fallback is
/// sound and merely costs a scan in the rare unresolved states.
pub fn once_relevant_range_a_b(
    lower: Option<usize>,
    upper: Option<usize>,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    relevant_range_since_a_b(lower, upper, obs_seq, tp)
}

pub fn once_relevant_range_0_b(
    lower: Option<usize>,
    upper: Option<usize>,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
            Literal(a) => Some(a..a + 1),
            InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
            _ => None,
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => Some(0..a + 1),
            InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
            _ => None,
        }
    } else {
        None
    }
}

/// The selector of a ONCE sweep over the time message `m` (ONCE and its
/// aggregation): the time points whose betas a timestamp of `m` can place.
/// A bounded window: the betas whose window reaches a timestamp of `m`, and
/// those at the time points without a timestamp next to one. A window without
/// an end: every beta, up to the last time point of `m`.
pub fn once_message_selector(
    m: &TimeMessage,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<Range<usize>> {
    if interval.is_infinite() {
        return Some(m.hi..m.hi);
    }
    let (lower, upper) = m.past_bounds(&interval);
    let relevant_range = if interval.get_start() == 0 { once_relevant_range_0_b } else { once_relevant_range_a_b };
    message_selector(m, |t| {
        relevant_range(lower, upper, obs_seq, t).map(|range| with_undated_neighbours(range, t, obs_seq))
    })
}

/// The selector of a SINCE sweep over the time message `m` (SINCE and its
/// aggregations): the time points whose betas a timestamp of `m` can reach,
/// up to `m`'s time points themselves under a window starting above 0.
pub fn since_message_selector(
    m: &TimeMessage,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<Range<usize>> {
    let (lower, upper) = m.past_bounds(&interval);
    let relevant_range = if interval.get_start() == 0 { once_relevant_range_0_b } else { relevant_range_since_a_b };
    message_selector(m, |t| relevant_range(lower, upper, obs_seq, t))
}

/// The selector of the ONCE aggregation's sweep inside a LETPAST definition:
/// [`once_message_selector`] without the time points next to a timestamp.
pub fn once_message_selector_in_letpast(
    m: &TimeMessage,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<Range<usize>> {
    if interval.is_infinite() {
        return Some(m.hi..m.hi);
    }
    let (lower, upper) = m.past_bounds(&interval);
    let relevant_range = if interval.get_start() == 0 { once_relevant_range_0_b } else { once_relevant_range_a_b };
    message_selector(m, |t| relevant_range(lower, upper, obs_seq, t))
}

pub fn mem_since(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    let a = time_interval.get_start();
    let is_right_infinite = time_interval.is_infinite();
    let b = time_interval.get_raw_end();

    if !is_right_infinite {
        // [a, b] interval
        return beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b;
    }

    if is_right_infinite && !(a > alpha_ts) {
        // [a, inf) interval
        return beta_ts <= alpha_ts - a;
    }

    return false;
}

/// `(ts, interval)`-signature adapter for the a>0 finite-window ONCE
/// aggregation operators (`once_agg`, off the LETPAST cycle and on it, selects its range
/// function by interval shape, so all `_special` variants share one
/// signature). The bound derivation matches the non-agg call sites of
/// [`once_relevant_range_a_b`]; the query is delegated so the full-rescan
/// fallback applies here too. The historical private copy fell back to the
/// point selector `tp..tp` when the window could not be resolved (OOO
/// incomplete-knowledge states), skipping re-examination of stale runs:
/// differentially confirmed missing AND spurious aggregation verdicts on
/// `z <- SUM x; y (ONCE [2,6] A(x,y))` under ooo-tuple
/// (data/Aggregation/once_agg_ab_oootuple.order).
pub fn once_relevant_range_a_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    let a = interval.get_start();
    let lower = if a > ts { None } else { Some(ts - a) };
    let b = interval.get_raw_end();
    let upper = if b > ts { None } else { Some(ts - b) };
    once_relevant_range_a_b(lower, upper, obs_seq, tp)
}

pub fn once_relevant_range_0_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    let a = interval.get_start();
    let lower = if a > ts { None } else { Some(ts - a) };
    let b = interval.get_raw_end();
    let upper = if b > ts { None } else { Some(ts - b) };

    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
            Literal(a) => Some(a..a + 1),
            InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
            _ => None,
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => Some(0..a + 1),
            InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
            _ => None,
        }
    } else {
        None
    }
}

pub fn once_relevant_range_0_a_inf_special(
    _ts: usize,
    _interval: TimeInterval,
    _obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    Some(tp..tp)
}

#[allow(unused)]
fn analyze_vec(v: Vec<(Valuation, Vec<TransmissionRange>)>) {
    let (sum, num_ranges) = v.iter().fold((0usize, 0usize), |(sum, num), (_, elem)| {
        println!("  {:?}", elem);
        (sum + analyze_range(elem.clone()), num + elem.len())
    });
    println!(
        "overall length of ranges {:?}\nNumber of ranges {:?}\nAverage range {:?}\n",
        sum,
        num_ranges,
        (sum / num_ranges)
    );
}

#[allow(unused)]
fn analyze_range(v: Vec<TransmissionRange>) -> usize {
    v.iter().fold(0usize, |c, r| match r {
        TransmissionRange::Single(_) => c + 1,
        TransmissionRange::Multiple(s, e) => c + (e - s),
    })
}

#[cfg(test)]
mod fallback_tests {
    use super::*;

    /// When the window cannot be resolved (here: interval start above the
    /// timestamp, so `lower == None` and the obs_seq is never queried), the
    /// a>0 ONCE/SINCE selector must fall back to the sound full-rescan range
    /// `0..tp` — identical to `relevant_range_since_a_b` — not the point
    /// selector `tp..tp` that skipped re-examination of stale runs.
    #[test]
    fn unresolved_window_falls_back_to_full_rescan() {
        let mut obs = ObservationSequence::init();
        assert_eq!(once_relevant_range_a_b(None, None, &mut obs, 7), Some(0..7));
        assert_eq!(
            once_relevant_range_a_b(None, None, &mut obs, 7),
            relevant_range_since_a_b(None, None, &mut obs, 7)
        );
    }

    /// The `(ts, interval)` adapter used by the a>0 ONCE aggregation
    /// operators must share the same full-rescan fallback (it historically
    /// kept the point selector `tp..tp`).
    #[test]
    fn special_unresolved_window_falls_back_to_full_rescan() {
        use crate::TS;
        let mut obs = ObservationSequence::init();
        // Interval start above the timestamp: `lower == None`, obs_seq never
        // queried -- the selector must still be the sound full rescan.
        let interval = TimeInterval::new(2, TS::FINITE(6));
        assert_eq!(
            once_relevant_range_a_b_special(1, interval, &mut obs, 7),
            Some(0..7)
        );
    }
}
