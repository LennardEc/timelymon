use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::temporal_shared_functions::build_range;
use crate::timeunits::TimeInterval;
use std::ops::Range;

pub(crate) fn mem_until(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    return if !time_interval.is_infinite() {
        alpha_ts + time_interval.get_start() <= beta_ts
            && alpha_ts + time_interval.get_raw_end() >= beta_ts
    } else {
        alpha_ts + time_interval.get_start() <= beta_ts
    };
}

pub(crate) fn eventually_relevant_range_0_b(
    lower: usize,
    upper: usize,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        Literal(a) => Some(a..a + 1),
        InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
        _ => None,
    }
}

pub(crate) fn eventually_relevant_range_a_b(
    lower: usize,
    upper: usize,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        Literal(a) => Some(build_range(a..a + 1, tp)),
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

pub(crate) fn eventually_relevant_range_a_inf(
    lower: usize,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    // [a,∞): every timepoint whose (already resolved) timestamp is >= `lower` is in
    // the window; timepoints with unresolved timestamps are repaired when theirs arrives.
    match obs_seq.associated_lower_bound_ts(lower) {
        Literal(a) => {
            let end = obs_seq.highest_resolved_tp().unwrap_or(a);
            Some(build_range(a..end + 1, tp))
        }
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

pub(crate) fn eventually_relevant_range_0_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(
        ts + interval.get_start(),
        ts + interval.get_raw_end(),
        Future,
    ) {
        Literal(a) => Some(a..a + 1),
        InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
        _ => None,
    }
}

pub(crate) fn eventually_relevant_range_a_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(
        ts + interval.get_start(),
        ts + interval.get_raw_end(),
        Future,
    ) {
        Literal(a) => Some(build_range(a..a + 1, tp)),
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

pub(crate) fn safe_cut_off(
    tp: usize,
    upper_bound: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(tp, tp, Future) {
        if upper_bound > current_ts {
            return None;
        }
        let cut_off = current_ts - upper_bound;
        match obs_seq.associated_interval_ts_exact(cut_off, cut_off, Future) {
            Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
            _ => None,
        }
    } else {
        None
    }
}
