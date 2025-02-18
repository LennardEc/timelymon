use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{AllElapsed, ElapsedUpTo, NoneElapsed};
use crate::operators::temporal_shared_functions::build_range;
use crate::timeunits::TimeInterval;
use crate::types::TDataTime;

pub(crate) fn mem_until(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    let a = time_interval.get_raw_start();
    let is_right_infinite = time_interval.is_infinite();
    let b = time_interval.get_raw_end();

    if !is_right_infinite {
        return alpha_ts + a <= beta_ts && alpha_ts + b >= beta_ts;
    }

    if is_right_infinite {
        return alpha_ts + a <= beta_ts
    }

    return false
}

pub(crate) fn relevant_range_0_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => { Some(a..a+1) }
        InfinityIntervalsReturn::Interval(a, b) => { Some(a..b+1) }
        _ => { None }
    }
}

pub(crate) fn relevant_range_a_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => { Some(build_range(a..a + 1, tp)) }
        InfinityIntervalsReturn::Interval(a, b) => { Some(build_range(a..b + 1, tp)) }
        _ => { Some(tp..tp) }
    }
}

pub(crate) fn beta_frontier_to_info(frontier: Option<&TDataTime>) -> BetaFrontierInfo {
    match frontier {
        None => { AllElapsed }
        Some(td) => {
            match td {
                TDataTime::TimePoint(tp) => {
                    if *tp == 0 { NoneElapsed } else { ElapsedUpTo(*tp-1) }
                }
                TDataTime::Top => { AllElapsed }
            }
        }
    }
}