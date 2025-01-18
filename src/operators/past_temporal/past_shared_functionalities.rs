use std::collections::HashMap;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast;
use crate::operators::data_structures::shared_functionalities::min_tp;
use crate::operators::temporal_shared_functions::build_range;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;

pub fn relevant_range_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    let mut range = Some(tp..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(a..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            } _ => {}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(0..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            } _ => {}
        }
    };
    range
}

pub fn relevant_range_since_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    let mut range = Some(0..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(a..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            }
            _ => {}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(0..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            }
            _ => {}
        }
    };
    range
}

pub fn relevant_range_0_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
            Literal(a) => { Some(a..a+1) }
            InfinityIntervalsReturn::Interval(a, b) => { Some(a..b+1) }
            _ => {None}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => { Some(0..a+1) }
            InfinityIntervalsReturn::Interval(a, b) => { Some(a..b+1) }
            _ => {None}
        }
    } else {
        None
    }
}

pub fn mem_since(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    let a = time_interval.get_raw_start();
    let is_right_infinite = time_interval.is_infinite();
    let b = time_interval.get_raw_end();

    if !is_right_infinite {
        // [a, b] interval
        return beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
    }

    if is_right_infinite && !(a > alpha_ts) {
        // [a, inf) interval
        return beta_ts <= alpha_ts - a
    }

    return false
}

pub fn neg_since_frontier_is_relevant(beta: &mut Box<dyn OverlapFreePartialSequencesPast>, frontier: usize) -> bool {
    if let Some(minimal_tp) = beta.min_tp() {
        minimal_tp < frontier
    } else { false }
}