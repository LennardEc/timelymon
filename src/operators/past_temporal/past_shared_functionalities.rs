use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::temporal_shared_functions::build_range;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};

pub fn relevant_range_since_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    let mut range = Some(0..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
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

pub fn once_relevant_range_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    let mut range = Some(tp..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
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

pub fn once_relevant_range_0_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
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

pub fn once_relevant_range_a_b_special(ts: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    let mut range = Some(tp..tp);
    let a = interval.get_raw_start();
    let lower = if a > ts { None } else { Some(ts - a) };
    let b = interval.get_raw_end();
    let upper = if b > ts { None } else { Some(ts - b) };

    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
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

pub fn once_relevant_range_0_b_special(ts: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    let a = interval.get_raw_start();
    let lower = if a > ts { None } else { Some(ts - a) };
    let b = interval.get_raw_end();
    let upper = if b > ts { None } else { Some(ts - b) };

    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap(), Past) {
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

pub fn once_relevant_range_0_a_inf_special(_ts: usize, _interval: TimeInterval, _obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    Some(tp..tp)
}

#[allow(unused)]
fn analyze_vec(v: Vec<(Valuation, Vec<TransmissionRange>)>) {
    let (sum, num_ranges) = v.iter().fold((0usize, 0usize), |(sum, num), (_, elem)| {
        println!("  {:?}", elem);
        (sum + analyze_range(elem.clone()), num + elem.len())
    });
    println!("overall length of ranges {:?}\nNumber of ranges {:?}\nAverage range {:?}\n",sum, num_ranges, (sum / num_ranges));
}

#[allow(unused)]
fn analyze_range(v: Vec<TransmissionRange>) -> usize {
    v.iter().fold(0usize, |c, r|
        match r {
            TransmissionRange::Single(_) => c + 1,
            TransmissionRange::Multiple(s,e) => c + (e-s)
        }
    )
}