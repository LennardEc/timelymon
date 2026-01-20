use std::cmp::{max};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionAInf};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatAInf};
use crate::operators::data_structures::shared_functionalities::{max_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if tp == 0 { return vec![]; }
    let (end, init) = process_data_eventually_a_inf(tp, time_interval, obs_seq);
    eventually_insert_a_inf(betas, tp, end, init)
}

fn process_data_eventually_a_inf(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, bool) {
    let res = match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { return (0, false) }
            match obs_seq.associated_upper_bound_ts( beta_ts - interval.get_raw_start()) {
                Literal(up) | Interval(_, up) => { Some(0..up) } _ => { None }
            }
        }
        Interval(low_ts, _up_ts) => {
            if low_ts < interval.get_raw_start() { return (0, false) }
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_raw_start()) {
                Literal(up) | Interval(_, up) => { Some(0..up) } _ => {None}
            }
        } _ => {None}
    };

    if let Some(range) = res { (range.end, true) } else { (0, false) }
}

fn eventually_insert_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if !betas.initialized {
        betas.satisfactions = FutureSatAInf::new((tp, highest, init));
        betas.initialized = true;
        if init {
            betas.min_tp = Some(0usize);
            betas.max_tp = max_tp(betas.max_tp, tp);
        }
        return if init { vec![0..highest+1] } else { vec![] }
    }

    betas.max_tp = max_tp(betas.max_tp, tp);

    let mut result = Vec::new();
    if betas.satisfactions.init && init {
        if tp > betas.satisfactions.tp {
            if highest > betas.satisfactions.highest {
                result.push(betas.satisfactions.highest+1..highest+1);
                betas.satisfactions.highest = highest;
                betas.satisfactions.tp = tp;
            }
        }

        return result
    }

    if betas.satisfactions.init && !init {
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        return result
    }

    if !betas.satisfactions.init && init {
        result.push(0..highest+1);
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        betas.satisfactions.highest = highest;
        betas.satisfactions.init = true;
        return result
    }

    if !betas.satisfactions.init && !init {
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        return result
    }
    result
}


pub fn update_variant_a_inf(betas: &mut BetaSatisfactionAInf, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if !betas.initialized { return res }
    if let Some(new_highest) = process_time_eventually_a_inf_in(betas.satisfactions.tp, obs_seq, time_interval) {
        if !betas.satisfactions.init {
            res.push(0..new_highest+1);
            betas.satisfactions.init = true;
            betas.satisfactions.highest = new_highest;
        } else {
            if new_highest > betas.satisfactions.highest {
                res.push(betas.satisfactions.highest+1..new_highest+1);
                betas.satisfactions.highest = new_highest;
            }
        }
    }
    res
}

fn process_time_eventually_a_inf_in(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { return None }
            match obs_seq.associated_upper_bound_ts(beta_ts - interval.get_raw_start()) {
                Literal(b) | Interval(_, b) => { Some(b) } _ => None
            }
        }
        Interval(low_ts, _up_ts) => {
            if low_ts < interval.get_raw_start() { return None }
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_raw_start()) {
                Literal(b) | Interval(_, b) => { Some(b) } _ => None
            }
        } _ => None
    }
}