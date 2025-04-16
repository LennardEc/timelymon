use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionA};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::find_index_sat_a;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSatA;
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if tp == 0 || betas.timepoints.contains(&tp) { return vec![]; }
    let (start, end, init) = process_data_eventually_a_inf(tp, time_interval, obs_seq);
    (betas.insert_data)(betas, tp, start, end, init)
}

fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.parked.is_empty() {
        betas.parked.push(FutureSatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, FutureSatA::new((tp, lowest, highest, init)));
    }
    vec![]
}

fn process_data_eventually_a_inf(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, usize, bool) {
    let res = match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { return (0, 0, false) }
            match obs_seq.associated_upper_bound_ts( beta_ts - interval.get_raw_start()) {
                Literal(up) | Interval(_, up) => { Some(0..up) } _ => { None }
            }
        }
        Interval(low_ts, _up_ts) => {
            if low_ts < interval.get_raw_start() { return (0, 0, false) }
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_raw_start()) {
                Literal(up) | Interval(_, up) => { Some(0..up) } _ => {None}
            }
        } _ => {None}
    };

    if let Some(range) = res { (range.start, range.end, true) } else { (0, 0, false) }
}

pub fn eventually_insert_a_inf(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    betas.timepoints.insert(tp);

    if !init {
        return park_a_b(betas, tp, lowest, highest, init)
    }

    // if tp smaller
    if betas.satisfactions_sat_a.is_empty() {
        betas.satisfactions_sat_a.push(FutureSatA::new((tp, lowest, highest, init)));
        return vec![lowest..highest + 1]
    }


    let mut result = Vec::new();
    let beta = betas.satisfactions_sat_a.get_mut(0).unwrap();
    if tp > beta.highest_tp {
        result.push(beta.highest+1..highest+1);

        beta.highest_tp = max(beta.highest_tp, tp);
        beta.lowest_tp  = min(beta.lowest_tp, tp);
        beta.highest    = max(beta.highest, highest);
        return result
    }

    // implies tp < beta.highest_tp
    if highest > beta.highest {
        result.push(beta.highest+1..highest+1);
        beta.highest = highest;
        return result
    }

    result
}


pub fn update_variant_a_inf(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    process_time_once_a_inf(betas, time_interval, obs_seq, 0..0)
}

fn process_unpark_eventually_a_inf(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<(usize, usize)> {
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in 0..betas.parked.len() {
        if let Some(new_upper) = process_time_eventually_a_inf_in(betas.parked[index].highest_tp, obs_seq, time_interval) {
            pending_updates.push((betas.parked[index].highest_tp, new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        betas.parked.remove(index-offset);
        offset += 1;
    }

    pending_updates
}

pub fn process_time_once_a_inf(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    // unpark
    if !betas.parked.is_empty() && obs_seq.observations.len() > 1 {
        for (tp, new_higher) in process_unpark_eventually_a_inf(betas, time_interval, obs_seq) {
            res.append(&mut (betas.insert_data)(betas, tp, 0, new_higher, true));
        }
    }

    if let Some(beta) = betas.satisfactions_sat_a.get_mut(0) {
        if let Some(new_highest) = process_time_eventually_a_inf_in(beta.highest_tp, obs_seq, time_interval) {
            if new_highest > beta.highest {
                res.push(beta.highest+1..new_highest+1);
                beta.highest = new_highest;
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

pub fn process_time_eventually_a_inf(_betas: &mut BetaSatisfactionA, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> { vec![] }

pub fn is_relevant_a_inf(_beta: &mut BetaSatisfactionA, _tp: usize) -> bool { true }