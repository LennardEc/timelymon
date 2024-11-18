use std::cmp::{min};
use std::ops::Range;
use num_format::Locale::be;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::{BetaSatisfactionA, OverlapFreeSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::find_index_sat_a;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSatA;
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    }

    if !betas.timepoints.contains(&tp) {
        let tmp_sats_opt = process_data_eventually_a_inf(tp, time_interval, obs_seq);
        let (start, end, init) = if let Some(range) = tmp_sats_opt {
            (range.start, range.end, true)
        } else {
            (0, 0, false)
        };
        (betas.insert_data)(betas, tp, start, end, init)
    } else {
        vec![]
    }
}

fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) {
    if betas.parked.is_empty() {
        betas.parked.push(FutureSatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, FutureSatA::new((tp, lowest, highest, init)));
    }
}

fn process_data_eventually_a_inf(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<Range<usize>> {
    match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { return None }
            //println!(" Data Literal {:?}\n  Obs {:?}", beta_ts, obs_seq.observations);
            //println!("    {:?}", obs_seq.associated_upper_bound_ts(beta_ts - interval.get_raw_start()));
            let ts = beta_ts - interval.get_raw_start();
            match obs_seq.associated_upper_bound_ts(ts) {
                Literal(a) => { Some(0..a) }
                Interval(_, b) => { Some(0..b) }
                _ => { None }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            println!(" Data Interval [{:?}, {:?}]", low_ts, up_ts);
            if low_ts < interval.get_raw_start() { return None }
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_raw_start()) {
                Literal(a) => { Some(0..a) }
                Interval(_, b) => { Some(0..b) }
                _ => {None}
            }
        }
        _ => {None}
    }
}

pub fn eventually_insert_a_inf(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    betas.timepoints.insert(tp);

    if !init {
        park_a_b(betas, tp, lowest, highest, init);
        return vec![];
    }

    // if tp smaller
    if betas.satisfactions_sat_a.is_empty() {
        betas.satisfactions_sat_a.push(FutureSatA::new((tp, lowest, highest, init)));
        return vec![lowest..highest + 1]
    }


    let mut result = Vec::new();
    if let Some(beta) = betas.satisfactions_sat_a.get_mut(0) {
        if tp > beta.highest_tp {
            result.push(beta.highest+1..highest+1);

            beta.highest_tp = tp;
            beta.lowest_tp = tp;
            beta.highest = highest;

            return result
        }

        // implies tp < beta.highest_tp
        if highest > beta.highest {
            result.push(beta.highest+1..highest+1);
            beta.highest = highest;

            return result
        }
    }
    result
}


pub fn update_variant_a_inf(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    /*println!(" Obs {:?}", obs_seq.observations);
    println!(" Betas  {:?}", betas.satisfactions_sat_a);
    println!(" Parked {:?}", betas.parked);*/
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
            //println!("  Time Literal");
            if beta_ts < interval.get_raw_start() { return None }
            //println!("    {:?}", obs_seq.associated_upper_bound_ts(beta_ts - interval.get_raw_start()));
            let ts = beta_ts - interval.get_raw_start();
            match obs_seq.associated_upper_bound_ts(ts) {
                Literal(b) => { Some(b) }
                Interval(_a, b) => { Some(b) }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            println!("  Time interval");
            if up_ts < interval.get_raw_start() { return None }
            match obs_seq.associated_lower_bound_ts(up_ts - interval.get_raw_start()) {
                Literal(b) => { Some(b) }
                Interval(_a, b) => { Some(b) }
                _ => None
            }
        }
        _ => None
    }
}

pub fn process_time_eventually_a_inf(_betas: &mut BetaSatisfactionA, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> {
    vec![]
}

pub fn is_relevant_a_inf(_beta: &mut BetaSatisfactionA, _tp: usize) -> bool {
    true
}