use std::cmp::{max, min};
use std::collections::{BTreeSet};
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceA, FutureSatsA, SearchableSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{compressed_updates_future_ab};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};



pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    if tp == 0 { return (valuation, vec![]) };
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) { if sats.timepoints.contains(&tp) { return (valuation, vec![]) } }
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    // compute satisfactions
    if let Some(sat) = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp) {
        insert_into_sats(beta_alpha, valuation.clone(), sat)
    } else {
        (valuation.clone(), vec![])
    }
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<FutureSatA> {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    //println!("Literal {:?}", beta_ts);
                    if beta_ts < interval.get_raw_start() { None } else {
                        let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
                        let upper_bound_ts = beta_ts - interval.get_raw_start();
                        match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts, Future) {
                            InfinityIntervalsReturn::Literal(a) => {
                                //println!(" a {a}");
                                if a >= seq_low as usize {
                                    //println!(" Case 1");
                                    Some(init_sat_a(tp, seq_low as usize, a, seq_up as usize, a, true))
                                } else {
                                    //println!(" Case 1.1");
                                    Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                                }
                            }
                            InfinityIntervalsReturn::Interval(a, b) => {
                                //println!(" a {a}  b {b}");
                                if a >= seq_low as usize && b >= seq_low as usize {
                                    //println!(" Case 2");
                                    Some(init_sat_a(tp, seq_low as usize, a, seq_up as usize, b, true))
                                } else if a < seq_low as usize && b >= seq_low as usize {
                                    //println!(" Case 2.1");
                                    Some(init_sat_a(tp, seq_low as usize, seq_low as usize, seq_up as usize, b, true))
                                } else {
                                    //println!(" Case 2.2");
                                    Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                                }
                            }
                            _ => {
                                //println!(" Case 3");
                                Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                            }
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    //println!("Interval {:?}", (low_ts, up_ts));
                    if low_ts < interval.get_raw_start() {
                        //println!("early");
                        if up_ts >= interval.get_raw_start() {
                            Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                        } else { None }
                    } else {
                        let lowest = if up_ts >= interval.get_raw_end() {up_ts - interval.get_raw_end()} else {0};
                        let highest = low_ts - interval.get_raw_start();
                        if lowest < highest {
                            match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
                                InfinityIntervalsReturn::Literal(a) =>  {
                                    if a >= seq_low as usize {
                                        //println!(" Case 1");
                                        Some(init_sat_a(tp, seq_low as usize, a, seq_up as usize, a, true))
                                    } else {
                                        //println!(" Case 1.1");
                                        Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    if a >= seq_low as usize && b >= seq_low as usize {
                                        //println!(" Case 2");
                                        Some(init_sat_a(tp, seq_low as usize, a, seq_up as usize, b, true))
                                    } else if a < seq_low as usize && b >= seq_low as usize {
                                        //println!(" Case 2.1");
                                        Some(init_sat_a(tp, seq_low as usize, seq_low as usize, seq_up as usize, b, true))
                                    } else {
                                        //println!(" Case 2.2");
                                        Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                                    }
                                }
                                _ => {
                                    //println!(" Case 3");
                                    Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                                }
                            }
                        } else {
                           // println!("Exit case {:?}", (lowest, highest));
                            //println!(" Interval {:?}", (low_ts, up_ts));
                            Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                        }
                    }
                }
                _ => {
                    //println!(" Case 5");
                    Some(init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false))
                }
            }
        }
        Literal(_) => { Some(init_sat_a(tp, tp, tp, tp, tp, false)) }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, sat: FutureSatA) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        // insert or park into existing sats
        sats.timepoints.insert(sat.current_tp);
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        let res = if sat.init { insert_into_satisfactions(sats, sat) } else { insert_into_park(sats, sat) };
        (valuation, res)
    } else {
        //create new sats and either park or insert new sat
        let tps = BTreeSet::from([sat.current_tp]);
        if sat.init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = FutureSatsA {
                timepoints: tps, parked: vec![], min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp), satisfactions: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![res])
        } else {
            let new_sats = FutureSatsA {
                timepoints: tps, satisfactions: vec![],
                min_tp: Some(sat.current_tp), max_tp: Some(sat.current_tp), parked: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![])
        }
    }
}

fn insert_into_park(sats: &mut FutureSatsA, sat: FutureSatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() { sats.parked.push(sat); } else {
        sats.parked.insert(find_index_sat_a(&sats.parked, sat.current_tp).unwrap(), sat);
    }
    vec![]
}

fn insert_into_satisfactions(sats: &mut FutureSatsA, sat: FutureSatA) -> Vec<Range<usize>> {
    //park or insert
    if sats.satisfactions.is_empty() {
        // case 1 trivial insert
        //println!(" Case 1");
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.satisfactions.push(sat);
        return res
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.satisfactions, sat.current_tp);
    let (pred_overlap, succ_overlap) = match (opt_pred, opt_succ) {
        (Some(pred_ind), Some(succ_ind)) => {
            let highest = sats.satisfactions.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;

            let lowest = sats.satisfactions.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (pred_overlap, succ_overlap)
        }
        (None, Some(succ_ind)) => {
            let lowest = sats.satisfactions.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (false, succ_overlap)
        }
        (Some(pred_ind), None) => {
            let highest = sats.satisfactions.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;
            (pred_overlap, false)
        }
        (None, None) => (false, false)
    };

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        //println!(" Case 2\n  {:?}\n  {:?}", sat, sats.satisfactions_sat_a);
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        //println!(" Case 3\n  {:?}\n  {:?}", sat, sats.satisfactions_sat_a);
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        //println!(" Case 4\n  {:?}\n  {:?}", sat, sats.satisfactions_sat_a);
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        //println!(" Case 5\n  {:?}\n  {:?}", sat, sats.satisfactions_sat_a);
        insert_handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
    };
}

fn remove_loop(betas: &mut FutureSatsA, pred_index: usize, lowest: usize) -> (Vec<FutureSatA>, usize, usize) {
    let mut update_counter = 0usize;
    let mut offset = 0usize;
    let mut remove_stack = Vec::new();
    if pred_index == 0 {return (vec![], 0, 1)}
    let mut index = pred_index - 1;
    loop {
        if let Some(pred_next) = betas.satisfactions.get(index) {
            let overlap = lowest <= pred_next.highest_out || pred_next.highest_out + 1 == lowest;
            let lower = lowest < pred_next.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                offset += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                offset += 1;
                if index > 0 { index -= 1 } else { break }
            }
        } else {
            break
        }
    }
    (remove_stack, offset, update_counter)
}

fn insert_handle_pred(betas: &mut FutureSatsA, sat: FutureSatA, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) = remove_loop(betas, index, sat.lowest_out);
    offset += tmp_offset;

    let pred = betas.satisfactions.get_mut(index-offset).unwrap();
    for prev_next in remove_stack.iter() {
        range.push(prev_next.highest_out+1..pred.lowest_out);
        pred.lowest_out = prev_next.lowest_out;
        pred.lowest_seq = prev_next.lowest_seq;
        pred.prev_tp = prev_next.prev_tp;
    }

    if pred.highest_out < sat.highest_out {
        range.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out;
        pred.highest_seq = sat.highest_seq;
    }

    if sat.lowest_out < pred.lowest_out {
        range.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
        pred.lowest_seq = sat.lowest_seq;
    }

    pred.prev_tp = min(pred.prev_tp, sat.prev_tp);
    pred.current_tp = max(pred.current_tp, sat.current_tp);
    range
}

fn insert_handle_succ(betas: &mut FutureSatsA, sat: FutureSatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = betas.satisfactions.get_mut(index).unwrap();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }
    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
    ranges
}

fn insert_handle_pred_succ(betas: &mut FutureSatsA, sat: FutureSatA, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) = remove_loop(betas, pred_index+1, sat.lowest_out);
    for prev_next in remove_stack.iter() {
        res.push(prev_next.highest_out+1..new_elem.lowest_out);
        new_elem.lowest_out = prev_next.lowest_out;
        new_elem.lowest_seq = prev_next.lowest_seq;
        new_elem.prev_tp = prev_next.prev_tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
        new_elem.lowest_seq = sat.lowest_seq;
    }

    let off_set = if offset > 0 { offset-1 } else { offset };
    if pred_index >= off_set {
        let new_ind = pred_index-off_set;
        if new_ind >= betas.satisfactions.len() {
            betas.satisfactions.push(new_elem);
        } else {
            betas.satisfactions.insert(new_ind, new_elem);
        }
    } else {
        betas.satisfactions.insert(0, new_elem);
    }
    res
}





pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequenceA, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if let Some(new_interval) = beta_alpha.satisfactions.insert(tp) {
        let mut result = Vec::with_capacity(4);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            // find relevant entries
            if !sats.satisfactions.is_empty() || !sats.parked.is_empty() {
                // perform the update
                let res = insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq);
                if !res.is_empty() { result.push((valuation.clone(), res)); }
            }
        }
        result
    } else { vec![] }
}

fn insert_alpha_sats_update(sats: &mut FutureSatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    // perform the update
    let new_interval_ind = match new_interval {
        Literal(a) => { Interval(a, a+1) },
        Interval(a, b) => { Interval(a, b+1) }
    };

    let ind_a_op  = sats.relevant_sats_a_b(new_interval_ind);
    let park_a_op = sats.relevant_sats_parked_a_b(new_interval_ind);
    if ind_a_op.is_none() && park_a_op.is_none() { return vec![]; }

    let mut res = Vec::new();
    if park_a_op.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    if ind_a_op.is_none() { return res; }

    let (lower_ind, upper_ind) = if park_a_op.is_none() {
        ind_a_op.unwrap()
    } else {
        sats.relevant_sats_a_b(new_interval).unwrap_or((1,0))
    };

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind+1).len());
    //println!("  {:?}", (lower_ind, upper_ind+1));
    for index in lower_ind..upper_ind+1 {
        //println!("    Index {:?}", index);
        if let Some(sat) = sats.satisfactions.get(index) {
            if sat.prev_tp == sat.current_tp {
                if let Some((new_lower, new_upper)) = insert_alpha_sats_update_same_tp(sats, new_interval, interval, obs_seq, index) {
                    pending_updates.push((index, new_lower, new_upper));
                }
            } else {
                if let Some((new_lower, new_upper)) = insert_alpha_sats_update_different_tp(sats, new_interval, interval, obs_seq, index) {
                    pending_updates.push((index, new_lower, new_upper));
                }
            }
        }
    }
    if pending_updates.is_empty() { return res }

    let mut results = perform_alpha_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn perform_alpha_updates(sats: &mut FutureSatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0usize;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = sats.satisfactions.get_mut(new_ind).unwrap();

        if remove_stack.is_empty() { update_counter += 1; }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }

        for next_pred in remove_stack {
            results.push(next_pred.highest_out+1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
            new_beta.lowest_seq = next_pred.lowest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

fn insert_alpha_sats_update_same_tp(sats: &mut FutureSatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.satisfactions.get_mut(index) {
        let (lower, upper) = new_interval.flatten();

        let connects_to_tp = upper+1 == sat.lowest_seq || upper >= sat.lowest_seq || upper+1 == sat.prev_tp || upper+1 == sat.current_tp;
        let relevant = lower < sat.lowest_seq || sat.highest_seq < upper;
        if connects_to_tp && relevant {
            //println!("Inside {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.lowest_seq = min(lower, sat.lowest_seq);
                let adj_new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                if adj_new_up > sat.highest_out {
                    upper_op = Some(adj_new_up);
                }

                let adj_new_low = if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low };
                if adj_new_low < sat.lowest_out {
                    lower_op = Some(adj_new_low);
                }
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_sats_update_different_tp(sats: &mut FutureSatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.satisfactions.get_mut(index) {
        let (lower, upper) = new_interval.flatten();

        let connects_to_tp = upper+1 == sat.lowest_seq || upper >= sat.lowest_seq;
        let relevant = lower < sat.lowest_seq || sat.highest_seq < upper;
        if connects_to_tp && relevant {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.lowest_seq = min(lower, sat.lowest_seq);

                if new_up > sat.highest_out {
                    upper_op = if new_up > sat.highest_seq {
                        if sat.highest_seq > sat.highest_out {
                            Some(sat.highest_seq)
                        } else { None }
                    } else { Some(new_up) };
                }

                if new_low < sat.lowest_out {
                    lower_op = if new_low < sat.lowest_seq {
                        if sat.lowest_seq < sat.lowest_out {
                            Some(sat.lowest_seq)
                        } else { None }
                    } else { Some(new_low) };
                }
            }

            if let Some((new_low, _new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
                if new_low < sat.lowest_out {
                    lower_op = if new_low < sat.lowest_seq {
                        if sat.lowest_seq < sat.lowest_out {
                            Some(sat.lowest_seq)
                        } else { None }
                    } else { Some(new_low) };
                }
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<(usize, usize)> {
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            //println!(" Literal {:?}", beta_ts);
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let up_ts =  if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
            //println!("    {:?}", (low_ts, up_ts));
            //println!("    {:?}", obs_seq.associated_interval_ts_exact(low_ts, up_ts));
            if beta_ts >= interval.get_raw_start() {
                match obs_seq.associated_interval_ts_exact(low_ts, up_ts, Future) {
                    InfinityIntervalsReturn::Literal(b) => { Some((b, b)) }
                    InfinityIntervalsReturn::Interval(a, b) => { Some((a, b)) }
                    _ => { None }
                }
            } else { None }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            //println!(" Interval {:?}", (low_ts, up_ts));
            let lower = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            let upper = if low_ts >= interval.get_raw_start() { low_ts - interval.get_raw_start() } else { 0 };
            //println!("    {:?}", (lower, upper));
            //println!("    {:?}", obs_seq.associated_interval_ts_exact(lower, upper));
            if lower < upper {
                match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
                    InfinityIntervalsReturn::Literal(b) => { Some((b, b)) }
                    InfinityIntervalsReturn::Interval(a, b) => { Some((a, b)) }
                    _ => { None }
                }
            } else { None }
        }
        _ => { None }
    }
}






pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequenceA, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if !sats.satisfactions.is_empty() || !sats.parked.is_empty() {
                let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
                if !res.is_empty() { result.push((valuation.clone(), res)); }
            }
        }
        //println!("");
    }
    result
}

fn update_time_sats(sats: &mut FutureSatsA, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    if let Some(new_interval) = new_interval_op {
        let relevant_interval = Interval(relevant_range.start, relevant_range.end);
        let range_opt = sats.relevant_sats_a_b(relevant_interval);
        let parked_opt = sats.relevant_sats_parked_a_b(relevant_interval);

        if range_opt.is_none() && parked_opt.is_none() { return vec![] }

        //unpark and insert
        let mut delayed_updates = Vec::new();
        if parked_opt.is_some() && sats.parked.len() > 0 {
            let (lower_ind, upper_ind) = parked_opt.unwrap();
            for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
                delayed_updates.push(sat);
            }
        }

        let (lower_ind, upper_ind) = range_opt.unwrap_or((1,0));
        let mut pending_updates_raw = Vec::with_capacity((lower_ind..upper_ind).len());
        for index in lower_ind..upper_ind+1 {
            if let Some((new_lower, new_upper)) = time_update_sats(sats, interval, obs_seq, index) {
                pending_updates_raw.push((index, new_lower, new_upper));
            }
        }

        if pending_updates_raw.is_empty() && delayed_updates.is_empty() { return vec![] }
        let (pending_updates, mut decompression_results) = compressed_updates_future_ab(pending_updates_raw, sats);
        if pending_updates.is_empty() && delayed_updates.is_empty() { return decompression_results }
        let mut results = if !pending_updates.is_empty() { perform_time_updates(sats, pending_updates) } else { vec![] };

        for update in delayed_updates { results.append(&mut insert_into_satisfactions(sats, update)); }

        results.append(&mut decompression_results);
        results
    } else { vec![] }
}

fn time_update_sats(sats: &mut FutureSatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    if let Some(sat) = sats.satisfactions.get_mut(index) {
        if sat.prev_tp == sat.current_tp {
            let mut l = None;
            let mut r = None;
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                let adj_low = if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low };
                let adj_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };

                if adj_low < sat.lowest_out {
                    l = Some(adj_low);
                }

                if adj_up > sat.highest_out {
                    r = Some(adj_up);
                }
            }

            return match (l, r) {
                (Some(x), Some(y)) => Some((x,y)),
                (Some(x), None) | (None, Some(x)) => Some((x,x)),
                (_,_) => None
            }
        } else {
            // handle prev tp and current tp
            let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
            let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

            let mut ll = None;
            let mut lr = None;
            let mut ul = None;
            let mut ur = None;

            return match (prev_opt, curr_opt) {
                (Some((prev_new_low, prev_new_up)), Some((curr_new_low, curr_new_up))) => {
                    let prev_new_low = if prev_new_low < sat.lowest_seq { sat.lowest_seq } else { prev_new_low };
                    if prev_new_low <= sat.highest_seq && prev_new_low < sat.lowest_out {
                        ll = Some(prev_new_low);
                    }

                    let curr_new_low = if curr_new_low < sat.lowest_seq { sat.lowest_seq } else { curr_new_low };
                    if curr_new_low <= sat.highest_seq && curr_new_low < sat.lowest_out {
                        ul = Some(curr_new_low);
                    }

                    let prev_new_up = if prev_new_up > sat.highest_seq { sat.highest_seq } else { prev_new_up };
                    if prev_new_up <= sat.highest_seq && prev_new_up > sat.highest_out {
                        lr = Some(prev_new_up);
                    }

                    let curr_new_up = if curr_new_up > sat.highest_seq { sat.highest_seq } else { curr_new_up };
                    if curr_new_up <= sat.highest_seq && curr_new_up > sat.highest_out {
                        ur = Some(curr_new_up);
                    }

                    let lower = match (ll, lr) {
                        (Some(x), Some(y)) => Some(min(x,y)),
                        (Some(x), None) | (None, Some(x)) => Some(x),
                        (_, _) => None
                    };

                    let upper = match (ul, ur) {
                        (Some(x), Some(y)) => Some(max(x,y)),
                        (Some(x), None) | (None, Some(x)) => Some(x),
                        (_, _) => None
                    };

                    match (lower, upper) {
                        (Some(x), Some(y)) => Some((x,y)),
                        (Some(x), None) | (None, Some(x)) => Some((x,x)),
                        (_,_) => None
                    }
                }
                (Some((new_low, new_up)), None) |
                (None, Some((new_low, new_up))) => {
                    let new_low = if new_up < sat.lowest_seq { sat.lowest_seq } else { new_low };
                    if new_low <= sat.highest_seq && new_low < sat.lowest_out {
                        ll = Some(new_low);
                    }

                    let new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    if new_up <= sat.highest_seq && new_up > sat.highest_out {
                        lr = Some(new_up);
                    }

                    match (ll, lr) {
                        (Some(x), Some(y)) => Some((x,y)),
                        (Some(x), None) | (None, Some(x)) => Some((x,x)),
                        (_,_) => None
                    }
                }
                (_, _) => {None}
            }
        }
    } else {
        None
    }
}

fn remove_loop_time(betas: &mut FutureSatsA, pred_index: usize, lowest_out: usize, lowest_seq: usize) -> (Vec<FutureSatA>, usize, usize) {
    if pred_index == 0 {return (vec![], 0, 1)}
    let mut index = pred_index - 1;
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut lowest_seq = lowest_seq;
    loop {
        if let Some(next_pred) = betas.satisfactions.get(index) {
            let overlap = (next_pred.highest_seq >= lowest_seq || next_pred.highest_seq+1 >= lowest_seq)
                && (next_pred.highest_out >= lowest_out || next_pred.highest_out+1 == lowest_out);
            let lower = lowest_out < next_pred.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                if index > 0 { index -= 1 } else { break }
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn perform_time_updates(sats: &mut FutureSatsA, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest  = range.start;
        let new_highest = range.end;
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let lowest_seq = sats.satisfactions.get_mut(adjusted_beta_index).unwrap().clone().lowest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index, new_lowest, lowest_seq);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        // might be out of bounds after modifying the vector add check
        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = sats.satisfactions.get_mut(new_ind).unwrap();

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }

        for next_pred in remove_stack {
            results.push(next_pred.highest_out+1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
            new_beta.lowest_seq = next_pred.lowest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}



fn unpark_sats(sats: &mut FutureSatsA, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<FutureSatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();

    let (lower, upper) = new_interval.flatten();
    for index in lower_ind..upper_ind+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            // connects to tp, or lower
            let connect = sat.current_tp <= upper || sat.current_tp == upper + 1 || upper >= sat.lowest_seq || upper+1 == sat.lowest_seq;
            let relevant = lower < sat.lowest_out || sat.highest_out < upper;
            if relevant && connect {
                sat.lowest_seq = min(sat.lowest_out, lower);
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    // highest_seq is always connected to tp
                    let adj_new_low = if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low };
                    let adj_new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };

                    let to_high = adj_new_low > new_up || adj_new_up > new_up;
                    let to_low = adj_new_low < new_low || adj_new_up < new_low;
                    if to_high || to_low { continue }

                    if adj_new_low == adj_new_up {
                        sat.lowest_out = adj_new_low;
                        sat.highest_out = adj_new_up;
                        sat.init = true;
                    } else {
                        let new_lower= adj_new_low < sat.lowest_out;
                        let new_upper= adj_new_up < sat.highest_out;
                        match (new_lower, new_upper) {
                            (true, true) => {
                                sat.lowest_out = adj_new_low;
                                sat.highest_out = adj_new_up;
                                sat.init = true;
                            }
                            (true, false) => {
                                sat.lowest_out = adj_new_low;
                                sat.highest_out = adj_new_low;
                                sat.init = true;
                            }
                            (false, true) => {
                                sat.lowest_out = adj_new_up;
                                sat.highest_out = adj_new_up;
                                sat.init = true;
                            }
                            (false, false) => {}
                        }
                    }

                    if sat.init { to_remove.push(index); }
                }
            }
        }
    }

    let mut offset = 0;
    for index in to_remove {
        let new_sat = sats.parked.remove(index-offset);
        pending_updates.push(new_sat);
        offset += 1;
    }

    pending_updates
}


pub fn get_beta_information(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation) -> (usize, usize, usize) {
    if let Some(past) = beta_alpha.subscribers.get(&valuation) {
        (past.satisfactions.len(), past.min_tp.unwrap_or(0), past.max_tp.unwrap_or(0))
    } else { (0,0,0) }
}

pub fn get_all_information(beta_alpha: &mut BetaAlphaSequenceA) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
    let mut mins = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut maxs = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut lens = Vec::with_capacity(beta_alpha.subscribers.len());
    for key in beta_alpha.subscribers.keys().sorted() {
        let past = beta_alpha.subscribers.get(key).unwrap();
        lens.push(past.satisfactions.len());
        mins.push(past.min_tp.unwrap_or(0));
        maxs.push(past.max_tp.unwrap_or(0));
    }
    (mins, maxs, lens)
}


pub fn clean_up(beta_alpha: &mut BetaAlphaSequenceA, frontier_tp: usize, stats: &mut RangeStats) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.prev_tp) } else { prev_min }
    }

    beta_alpha.subscribers.retain(|_, subs| {
        subs.timepoints.retain(|tp| *tp > frontier_tp);
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(beta) = subs.satisfactions.get(running_index) {
                if beta.current_tp < frontier_tp { up_opt = Some(running_index); } else { break }
            } else { break }
            if running_index < subs.satisfactions.len() { running_index += 1 } else { break }
        }

        if let Some(up) = up_opt {
            if up+1 == subs.satisfactions.len() { stats.register_remove(); } else {
                let _ = subs.satisfactions.drain(..=up);
                stats.register_modified();
                subs.min_tp = _inner_new_min_tp(subs.satisfactions.first(), subs.min_tp);
                let (n_min, n_max, n_n) = (subs.min_tp.unwrap_or(0), subs.max_tp.unwrap_or(0), subs.satisfactions.len());
                stats.add_range(n_min as f64, n_max as f64, n_n);
            }
        } else { stats.register_nothing(); }
        !subs.satisfactions.is_empty()
    });

    let verdict = if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp } else { Keep };
    if frontier_tp > 0 { beta_alpha.satisfactions.clean_up(frontier_tp - 1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}