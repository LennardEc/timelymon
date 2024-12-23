use std::cmp::{max, min};
use std::collections::{BTreeSet};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future::overlap_free_partial_sequence::{BetaAlphaSequenceA, FutureSatsA, SearchableSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::future::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{compressed_updates_future_ab};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};



pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    if tp == 0 { return (valuation, vec![]) };
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) { if sats.timepoints.contains(&tp) { return (valuation, vec![]) } }
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    /*if valuation == vec![Int(787500436), Int(12)] {
        println!("\n@{tp} Beta {:?}\nObs {:?}", valuation, obs_seq.observations);
        println!("Seq {:?}", beta_alpha.satisfactions.satisfactions);
        println!("New Seq {:?}", relevant_seq);
    }*/
    // compute satisfactions
    if let Some(sat) = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp) {
        /*if valuation == vec![Int(787500436), Int(12)] {
            println!("Sat {:?}\n", sat);
        }*/
        insert_into_sats(beta_alpha, valuation.clone(), sat)
    } else {
        //println!("Triggered\n");
        (valuation, vec![])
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
                        match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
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
                            match obs_seq.associated_interval_ts_exact(lowest, highest) {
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
                max_tp: Some(sat.current_tp), satisfactions_sat_a: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![res])
        } else {
            let new_sats = FutureSatsA {
                timepoints: tps, satisfactions_sat_a: vec![],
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
    if sats.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        //println!(" Case 1");
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.satisfactions_sat_a.push(sat);
        return res
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.satisfactions_sat_a, sat.current_tp);
    let (pred_overlap, succ_overlap) = match (opt_pred, opt_succ) {
        (Some(pred_ind), Some(succ_ind)) => {
            let highest = sats.satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;

            let lowest = sats.satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (pred_overlap, succ_overlap)
        }
        (None, Some(succ_ind)) => {
            let lowest = sats.satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (false, succ_overlap)
        }
        (Some(pred_ind), None) => {
            let highest = sats.satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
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
        sats.satisfactions_sat_a.insert(index, sat);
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
        if let Some(pred_next) = betas.satisfactions_sat_a.get(index) {
            let overlap = lowest <= pred_next.highest_out || pred_next.highest_out + 1 == lowest;
            let lower = lowest < pred_next.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
                update_counter += 1;
                offset += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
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

    let pred = betas.satisfactions_sat_a.get_mut(index-offset).unwrap();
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
    let succ = betas.satisfactions_sat_a.get_mut(index).unwrap();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }
    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
    ranges
}

fn insert_handle_pred_succ(betas: &mut FutureSatsA, sat: FutureSatA, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions_sat_a.remove(succ_index);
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
        if new_ind >= betas.satisfactions_sat_a.len() {
            betas.satisfactions_sat_a.push(new_elem);
        } else {
            betas.satisfactions_sat_a.insert(new_ind, new_elem);
        }
    } else {
        betas.satisfactions_sat_a.insert(0, new_elem);
    }
    res
}





pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequenceA, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if let Some(new_interval) = beta_alpha.satisfactions.insert(tp) {
        let mut result = Vec::with_capacity(4);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            // find relevant entries
            if !sats.satisfactions_sat_a.is_empty() || !sats.parked.is_empty() {
                // perform the update
                /*if valuation.clone() == vec![Int(787500436), Int(12)] {
                    println!("\n@{tp} Alpha {:?}\nObs {:?}", valuation, obs_seq.observations);
                    println!("Seq {:?}", beta_alpha.satisfactions.satisfactions);
                    println!("   New interval {:?}", new_interval);
                    println!("   Sats {:?}\n    Parked {:?}", sats.satisfactions_sat_a, sats.parked);
                }*/
                let res = insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq);
                /*if valuation.clone() == vec![Int(787500436), Int(12)] {
                    println!("   Sats {:?}\n    Parked {:?}", sats.satisfactions_sat_a, sats.parked);
                    println!("Alpha {:?}: {:?}", valuation, res);
                }*/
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

    //println!("  Before {:?}", new_interval_ind);
    let ind_a_op  = sats.relevant_sats_a_b(new_interval_ind);
    let park_a_op = sats.relevant_sats_parked_a_b(new_interval_ind);
    if ind_a_op.is_none() && park_a_op.is_none() { return vec![]; }

    //println!("{:?}\n {:?}  {:?}", new_interval, park_a_op, ind_a_op);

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
        if let Some(sat) = sats.satisfactions_sat_a.get(index) {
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
        let new_beta = sats.satisfactions_sat_a.get_mut(new_ind).unwrap();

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
    if let Some(sat) = sats.satisfactions_sat_a.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        let connects_to_tp = upper+1 == sat.lowest_seq || upper >= sat.lowest_seq || upper+1 == sat.prev_tp || upper+1 == sat.current_tp;
        let relevant = (lower < sat.lowest_seq || sat.highest_seq < upper);
        if connects_to_tp && relevant {
            //println!("Inside {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.lowest_seq = lower;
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
    if let Some(sat) = sats.satisfactions_sat_a.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        let connects_to_tp = upper+1 == sat.lowest_seq || upper >= sat.lowest_seq;
        let relevant = (lower < sat.lowest_seq || sat.highest_seq < upper);
        if connects_to_tp && relevant {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.lowest_seq = lower;

                if new_up > sat.highest_out {
                    upper_op = Some(new_up);
                }

                if new_low < sat.lowest_out {
                    lower_op = Some(new_low);
                }
            }

            if let Some((new_low, _new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
                if new_low < sat.lowest_out {
                    lower_op = Some(new_low);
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
    let x = match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            //println!(" Literal {:?}", beta_ts);
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let up_ts =  if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
            //println!("    {:?}", (low_ts, up_ts));
            if beta_ts >= interval.get_raw_start() {
                match obs_seq.associated_interval_ts_exact(low_ts, up_ts) {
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
            if lower < upper {
                match obs_seq.associated_interval_ts_exact(lower, upper) {
                    InfinityIntervalsReturn::Literal(b) => { Some((b, b)) }
                    InfinityIntervalsReturn::Interval(a, b) => { Some((a, b)) }
                    _ => { None }
                }
            } else { None }
        }
        _ => { None }
    };

    //println!("Res {:?}", x);
    x
}






pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequenceA, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if !sats.satisfactions_sat_a.is_empty() || !sats.parked.is_empty() {
                /*if valuation.clone() == vec![Int(787500436), Int(12)] {
                    println!("\n@{tp} Time {:?}\n  {:?}\n  Seq {:?}", valuation, obs_seq.observations, beta_alpha.satisfactions.satisfactions);
                    println!("  New {:?}", new_interval_op);
                    println!("   Before Sats {:?}\n    Parked {:?}", sats.satisfactions_sat_a, sats.parked);
                }*/
                let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
                /*if valuation.clone() == vec![Int(787500436), Int(12)] {
                    println!("   After Sats {:?}\n    Parked {:?}", sats.satisfactions_sat_a, sats.parked);
                    println!("Time {:?}: {:?}", valuation, res);
                }*/
                if !res.is_empty() { result.push((valuation.clone(), res)); }
            }
        }
        //println!("");
    }
    result
}

fn update_time_sats(sats: &mut FutureSatsA, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    if let Some(new_interval) = new_interval_op {
        let relevant_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
        let range_opt = sats.relevant_sats_a_b(relevant_interval);
        let parked_opt = sats.relevant_sats_parked_a_b(relevant_interval);

        //println!("parked {:?}   ind {:?}", parked_opt, range_opt);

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
        for update in delayed_updates {
            results.append(&mut insert_into_satisfactions(sats, update));
        }

        results.append(&mut decompression_results);
        results
    } else { vec![] }
}

fn time_update_sats(sats: &mut FutureSatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    if let Some(sat) = sats.satisfactions_sat_a.get_mut(index) {
        //println!("Time update Sat {:?}", sat);
        if sat.prev_tp == sat.current_tp {
            //println!("  equal");
            let mut l = None;
            let mut r = None;
            //println!("  {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                let adj_low = if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low };
                let adj_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                //println!("adj_low {:?}\nadj_up {:?}", adj_low, adj_up);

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
            //println!("  Diff");
            // handle prev tp and current tp
            let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
            let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

            let mut ll = None;
            let mut lr = None;
            let mut ul = None;
            let mut ur = None;

            return match (prev_opt, curr_opt) {
                (Some((prev_new_low, prev_new_up)), Some((curr_new_low, curr_new_up))) => {
                    if prev_new_low <= sat.highest_seq && prev_new_low < sat.lowest_out {
                        ll = Some(prev_new_low);
                    }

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
        if let Some(next_pred) = betas.satisfactions_sat_a.get(index) {
            let overlap = (next_pred.highest_seq >= lowest_seq || next_pred.highest_seq+1 >= lowest_seq)
                && (next_pred.highest_out >= lowest_out || next_pred.highest_out+1 == lowest_out);
            let lower = lowest_out < next_pred.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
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

        let lowest_seq = sats.satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap().clone().lowest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index, new_lowest, lowest_seq);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        // might be out of bounds after modifying the vector add check
        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = sats.satisfactions_sat_a.get_mut(new_ind).unwrap();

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

    let (lower, upper) = match new_interval {
        Literal(a) => { (a as usize, a as usize) }
        Interval(a, b) => { (a as usize, b as usize) }
    };

    //println!("");
    //println!("  SEQ     {:?}", (lower, upper));

    //println!("  OBS     {:?}", obs_seq.observations);
    /*println!("  SEQ     {:?}", (lower, upper));
    println!("  Parked  {:?}", sats.parked);
    println!("  Indices {:?}", (lower_ind, upper_ind+1));*/

    for index in lower_ind..upper_ind+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            //println!("    Attempt Sat {:?}", sat);
            /*println!("    Upd {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
            println!("    Relevant lower {} < sat.low_out {} || high_out {} < upper {}\n    {}", lower, sat.lowest_out, sat.highest_out, upper, lower < sat.lowest_out || sat.highest_out < upper);
            println!("    Connects sat.current_tp {} <= upper {} || sat.current_tp {} == upper + 1 {} || upper {} >= sat.lowest_seq {} || upper+1 {} == sat.lowest_seq {}\n    {:?}",
                     sat.current_tp, upper, sat.current_tp, upper + 1, upper, sat.lowest_seq, upper+1,
                     sat.lowest_seq, sat.current_tp <= upper || sat.current_tp == upper + 1 ||
                         upper >= sat.lowest_seq || upper+1 == sat.lowest_seq);*/
            /*let upper = if let UpdateType::Alpha = mode {
                  if upper+1 == sat.current_tp { sat.current_tp } else { upper }
            } else { upper };*/

            //println!("  SEQ     {:?}", (lower, upper));


            // connects to tp, or lower
            let connect = sat.current_tp <= upper || sat.current_tp == upper + 1 || upper >= sat.lowest_seq || upper+1 == sat.lowest_seq;
            let relevant = lower < sat.lowest_out || sat.highest_out < upper;
            if relevant && connect {
                //println!("   Inside {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
                sat.lowest_seq = min(sat.lowest_out, lower);
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    // highest_seq is always connected to tp
                    let adj_new_low = if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low };
                    let adj_new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    //println!(" adj low {:?}\n adj up  {:?}", adj_new_low, adj_new_up);

                    let to_high = adj_new_low > new_up || adj_new_up > new_up;
                    let to_low = adj_new_low < new_low || adj_new_up < new_low;
                    if to_high || to_low {
                        //println!("\nseqs {:?}\nNews {:?}\nadj {:?}\n", (sat.lowest_seq, sat.highest_seq), (new_low, new_up), (adj_new_low, adj_new_up));
                        break
                    }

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

                    if sat.init {
                        to_remove.push(index);
                    }

                    //println!("   after sat {:?}", sat);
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





pub fn clean_up(beta_alpha: &mut BetaAlphaSequenceA, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    /*beta_alpha.subscribers.retain(|val, betas| {
        let mut remove = false;
        betas.timepoints.remove(&frontier_tp);
        if let Some(beta) = betas.beta_satisfactions_sat_a.get(0) {
            if beta.current_tp <= frontier_tp && beta.highest_seq < frontier_tp {
                remove = true;
            } else {
                if beta.current_tp <= frontier_tp && beta.highest_out <= frontier_tp {
                    if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.current_tp) {
                        let max_relevant_ts = beta_ts + beta_alpha.interval.get_raw_end();
                        let relevant_tp = beta.highest_out+1;
                        if let InfinityIntervalsReturn::Literal(upper_ts) = obs_seq.associated_interval_tp(relevant_tp) {
                            if max_relevant_ts < upper_ts {
                                remove = true;
                            }
                        }
                    }
                }
            }
        }

        if remove {
            let _ = betas.beta_satisfactions_sat_a.remove(0);
        }


        !(betas.beta_satisfactions_sat_a.is_empty() && betas.parked.is_empty())
    });

    let mut flag = false;
    let mut min_tp = 0usize;
    for (_, beta) in beta_alpha.subscribers.iter() {
        let beta_active = if let Some(beta) = beta.beta_satisfactions_sat_a.get(0) { Some(beta.prev_tp) } else { None };
        let beta_parked = if let Some(beta) = beta.parked.get(0) { Some(beta.prev_tp) } else { None };

        if !flag {
            match (beta_active, beta_parked) {
                (Some(tp0), Some(tp1)) => min_tp = min(tp0, tp1),
                (Some(tp0), None) => min_tp = tp0,
                (None, Some(tp1)) => min_tp = tp1,
                _ => {}
            };
            flag = true;
        } else {
            match (beta_active, beta_parked) {
                (Some(tp0), Some(tp1)) => min_tp = min(min_tp, min(tp0, tp1)),
                (Some(tp0), None) => min_tp = min(min_tp,tp0),
                (None, Some(tp1)) => min_tp = min(min_tp,tp1),
                _ => {}
            };
        }
    }

    if flag && min_tp > 0 && min_tp >= frontier_tp {
        beta_alpha.satisfactions.clean_up(min_tp-1);
        obs_seq.clean_up(min_tp-1);
    }

    !(beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty())*/
    false
}