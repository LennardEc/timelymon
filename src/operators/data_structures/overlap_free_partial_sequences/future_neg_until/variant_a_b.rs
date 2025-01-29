use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{FutureSatA, FutureSatsA, NegativeBetaAlphaSequenceAB};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_b(betas: &mut NegativeBetaAlphaSequenceAB, alpha_tp: usize) { betas.satisfactions.insert(alpha_tp); }





pub fn insert_beta_variant_a_b(betas: &mut NegativeBetaAlphaSequenceAB, tuple: Valuation, tp: usize) -> (Valuation, Vec<Range<usize>>) {
    if let Some(beta) = betas.subscribers.get_mut(&tuple) {
        if !beta.timepoints.contains(&tp) {
            beta.timepoints.insert(tp);
            beta.min_tp = min_tp(beta.min_tp, tp);
            beta.max_tp = max_tp(beta.max_tp, tp);
            // find other betas and see if merge else insert and output tp..tp+1
            let sat = FutureSatA { prev_tp: tp, current_tp: tp, lowest_out: tp, highest_out: tp };
            (tuple, insert_into_park(beta, sat))
        } else { (tuple, vec![]) }
    } else {
        let p = FutureSatsA {
            timepoints: BTreeSet::from([tp]),
            satisfactions_sat_a: vec![],
            min_tp: Some(tp), max_tp: Some(tp),
            parked: vec![FutureSatA { prev_tp: tp, current_tp: tp, lowest_out: tp, highest_out: tp }],
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![])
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
        pred.prev_tp = prev_next.prev_tp;
    }

    if pred.highest_out < sat.highest_out {
        range.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out;
    }

    if sat.lowest_out < pred.lowest_out {
        range.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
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
        new_elem.prev_tp = prev_next.prev_tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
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







pub fn compute_beta(betas: &mut NegativeBetaAlphaSequenceAB, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            if let Some(intervals) = betas.satisfactions.future_from_to(b.current_tp) {
                if b.current_tp < alpha_frontier {
                    if let Some((new_low, new_up)) = compute_sats(obs_seq, betas.interval, b.current_tp, intervals) {
                        remove.push((index, new_low, new_up))
                    }
                }
            }
        }

        let mut offset = 0;
        for (index, new_low, new_high) in remove {
            let mut sat = beta.parked.remove(index-offset);
            sat.lowest_out = new_low;
            sat.highest_out = new_high;

            result.push((tuple.clone(), insert_into_satisfactions(beta, sat)));
            offset += 1;
        }

        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions_sat_a.iter().enumerate() {
            let lower = if b.prev_tp < b.lowest_out {b.prev_tp} else {b.lowest_out};
            if lower < alpha_frontier {
                if let Some(intervals) = betas.satisfactions.future_from_to(lower) {
                    if let Some((new_low, new_high)) = time_update(b.clone(), intervals, betas.interval, obs_seq) {
                        updates.push((index, new_low, new_high));
                    }
                }
            } else { break }
        }

        // process updates
        result.push((tuple.clone(), update_loop(beta, updates)));
    }
    result
}

fn compute_sats(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize, intervals: AntiIntervals) -> Option<(usize, usize)> {
    let tmp_res = match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else { 0 };
            let up_ts =  if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
            if beta_ts >= interval.get_raw_start() {
                match obs_seq.associated_interval_ts_exact(low_ts, up_ts) {
                    InfinityIntervalsReturn::Literal(b) => { Some((b, b)) }
                    InfinityIntervalsReturn::Interval(a, b) => { Some((a, b)) }
                    _ => { None }
                }
            } else { None }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let lower = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            let upper = if low_ts >= interval.get_raw_start() { low_ts - interval.get_raw_start() } else { 0 };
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

    if let Some((new_low, new_high)) = tmp_res {
        match intervals {
            AntiIntervals::Literal(low) => {
                //println!("      1");
                if new_low == low || low == new_high || (low >= new_low && low <= new_high) { Some((low, low)) } else { None }
            }
            AntiIntervals::Interval(low, up) => {
                //println!("      2");
                if new_low > up { None } else {
                    let lower = if new_low >= low { new_low } else { low };
                    let upper = if new_high > up { up } else { new_high };
                    Some((lower, upper))
                }
            }
            _ => { None }
        }
    } else { None }
}


fn time_update(sat: FutureSatA, extension: AntiIntervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<(usize, usize)> {
    let lower = compute_sats(obs_seq, interval, sat.prev_tp, extension.clone());
    let higher = compute_sats(obs_seq, interval, sat.current_tp, extension);

    match (lower, higher) {
        (Some((ll,_)), Some((_,rr))) => {Some((ll,rr))}
        (None, Some((l,r))) | (Some((l,r)), None) => {Some((l,r))}
        (None, None) => { None }
    }
}

fn update_loop(sats: &mut FutureSatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter].clone();
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index, new_lowest);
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
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}


pub fn clean_up_a_b(alphas: &mut NegativeBetaAlphaSequenceAB, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    /*alphas.subscribers.retain(|_, betas| {
        let mut remove = false;
        betas.timepoints.remove(&frontier_tp);
        if let Some(beta) = betas.beta_satisfactions_sat_a.get(0) {
            if beta.current_tp <= frontier_tp && beta.highest_out < frontier_tp {
                remove = true;
            } else {
                if beta.current_tp <= frontier_tp && beta.highest_out <= frontier_tp {
                    if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.current_tp) {
                        let max_relevant_ts = beta_ts + alphas.interval.get_raw_end();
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
    for (_, beta) in alphas.subscribers.iter() {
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

    if flag && min_tp > 0 && min_tp <= frontier_tp {
        alphas.satisfactions.clean_up(min_tp-1);
    }

    !(alphas.subscribers.is_empty() && alphas.satisfactions.satisfactions.is_empty())*/
    todo!()
}