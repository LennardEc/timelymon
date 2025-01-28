use std::cmp::{min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{FutureSat0, FutureSats0, NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::shared_functionalities::find_neighbours_sat_0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_0_b(betas: &mut NegativeBetaAlphaSequence0A, alpha_tp: usize) { betas.satisfactions.insert(alpha_tp); }





pub fn insert_beta_variant_0_b(betas: &mut NegativeBetaAlphaSequence0A, tuple: Valuation, tp: usize) -> (Valuation, Vec<Range<usize>>) {
    if let Some(beta) = betas.subscribers.get_mut(&tuple) {
        if !beta.timepoints.contains(&tp) {
            beta.timepoints.insert(tp);
            beta.min_tp = min_tp(beta.min_tp, tp);
            beta.max_tp = max_tp(beta.max_tp, tp);
            // find other betas and see if merge else insert and output tp..tp+1
            (tuple, insert_into_sats(beta, FutureSat0 { tp, lowest_out: tp, highest_out: tp}))
        } else { (tuple, vec![]) }
    } else {
        let p = FutureSats0 {
            timepoints: BTreeSet::from([tp]),
            satisfactions_sat_0: vec![FutureSat0 { tp, lowest_out: tp, highest_out: tp }],
            min_tp: Some(tp), max_tp: Some(tp),
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![tp..tp+1])
    }
}

fn insert_into_sats(sats: &mut FutureSats0, sat: FutureSat0) -> Vec<Range<usize>> {
    if sats.satisfactions_sat_0.is_empty() {
        let res = sat.lowest_out..sat.highest_out+1;
        sats.satisfactions_sat_0.push(sat);
        return vec![res]
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.satisfactions_sat_0, sat.tp);

    let pred_overlap = if opt_pred.is_some() {
        let highest = sats.satisfactions_sat_0.get(opt_pred.unwrap()).unwrap().highest_out;
        highest >= sat.lowest_out || highest+1 == sat.lowest_out
    } else { false };

    let succ_overlap = if opt_succ.is_some() {
        let lowest = sats.satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest_out;
        sat.highest_out >= lowest || sat.highest_out+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        let res = sat.lowest_out..sat.highest_out+1;
        sats.satisfactions_sat_0.insert(index, sat);
        vec![res]
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(sats, sat, opt_succ.unwrap())
    } else {
        handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn remove_loop(betas: &mut FutureSats0, pred_index: usize, lowest: usize) -> (Vec<FutureSat0>, usize, usize) {
    let mut update_counter = 0usize;
    let mut offset = 0usize;
    let mut remove_stack = Vec::new();
    if pred_index == 0 {return (vec![], 0, 0)}
    let mut index = pred_index - 1;
    loop {
        if let Some(pred_next) = betas.satisfactions_sat_0.get(index) {
            let overlap = lowest <= pred_next.highest_out || pred_next.highest_out + 1 == lowest;
            let lower = lowest < pred_next.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions_sat_0.remove(index));
                update_counter += 1;
                offset += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions_sat_0.remove(index));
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

fn insert_handle_pred(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) = remove_loop(betas, index, sat.lowest_out);
    offset += tmp_offset;

    let pred = betas.satisfactions_sat_0.get_mut(index-offset).unwrap();
    for prev_next in remove_stack.iter() {
        range.push(prev_next.highest_out+1..pred.lowest_out);
        pred.lowest_out = prev_next.lowest_out;
        pred.tp = prev_next.tp;
    }

    if pred.highest_out < sat.highest_out {
        range.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out;
    }

    if sat.lowest_out < pred.lowest_out {
        range.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
    }

    pred.tp = min(pred.tp, sat.tp);
    range
}

fn insert_handle_succ(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = betas.satisfactions_sat_0.get_mut(index).unwrap();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
    }
    succ.tp = min(succ.tp, sat.tp);
    ranges
}

fn handle_pred_succ(betas: &mut FutureSats0, sat: FutureSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions_sat_0.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) = remove_loop(betas, pred_index+1, sat.lowest_out);
    for prev_next in remove_stack.iter() {
        res.push(prev_next.highest_out+1..new_elem.lowest_out);
        new_elem.lowest_out = prev_next.lowest_out;
        new_elem.tp = prev_next.tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
    }

    let off_set = if offset > 0 { offset-1 } else { offset };
    if pred_index >= off_set {
        let new_ind = pred_index-off_set;
        if new_ind >= betas.satisfactions_sat_0.len() {
            betas.satisfactions_sat_0.push(new_elem);
        } else {
            betas.satisfactions_sat_0.insert(new_ind, new_elem);
        }
    } else {
        betas.satisfactions_sat_0.insert(0, new_elem);
    }
    res
}





pub fn compute_beta(betas: &mut NegativeBetaAlphaSequence0A, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions_sat_0.iter().enumerate() {
            if b.tp < alpha_frontier {
                //println!("\n\n Anti sats {:?}", betas.satisfactions.satisfactions);
                //println!("Before {:?}\n  {:?}", b, betas.satisfactions.future_from_to(b.tp));
                if let Some(intervals) = betas.satisfactions.future_from_to(b.tp) {
                    //println!("  Update {:?}", time_updates(b.tp, intervals.clone(), betas.interval, obs_seq));
                    if let Some(new_high) = time_updates(b.tp, intervals, betas.interval, obs_seq) {
                        updates.push((index, new_high));
                    }
                }
            } else { break }
        }
        // process updates
        result.push((tuple.clone(), update_loop(beta, updates)));
    }
    result
}





fn time_updates(beta_tp: usize, extension: AntiIntervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<usize> {
    let low = match extension {
        AntiIntervals::Literal(b) | AntiIntervals::Interval(b, _) => {b}
        _ => {unreachable!()}
    };

    match obs_seq.associated_interval_tp(beta_tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts) {
                InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                    Some(if a < low { low } else { a })
                }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts) {
                    InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                        Some(if a < low { low } else { a })
                    }
                    _ => { None }
                }
            } else { None }
        } _ => { None }
    }
}

fn update_loop(sats: &mut FutureSats0, updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
    if updates.is_empty() { return vec![] }

    let number_of_updates = updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = updates[update_counter].clone();
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = sats.satisfactions_sat_0.get_mut(new_ind).unwrap();

        for next_pred in remove_stack {
            results.push(next_pred.highest_out+1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.tp = min(next_pred.tp, new_beta.tp);
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }

    results
}

pub fn clean_up_0_b(alphas: &mut NegativeBetaAlphaSequence0A, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    /*alphas.subscribers.retain(|_, betas| {
        betas.timepoints.remove(&frontier_tp);
        let mut remove = false;
        if let Some(beta) = betas.beta_satisfactions_sat_0.get(0) {
            if beta.tp <= frontier_tp && beta.highest_out < frontier_tp {
                remove = true;
            } else {
                if beta.tp <= frontier_tp && beta.highest_out <= frontier_tp {
                    if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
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
            let _ = betas.beta_satisfactions_sat_0.remove(0);
        }

        !betas.beta_satisfactions_sat_0.is_empty()
    });

    let mut flag = false;
    let mut min_tp = 0usize;
    for (_, beta) in alphas.subscribers.iter() {
        if let Some(beta) = beta.beta_satisfactions_sat_0.get(0) {
            if !flag {
                min_tp = beta.tp;
                flag = true;
            } else {
                min_tp = min(min_tp, beta.tp);
            }
        }
    }

    if flag && min_tp > 0 && min_tp <= frontier_tp {
        alphas.satisfactions.clean_up(min_tp-1);
    }

    !(alphas.subscribers.is_empty())*/
    todo!()
}