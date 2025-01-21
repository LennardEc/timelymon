use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAB, PastSatA, PastSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::shared_functionalities::{find_index_sat_a, find_neighbours_sat_0, find_neighbours_sat_a};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::parser::formula_syntax_tree::Constant::Int;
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
            let sat = PastSatA { prev_tp: tp, current_tp: tp, lowest_out: tp, highest_out: tp, init: false };
            (tuple, insert_into_park(beta, sat))
        } else { (tuple, vec![]) }
    } else {
        let p = PastSatsA {
            timepoints: BTreeSet::from([tp]),
            beta_satisfactions_sat_a: vec![],
            min_tp: Some(tp), max_tp: Some(tp),
            parked: vec![PastSatA { prev_tp: tp, current_tp: tp, lowest_out: tp, highest_out: tp, init: false }],
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![])
    }
}

fn insert_into_park(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() { sats.parked.push(sat); } else {
        sats.parked.insert(find_index_sat_a(&sats.parked, sat.current_tp).unwrap(), sat);
    }
    vec![]
}

fn insert_into_satisfactions(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    //park or insert
    if sats.beta_satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        //println!(" Case 1");
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.push(sat);
        return res
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.beta_satisfactions_sat_a, sat.current_tp);
    let (pred_overlap, succ_overlap) = match (opt_pred, opt_succ) {
        (Some(pred_ind), Some(succ_ind)) => {
            let highest = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;

            let lowest = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (pred_overlap, succ_overlap)
        }
        (None, Some(succ_ind)) => {
            let lowest = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (false, succ_overlap)
        }
        (Some(pred_ind), None) => {
            let highest = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;
            (pred_overlap, false)
        }
        (None, None) => (false, false)
    };

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        //println!(" Case 2\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        //println!(" Case 3\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        //println!(" Case 4\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        //println!(" Case 5\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_pred_succ(sats, sat.highest_out, opt_pred.unwrap(), opt_succ.unwrap())
    };
}

fn insert_handle_pred_succ(betas: &mut PastSatsA, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.beta_satisfactions_sat_a.get(succ_index).unwrap().clone();
    let mut new_elem = betas.beta_satisfactions_sat_a.remove(pred_index);

    let mut res = vec![new_elem.highest_out+1..succ.lowest_out];

    // succ_index is shifted one left !remember
    let (remove_stack, _, _) = remove_loop(betas, pred_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out+1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.current_tp  = next_succ.current_tp;
        //curr_succ.highest_seq = next_succ.highest_seq;
    }

    if curr_succ.highest_out < highest {
        res.push(curr_succ.highest_out+1..highest+1);
        new_elem.highest_out = highest;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
    };

    //new_elem.highest_seq = max(curr_succ.highest_seq, highest);
    new_elem.current_tp  = max(curr_succ.current_tp, new_elem.current_tp);

    if !betas.beta_satisfactions_sat_a.is_empty() {
        if pred_index == betas.beta_satisfactions_sat_a.len() {
            betas.beta_satisfactions_sat_a.push(new_elem);
        } else {
            betas.beta_satisfactions_sat_a.insert(pred_index, new_elem);
        }
    } else {
        betas.beta_satisfactions_sat_a.insert(0, new_elem);
    }

    res
}

fn insert_handle_pred(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let pred = betas.beta_satisfactions_sat_a.get_mut(index).unwrap();
    let mut res = Vec::with_capacity(2);

    if sat.lowest_out < pred.lowest_out {
        res.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
    }

    pred.current_tp = max(pred.current_tp, sat.current_tp);


    if pred.highest_out < sat.highest_out {
        res.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out
    }

    //pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    res
}

fn insert_handle_succ(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        //succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
    }

    for next_succ in remove_loop(betas, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.current_tp  = next_succ.current_tp;
        succ.highest_out = next_succ.highest_out;
        //succ.highest_seq = next_succ.highest_seq;
    }

    if succ.current_tp < sat.current_tp {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.current_tp = sat.current_tp;
        succ.highest_out = sat.highest_out;
        //succ.highest_seq = sat.highest_seq;
    }

    // lower current tp but higher out
    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        //succ.highest_seq = sat.highest_seq;
    }

    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);

    betas.beta_satisfactions_sat_a[index] = succ;
    ranges
}

fn remove_loop(betas: &mut PastSatsA, index: usize, highest_out: usize) -> (Vec<PastSatA>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions_sat_a.get(index) {
            let overlap = highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out;
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }
    (remove_stack, off_set, update_counter)
}





pub fn compute_beta(betas: &mut NegativeBetaAlphaSequenceAB, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            if let Some(intervals) = betas.satisfactions.past_from_to(b.current_tp+1, alpha_frontier) {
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
        for (index, b) in beta.beta_satisfactions_sat_a.iter().enumerate() {
            let lower = if b.current_tp < b.highest_out {b.highest_out} else {b.current_tp};
            if lower < alpha_frontier {
                if let Some(intervals) = betas.satisfactions.past_from_to(lower+1, alpha_frontier) {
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
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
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


fn time_update(sat: PastSatA, extension: AntiIntervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<(usize, usize)> {
    let lower = compute_sats(obs_seq, interval, sat.prev_tp, extension.clone());
    let higher = compute_sats(obs_seq, interval, sat.current_tp, extension);

    match (lower, higher) {
        (Some((ll,_)), Some((_,rr))) => {Some((ll,rr))}
        (None, Some((l,r))) | (Some((l,r)), None) => {Some((l,r))}
        (None, None) => { None }
    }
}

fn update_loop(sats: &mut PastSatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index + 1, new_highest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let new_beta = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if remove_stack.is_empty() { update_counter += 1; }

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}


pub fn clean_up_a_b(alphas: &mut NegativeBetaAlphaSequenceAB, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    alphas.subscribers.retain(|_, betas| {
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

    !(alphas.subscribers.is_empty() && alphas.satisfactions.satisfactions.is_empty())
}