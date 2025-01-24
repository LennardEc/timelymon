use std::cmp::min;
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0, FutureSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::types::Intervals::{Interval, Literal};
use crate::types::{Intervals, Valuation};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) { return (valuation, vec![]) }
    }

    // find relevant partial sequence and compute satisfactions
    let sat = match insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp) {
        Interval(seq_low, seq_up) => {
            init_sat_0(tp, seq_low as usize, seq_low as usize, seq_up as usize, tp)
        }
        Literal(a) => {
            init_sat_0(tp, a as usize, a as usize, tp, tp)
        }
    };

    // insert into sats
    insert_into_sats(beta_alpha, valuation, sat)
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, sat: FutureSat0) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        sats.timepoints.insert(sat.tp);
        sats.min_tp = min_tp(sats.min_tp, sat.tp);
        sats.max_tp = max_tp(sats.max_tp, sat.tp);
        (valuation, insert_into_satisfactions(sats, sat))
    } else {
        let res = sat.lowest_out..sat.highest_out+1;
        let tps = BTreeSet::from([sat.tp]);
        let new_sats = FutureSats0 {
            timepoints: tps,
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions_sat_0: vec![sat]
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut FutureSats0, sat: FutureSat0) -> Vec<Range<usize>> {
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
    if pred_index == 0 {return (vec![], 0, 1)}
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
        pred.lowest_seq = prev_next.lowest_seq;
        pred.tp = prev_next.tp;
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

    pred.tp = min(pred.tp, sat.tp);
    range
}

fn insert_handle_succ(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = betas.satisfactions_sat_0.get_mut(index).unwrap();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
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
        new_elem.lowest_seq = prev_next.lowest_seq;
        new_elem.tp = prev_next.tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
        new_elem.lowest_seq = sat.lowest_seq;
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



pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if let Some(new_interval) = beta_alpha.satisfactions.insert(tp) {
        let mut result = Vec::with_capacity(4);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.satisfactions_sat_0.len() > 0 {
                if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                    let res = insert_alpha_sats_update(sats, lower, upper, new_interval);
                    if !res.is_empty() { result.push((valuation.clone(), res)); }
                }
            }
        }
        result
    } else { vec![] }
}

fn insert_alpha_sats_update(sats: &mut FutureSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_lower) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending_updates.push((index, new_lower));
        }
    }

    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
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
            new_beta.lowest_seq = next_pred.lowest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }

    results
}

fn insert_alpha_sats_update_multiple(sats: &mut FutureSats0, new_interval: Intervals, index: usize) -> Option<usize> {
    if let Some(sat) = sats.satisfactions_sat_0.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => { (a as usize, a as usize) }
            Interval(a, b) => { (a as usize, b as usize) }
        };

        if (lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1) {
            sat.lowest_seq = lower;
            return Some(lower);
        }
    }
    None
}





pub fn update_time_variant(_beta_alpha: &mut BetaAlphaSequence0, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }


pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, _obs_seq: &mut ObservationSequence, minimal_gap: Option<&usize>) -> bool {
    beta_alpha.subscribers.retain(|_, betas| {
        betas.timepoints.remove(&frontier_tp);
        let mut remove = false;
        if let Some(beta) = betas.satisfactions_sat_0.get(0) {
            if beta.tp <= frontier_tp && beta.highest_seq < frontier_tp {
                remove = true;
            } else { if beta.highest_out <= frontier_tp { remove = true; } }
        }

        if remove { let _ = betas.satisfactions_sat_0.remove(0); }

        !betas.satisfactions_sat_0.is_empty()
    });

    if let Some(min) = minimal_gap {
        println!("removed");
        beta_alpha.satisfactions.clean_up(*min);
    }

    !(beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty())
}