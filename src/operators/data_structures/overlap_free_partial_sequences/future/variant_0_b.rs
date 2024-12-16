use std::cmp::{min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future::overlap_free_partial_sequence::{BetaAlphaSequence0, FutureSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

// alpha and betas, highest_out is <= highest_seq
// time can have highest_out > highest_seq

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) { return (valuation, vec![]) }
    }
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation.clone(), sat)
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> FutureSat0 {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
                    match obs_seq.associated_interval_ts_exact(low_ts, beta_ts) {
                        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                            init_sat_0(tp, seq_low as usize, a, seq_up as usize, tp) }
                        _ => { init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp) }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
                    if up_low < low_ts {
                        match obs_seq.associated_interval_ts_exact(up_low, up_ts) {
                            InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                init_sat_0(tp, seq_low as usize, a, seq_up as usize, tp)
                            } _ => { init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp) }
                        }
                    } else { init_sat_0(tp, seq_low as usize, tp, tp, tp) }
                } _ => { init_sat_0(tp, seq_low as usize, tp, tp, tp) }
            }
        }
        Literal(_) => { init_sat_0(tp, tp, tp, tp, tp) }
    }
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

    let (remove_stack, tmp_offset, _) = remove_loop(betas, index, sat.lowest);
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





pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if let Some(new_interval) = beta_alpha.satisfactions.insert(tp) {
        let mut result = Vec::with_capacity(4);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.satisfactions_sat_0.len() > 0 {
                if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                    let res = insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq);
                    if !res.is_empty() { result.push((valuation.clone(), res)); }
                }
            }
        }
        result
    } else { vec![] }
}

fn insert_alpha_sats_update(sats: &mut FutureSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if sats.beta_satisfactions_sat_0.len() == 1 {
        return insert_alpha_sats_update_simple(sats, new_interval, interval, obs_seq)
    }

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index, new_lowest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = if beta_index < off_set as usize { 0usize } else { beta_index-off_set };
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

fn insert_alpha_sats_update_simple(sats: &mut FutureSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    let sat = sats.satisfactions_sat_0.get_mut(0).unwrap();

    let (lower, upper) = match new_interval {
        Literal(a) => {(a as usize, a as usize)}
        Interval(a, b) => {(a as usize, b as usize)}
    };

    if (lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1) {
        sat.lowest_seq = lower;
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            if new_low < sat.lowest_out  {
                if new_low < sat.lowest_seq {
                    res.push(sat.lowest_seq + 1..sat.lowest_out);
                    sat.lowest_seq = sat.lowest_seq;
                } else {
                    res.push(new_low..sat.lowest_out);
                    sat.lowest_out = new_low;
                }
            }
        }
    }
    res
}

fn insert_alpha_sats_update_multiple(sats: &mut FutureSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    if let Some(sat) = sats.satisfactions_sat_0.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => { (a as usize, a as usize) }
            Interval(a, b) => { (a as usize, b as usize) }
        };

        if (lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1) {
            sat.lowest_seq = lower;
            if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_low < sat.lowest_out {
                    return Some(if new_low < sat.lowest_seq { sat.lowest_seq } else { new_low });
                }
            }
        }
    }
    None
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts) {
                InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => { Some(a) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts) {
                    InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => { Some(a) }
                    _ => { None }
                }
            } else { None }
        } _ => { None }
    }
}





pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequence0, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.satisfactions_sat_0.len() > 0 {
                let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
                if !res.is_empty() { result.push((valuation.clone(), res)); }
            }
        }
    }
    result
}

fn remove_loop_time(betas: &mut FutureSats0, index: usize, lowest_out: usize, lowest_seq: usize) -> (Vec<FutureSat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut lowest_seq = lowest_seq;
    loop {
        if let Some(next_pred) = betas.satisfactions_sat_0.get(index) {
            let overlap = (next_pred.highest_seq >= lowest_seq || next_pred.highest_seq+1 >= lowest_seq)
                && (next_pred.highest_out >= lowest_out || next_pred.highest_out+1 == lowest_out);
            let lower = lowest_out < next_pred.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn update_time_sats(sats: &mut FutureSats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return vec![] }

    if sats.beta_satisfactions_sat_0.len() == 1 {
        let sat = sats.satisfactions_sat_0.get_mut(0).unwrap();
        return time_update_single(sat, interval, obs_seq)
    }

    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_lower) = time_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_lower));
        }
    }

    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let lowest_seq = sats.satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap().clone().lowest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index, new_lowest, lowest_seq);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = if beta_index < off_set as usize { 0usize } else { beta_index-off_set };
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

fn time_update_single(sat: &mut FutureSat0, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    if sat.lowest_seq < sat.lowest_out {
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            if new_low < sat.lowest_out {
                if new_low < sat.lowest_seq {
                    result.push(sat.lowest_seq..sat.lowest_out);
                    sat.lowest_out = sat.lowest_seq;
                } else {
                    result.push(new_low..sat.lowest_out);
                    sat.lowest_out = new_low;
                }
            }
        }
    }
    result
}

fn time_update_multiple(sats: &mut FutureSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    if let Some(sat) = sats.satisfactions_sat_0.get_mut(index) {
        let lower = match new_interval { Literal(a) | Interval(a, _) => { a as usize } };
        if lower <= sat.tp {
            if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_low < sat.lowest_out {
                   return Some(new_low);
                }
            }
        }
    }
    None
}



pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    /*beta_alpha.subscribers.retain(|_, betas| {
        betas.timepoints.remove(&frontier_tp);
        let mut remove = false;
        if let Some(beta) = betas.beta_satisfactions_sat_0.get(0) {
            if beta.tp <= frontier_tp && beta.highest_seq < frontier_tp {
                remove = true;
            } else {
                if beta.tp <= frontier_tp && beta.highest_out <= frontier_tp {
                    if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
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
            let _ = betas.beta_satisfactions_sat_0.remove(0);
        }

        !betas.beta_satisfactions_sat_0.is_empty()
    });

    let mut flag = false;
    let mut min_tp = 0usize;
    for (_, beta) in beta_alpha.subscribers.iter() {
        if let Some(beta) = beta.beta_satisfactions_sat_0.get(0) {
            if !flag {
                min_tp = beta.tp;
                flag = true;
            } else {
                min_tp = min(min_tp, beta.tp);
            }
        }
    }

    if flag && min_tp > 0 && min_tp >= frontier_tp {
        beta_alpha.satisfactions.clean_up(min_tp-1);
        obs_seq.clean_up(min_tp-1);
    }

    !(beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty())
    */

    true
}