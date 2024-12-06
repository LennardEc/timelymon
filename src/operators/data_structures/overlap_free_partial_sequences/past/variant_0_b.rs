use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence0, Sats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::Sat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::parser::formula_syntax_tree::Constant::Int;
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

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Sat0 {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end()) {
                        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        } _ => { init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp) }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end()) {
                        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        } _ => { init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp) }
                    }
                } _ => { init_sat_0(tp, tp, tp, seq_up as usize, tp) }
            }
        }
        Literal(_) => { init_sat_0(tp, tp, tp, tp, tp) }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, sat: Sat0) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        sats.timepoints.insert(sat.tp);
        sats.min_tp = min_tp(sats.min_tp, sat.tp);
        sats.max_tp = max_tp(sats.max_tp, sat.tp);
        (valuation, insert_into_satisfactions(sats, sat))
    } else {
        let res = sat.lowest_out..sat.highest_out+1;
        let tps = BTreeSet::from([sat.tp]);
        let new_sats = Sats0 {
            timepoints: tps,
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            beta_satisfactions_sat_0: vec![sat]
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut Sats0, sat: Sat0) -> Vec<Range<usize>> {
    if sats.beta_satisfactions_sat_0.is_empty() {
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions_sat_0.push(sat);
        return vec![res]
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.beta_satisfactions_sat_0, sat.tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let highest = sats.beta_satisfactions_sat_0.get(opt_pred.unwrap()).unwrap().highest_out;
        highest >= sat.lowest_out || highest+1 == sat.lowest_out
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = sats.beta_satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest_out;
        sat.highest_out >= lowest || sat.highest_out+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions_sat_0.insert(index, sat);
        vec![res]
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(sats, sat, opt_succ.unwrap())
    } else {
        handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut Sats0, sat: Sat0, index: usize) -> Vec<Range<usize>> {
    let pred = betas.beta_satisfactions_sat_0.get_mut(index).unwrap();
    pred.tp = max(sat.tp, pred.tp);
    let range = pred.highest_out+1..sat.highest_out+1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    vec![range]
}

fn remove_loop_time(betas: &mut Sats0, index: usize, highest_out: usize, highest_seq: usize) -> (Vec<Sat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut highest_seq = highest_seq;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions_sat_0.get(index) {
            let overlap = (highest_seq >= next_succ.lowest_seq || highest_seq+1 >= next_succ.lowest_seq)
                && (highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out);
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                highest_seq = next_succ.highest_seq;
                remove_stack.push(betas.beta_satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                highest_seq = next_succ.highest_seq;
                remove_stack.push(betas.beta_satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn remove_loop(betas: &mut Sats0, index: usize, highest_out: usize) -> (Vec<Sat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions_sat_0.get(index) {
            let overlap = (highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out);
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.beta_satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.beta_satisfactions_sat_0.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn insert_handle_succ(betas: &mut Sats0, sat: Sat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.beta_satisfactions_sat_0.get(index).unwrap().clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }

    for next_succ in remove_loop(betas, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.tp = next_succ.tp;
        succ.highest_out = next_succ.highest_out;
        succ.highest_seq = next_succ.highest_seq;
    }

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    betas.beta_satisfactions_sat_0[index] = succ;
    ranges
}

fn handle_pred_succ(betas: &mut Sats0, sat: Sat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.beta_satisfactions_sat_0.get(succ_index).unwrap().clone();
    let mut new_elem = betas.beta_satisfactions_sat_0.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest_out+1..succ.lowest_out);

    let (remove_stack, _, _) = remove_loop(betas, pred_index, sat.highest_out);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out+1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.highest_seq = next_succ.highest_seq;
        curr_succ.tp = next_succ.tp;
    }

    if sat.highest_out > curr_succ.highest_out {
        res.push(curr_succ.highest_out+1..sat.highest_out+1);
        new_elem.highest_out = sat.highest_out;
        new_elem.highest_seq = sat.highest_seq;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
        new_elem.highest_seq = curr_succ.highest_seq;
    }

    new_elem.tp = curr_succ.tp;

    if !betas.beta_satisfactions_sat_0.is_empty() {
        if pred_index == betas.beta_satisfactions_sat_0.len() {
            betas.beta_satisfactions_sat_0.push(new_elem);
        } else {
            betas.beta_satisfactions_sat_0.insert(pred_index, new_elem);
        }
    } else {
        betas.beta_satisfactions_sat_0.insert(0, new_elem);
    }
    res
}




// insert alpha
pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if let Some(new_interval) = beta_alpha.satisfactions.insert(tp) {
        let mut result = Vec::with_capacity(4);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.beta_satisfactions_sat_0.len() > 0 {
                if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                    let (res, str) = insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq);
                    if !res.is_empty() {
                        if valuation.clone() == vec![Int(4), Int(845748790)] {
                            //println!("{}\n {:?}", str, res);
                        }
                        result.push((valuation.clone(), res));
                    }
                }
            }
        }
        result
    } else { vec![] }
}

fn insert_alpha_sats_update(sats: &mut Sats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (Vec<Range<usize>>, String) {
    if sats.beta_satisfactions_sat_0.len() == 1 {
        return insert_alpha_sats_update_simple(sats, new_interval, interval, obs_seq)
    }

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    if pending_updates.is_empty() { return (vec![], "".to_string()) }

    let updates  = pending_updates.clone();
    let beta_before = sats.beta_satisfactions_sat_0.clone();

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    let mut ups = vec![];

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index+1, new_highest);

        let off = off_set.clone();
        let up = update_counter.clone();

        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let x = format!("Remove stack {:?}\nOffset {:?} => New offset {:?}\nUpdate {:?} => New Update {:?}"
        , remove_stack.clone(), off, off_set, up, update_counter);

        let new_beta = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();
        let new_before = new_beta.clone();

        if remove_stack.is_empty() { update_counter += 1 }

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.tp = next_succ.tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }

        let new_after = new_beta.clone();

        ups.push(format!("{:?}\n{}\n{:?}", new_before, x, new_after));
    }

    let betas_after = sats.beta_satisfactions_sat_0.clone();

    let y = "".to_string();// format!("\n{:?}\n{:?}\n{:?}\n{:?}", updates, beta_before, ups, betas_after);

    (results, y)
}

fn insert_alpha_sats_update_simple(sats: &mut Sats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (Vec<Range<usize>>, String) {
    let mut res = Vec::new();

    let before = sats.beta_satisfactions_sat_0.clone();

    let sat = sats.beta_satisfactions_sat_0.get_mut(0).unwrap();

    let (lower, upper) = match new_interval {
        Literal(a) => {(a as usize, a as usize)}
        Interval(a, b) => {(a as usize, b as usize)}
    };

    let mut new = 0;

    if (sat.highest_seq < upper) && (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) {
        sat.highest_seq = upper;
        if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            new = new_up.clone();
            if new_up > sat.highest_out {
                if sat.highest_seq < new_up {
                    res.push(sat.highest_out + 1..sat.highest_seq + 1);
                    sat.highest_out = sat.highest_seq;
                } else {
                    res.push(sat.highest_out + 1..new_up + 1);
                    sat.highest_out = new_up;
                }
            }
        }
    }

    let after = sats.beta_satisfactions_sat_0.clone();

    (res, format!("Before {:?}\n{:?}\nAfter {:?}", before, new, after).to_string())
}

fn insert_alpha_sats_update_multiple(sats: &mut Sats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => { (a as usize, a as usize) }
            Interval(a, b) => { (a as usize, b as usize) }
        };

        if (sat.highest_seq < upper) && (sat.tp >= lower || sat.tp + 1 == lower) {
            sat.highest_seq = upper;
            if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_up > sat.highest_out {
                    let up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    res = Some(up);
                }
            }
        }
    }
    res
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => { Some(b) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => { Some(b) }
                _ => { None }
            }
        } _ => { None }
    }
}




pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequence0, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.beta_satisfactions_sat_0.len() > 0 {
                let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
                if !res.0.is_empty() {
                    if valuation.clone() == vec![Int(4), Int(845748790)] {
                        //println!("{}\n {:?}", res.1, res.0);
                    }
                    result.push((valuation.clone(), res.0));
                }
            }
        }
    }
    result
}

fn update_time_sats(sats: &mut Sats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> (Vec<Range<usize>>, String) {
    let new_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return (vec![], "".to_string()) }

    if sats.beta_satisfactions_sat_0.len() == 1 {
        let sat = sats.beta_satisfactions_sat_0.get_mut(0).unwrap();
        return time_update_single(sat, interval, obs_seq)
    }

    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = time_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    if pending_updates.is_empty() { return (vec![], "Empty Update".to_string()) }

    let updates  = pending_updates.clone();
    let beta_before = sats.beta_satisfactions_sat_0.clone();

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    let mut ups = vec![];

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let highest_seq = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap().clone().highest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index+1, new_highest, highest_seq);

        let off = off_set.clone();
        let up = update_counter.clone();

        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let x = format!("Remove stack {:?}\nOffset {:?} => New offset {:?}\nUpdate {:?} => New Update {:?}"
                        , remove_stack.clone(), off, off_set, up, update_counter);

        if remove_stack.is_empty() { update_counter += 1 }

        let new_beta = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();
        let new_before = new_beta.clone();

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.tp = next_succ.tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_beta.highest_out < new_highest && new_highest <= new_beta.highest_seq {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }

        let new_after = new_beta.clone();

        ups.push(format!("{:?}\n{}\n{:?}", new_before, x, new_after));
    }

    let betas_after = sats.beta_satisfactions_sat_0.clone();

    let y = "".to_string();//format!("\n{:?}\n{:?}\n{:?}\n{:?}", updates, beta_before, ups, betas_after);

    (results, y)
}

fn time_update_single(sat: &mut Sat0, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (Vec<Range<usize>>, String) {
    let mut result = Vec::new();
    if sat.highest_seq > sat.highest_out {
        if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            if new_up > sat.highest_out {
                if new_up > sat.highest_seq {
                    result.push(sat.highest_out+1..sat.highest_seq+1);
                    sat.highest_out = sat.highest_seq;
                } else {
                    result.push(sat.highest_out+1..new_up+1);
                    sat.highest_out = new_up;
                }
            }
        }
    }

    (result, "Single".to_string())
}

fn time_update_multiple(sats: &mut Sats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(index) {
        let upper = match new_interval {
            Literal(a) => { a as usize }
            Interval(_a, b) => { b as usize }
        };
        if sat.tp <= upper {
            if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_up > sat.highest_out {
                    res = Some(new_up);
                }
            }
        }
    }
    res
}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    beta_alpha.subscribers.retain(|_, betas| {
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

    if flag && min_tp > 0 {
        beta_alpha.satisfactions.clean_up(min_tp-1);
        // todo
        // clean obs_seq.clean_up(min_tp-1);
    }

    !(beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty())
}