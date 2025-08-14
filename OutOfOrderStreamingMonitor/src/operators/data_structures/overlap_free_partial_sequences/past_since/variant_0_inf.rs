use std::cmp::{max};
use std::collections::BTreeSet;
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0Inf, PastSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::{Keep};
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0Inf, valuation: Valuation, tp: usize) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) { return (valuation, vec![]) }
    }

    // find relevant partial sequence and compute satisfactions
    let sat = match insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp) {
        Interval(seq_low, seq_up) => {
            init_sat_0(tp, seq_low, seq_low, seq_up, seq_up)
        }
        Literal(a) => {
            init_sat_0(tp, tp, a, tp, a)
        }
    };

    // insert into sats
    insert_into_sats(beta_alpha, valuation, sat)
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0Inf, valuation: Valuation, sat: PastSat0) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        sats.timepoints.insert(sat.tp);
        sats.min_tp = min_tp(sats.min_tp, sat.tp);
        sats.max_tp = max_tp(sats.max_tp, sat.tp);
        (valuation, insert_into_satisfactions(sats, sat))
    } else {
        let res = sat.lowest_out..sat.highest_out+1;
        let tps = BTreeSet::from([sat.tp]);
        let new_sats = PastSats0 {
            timepoints: tps,
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            beta_satisfactions: vec![sat]
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut PastSats0, sat: PastSat0) -> Vec<Range<usize>> {
    if sats.beta_satisfactions.is_empty() {
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions.push(sat);
        vec![res]
    } else {
        let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.beta_satisfactions, sat.tp);

        let has_pred = opt_pred.is_some();
        let pred_overlap = if has_pred {
            let highest = sats.beta_satisfactions.get(opt_pred.unwrap()).unwrap().highest_out;
            highest >= sat.lowest_out || highest+1 == sat.lowest_out
        } else { false };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let lowest = sats.beta_satisfactions.get(opt_succ.unwrap()).unwrap().lowest_out;
            sat.highest_out >= lowest || sat.highest_out+1 >= lowest
        } else { false };

        if !pred_overlap && !succ_overlap {
            let index = if has_succ { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
            let res = sat.lowest_out..sat.highest_out+1;
            sats.beta_satisfactions.insert(index, sat);
            vec![res]
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred(sats, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ(sats, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }
}

fn remove_loop(betas: &mut PastSats0, index: usize, highest_out: usize) -> (Vec<PastSat0>, usize, usize) {
    let (mut remove_stack, mut update_counter, mut off_set) = (Vec::new(), 0usize, 0usize);
    loop {
        if let Some(next_succ) = betas.beta_satisfactions.get(index) {
            let overlap = highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out;
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.beta_satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.beta_satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn insert_handle_pred(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let pred = betas.beta_satisfactions.get_mut(index).unwrap();
    pred.tp = max(sat.tp, pred.tp);
    let range = pred.highest_out+1..sat.highest_out+1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    vec![range]
}

fn insert_handle_succ(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.beta_satisfactions.get(index).unwrap().clone();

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

    betas.beta_satisfactions[index] = succ;
    ranges
}

fn insert_handle_pred_succ(betas: &mut PastSats0, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.beta_satisfactions.get(succ_index).unwrap().clone();
    let mut new_elem = betas.beta_satisfactions.remove(pred_index);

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

    if !betas.beta_satisfactions.is_empty() {
        if pred_index == betas.beta_satisfactions.len() {
            betas.beta_satisfactions.push(new_elem);
        } else {
            betas.beta_satisfactions.insert(pred_index, new_elem);
        }
    } else {
        betas.beta_satisfactions.insert(0, new_elem);
    }
    res
}




pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0Inf, tps: Vec<TransmissionRange>) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::with_capacity(2);
    for range in tps {
        if let Some(new_interval) = beta_alpha.satisfactions.range_insert(range) {
            for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
                if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                    result.push((valuation.clone(), insert_alpha_sats_update(sats, lower, upper, new_interval)));
                }
            }
        }
    }
    result
}

fn insert_alpha_sats_update(sats: &mut PastSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals) -> Vec<Range<usize>> {
    if sats.beta_satisfactions.len() == 1 {
        return insert_alpha_sats_update_simple(sats, new_interval)
    }

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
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
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index+1, new_highest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let new_beta = sats.beta_satisfactions.get_mut(adjusted_beta_index).unwrap();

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
    }
    results
}

fn insert_alpha_sats_update_simple(sats: &mut PastSats0, new_interval: Intervals) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if let Some(sat) = sats.beta_satisfactions.get_mut(0) {
        let (lower, upper) = new_interval.flatten();
        if sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) {
            sat.highest_seq = max(upper, sat.highest_seq);
            if upper > sat.highest_out {
                if upper > sat.highest_seq {
                    res.push(sat.highest_out + 1..sat.highest_seq + 1);
                    sat.highest_out = sat.highest_seq;
                } else {
                    res.push(sat.highest_out + 1..upper + 1);
                    sat.highest_out = upper;
                }
            }
        }
    }
    return res
}

fn insert_alpha_sats_update_multiple(sats: &mut PastSats0, new_interval: Intervals, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions.get_mut(index) {
        let (lower, upper) = new_interval.flatten();
        if sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) {
            sat.highest_seq = max(upper, sat.highest_seq);
            if upper > sat.highest_out {
                let up = if upper > sat.highest_seq { sat.highest_seq } else { upper };
                res = Some(up);
            }
        }
    }
    res
}

pub fn get_beta_information(beta_alpha: &mut BetaAlphaSequence0Inf, valuation: Valuation) -> (usize, usize, usize) {
    if let Some(past) = beta_alpha.subscribers.get(&valuation) {
        (past.beta_satisfactions.len(), past.min_tp.unwrap_or(0), past.max_tp.unwrap_or(0))
    } else { (0,0,0) }
}

pub fn get_all_information(beta_alpha: &mut BetaAlphaSequence0Inf) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
    let mut mins = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut maxs = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut lens = Vec::with_capacity(beta_alpha.subscribers.len());
    for key in beta_alpha.subscribers.keys().sorted() {
        let past = beta_alpha.subscribers.get(key).unwrap();
        lens.push(past.beta_satisfactions.len());
        mins.push(past.min_tp.unwrap_or(0));
        maxs.push(past.max_tp.unwrap_or(0));
    }
    (mins, maxs, lens)
}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0Inf, frontier_tp: usize, stats: &mut RangeStats) -> CleanUp  {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {  min_tp(prev_min, fs.tp) } else { prev_min }
    }

    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            subs.timepoints.retain(|tp| tp > &frontier_tp);
            let sub_length = subs.beta_satisfactions.len();
            let mut running_index = 0usize;
            let mut up_opt: Option<usize> = None;
            loop {
                if let Some(sub) = subs.beta_satisfactions.get(running_index) {
                    if sub.tp < frontier_tp && sub.highest_seq < frontier_tp { up_opt = Some(running_index); } else { break }
                } else { break }
                if running_index < sub_length { running_index += 1 } else { break }
            }

            if let Some(up) = up_opt {
                if up+1 == subs.beta_satisfactions.len() { stats.register_remove(); } else {
                    let _ = subs.beta_satisfactions.drain(..=up);
                    stats.register_modified();
                    subs.min_tp = _inner_new_min_tp(subs.beta_satisfactions.first(), subs.min_tp);
                    let (n_min, n_max, n_n) = (subs.min_tp.unwrap_or(0), subs.max_tp.unwrap_or(0), subs.beta_satisfactions.len());
                    stats.add_range(n_min as f64, n_max as f64, n_n);
                }
            } else { stats.register_nothing(); }
            !subs.beta_satisfactions.is_empty()
        });
        if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp } else { Keep }
    } else { Keep };

    let min_tps = beta_alpha.subscribers.iter()
        .map(|(_, beta)| beta.beta_satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp).collect::<Vec<usize>>()
        .into_iter().min().unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 { beta_alpha.satisfactions.clean_up(min_tps-1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}