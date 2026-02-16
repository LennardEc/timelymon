use std::cmp::{max};
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0Inf, PastSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_past_generic};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::{Keep};
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0Inf, valuation: Valuation, tp: usize) -> (Valuation, Vec<Range<usize>>) {
    let (low, up) = match insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp) {
        Interval(seq_low, seq_up) => { (seq_low, seq_up) }
        Literal(a) => { (a,a)}
    };
    insert_into_sats(beta_alpha, valuation, init_sat_0(tp, tp, low, tp, up))
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0Inf, valuation: Valuation, sat: PastSat0) -> (Valuation, Vec<Range<usize>>) {
    let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) else {
        let res = sat.lowest_out..sat.highest_out + 1;
        let new_sats = PastSats0 {
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions: vec![sat],
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        return (valuation, vec![res]);
    };

    sats.min_tp = min_tp(sats.min_tp, sat.tp);
    sats.max_tp = max_tp(sats.max_tp, sat.tp);
    (valuation, insert_into_satisfactions(sats, sat))
}

fn insert_into_satisfactions(betas: &mut PastSats0, sat: PastSat0) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_0(&betas.satisfactions, sat.tp);

    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, betas.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        betas.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(betas, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(betas, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let pred = betas.satisfactions.get_mut(index).unwrap();
    pred.tp = max(sat.tp, pred.tp);
    let range = pred.highest_out+1..sat.highest_out+1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    vec![range]
}

fn insert_handle_succ(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }

    for next_succ in remove_loop_past_generic(&mut betas.satisfactions, index+1, sat.highest_out).0 {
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

    betas.satisfactions[index] = succ;
    ranges
}

fn insert_handle_pred_succ(betas: &mut PastSats0, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest_out+1..succ.lowest_out);

    let (remove_stack, _, _) = remove_loop_past_generic(&mut betas.satisfactions, pred_index, sat.highest_out);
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

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}


pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0Inf, tps: Vec<TransmissionRange>) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps.into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) else { continue };
            results.push((valuation.clone(), insert_alpha_sats_update(sats, lower, upper, new_interval)));
        }
    }
    results
}

fn insert_alpha_sats_update(sats: &mut PastSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals) -> Vec<Range<usize>> {
    if sats.satisfactions.len() == 1 {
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
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(&mut sats.satisfactions, adjusted_beta_index+1, new_highest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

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
    let sat = &mut sats.satisfactions[0];
    let (lower, upper) = new_interval.flatten();

    let is_relevant = sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq + 1 == lower);
    if !is_relevant {
        return vec![];
    }

    sat.highest_seq = max(upper, sat.highest_seq);

    if upper <= sat.highest_out {
        return vec![];
    }

    let capped = upper.min(sat.highest_seq);
    let range = sat.highest_out + 1..capped + 1;
    sat.highest_out = capped;
    vec![range]
}

fn insert_alpha_sats_update_multiple(sats: &mut PastSats0, new_interval: Intervals, index: usize) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    let is_relevant = sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq + 1 == lower);
    if !is_relevant { return None; }

    sat.highest_seq = max(upper, sat.highest_seq);
    (upper > sat.highest_out).then(|| upper.min(sat.highest_seq))
}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0Inf, frontier_tp: usize, stats: &mut RangeStats) -> CleanUp  {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {  min_tp(prev_min, fs.tp) } else { prev_min }
    }

    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            let sub_length = subs.satisfactions.len();
            let mut running_index = 0usize;
            let mut up_opt: Option<usize> = None;
            loop {
                if let Some(sub) = subs.satisfactions.get(running_index) {
                    if sub.tp < frontier_tp && sub.highest_seq < frontier_tp { up_opt = Some(running_index); } else { break }
                } else { break }
                if running_index < sub_length { running_index += 1 } else { break }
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
        if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp } else { Keep }
    } else { Keep };

    let min_tps = beta_alpha.subscribers.iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp).collect::<Vec<usize>>()
        .into_iter().min().unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 { beta_alpha.satisfactions.clean_up(min_tps-1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}