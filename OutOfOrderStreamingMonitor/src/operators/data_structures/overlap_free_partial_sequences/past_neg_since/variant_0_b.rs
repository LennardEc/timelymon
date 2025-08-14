use std::cmp::{max};
use std::collections::BTreeSet;
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequence0A, PastSat0, PastSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::shared_functionalities::find_neighbours_sat_0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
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
            insert_into_sats(beta, tuple, tp)
        } else { (tuple, vec![]) }
    } else {
        let p = PastSats0 {
            timepoints: BTreeSet::from([tp]),
            beta_satisfactions: vec![PastSat0 { tp, lowest_out: tp, highest_out: tp }],
            min_tp: Some(tp), max_tp: Some(tp),
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![tp..tp+1])
    }
}

fn insert_into_sats(sats: &mut PastSats0, tuple: Valuation, tp: usize) -> (Valuation, Vec<Range<usize>>) {
    if sats.beta_satisfactions.is_empty() {
        sats.beta_satisfactions.push(PastSat0 { tp, lowest_out: tp, highest_out: tp });
        (tuple, vec![tp..tp+1])
    } else {
        let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.beta_satisfactions, tp);
        let has_pred = opt_pred.is_some();

        let pred_overlap = if has_pred {
            let highest = sats.beta_satisfactions.get(opt_pred.unwrap()).unwrap().highest_out;
            highest >= tp || highest+1 == tp
        } else { false };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let lowest = sats.beta_satisfactions.get(opt_succ.unwrap()).unwrap().lowest_out;
            tp >= lowest || tp+1 >= lowest
        } else { false };

        let sat = PastSat0 { tp, lowest_out: tp, highest_out: tp };
        let res = if !pred_overlap && !succ_overlap {
            // trivial insert no overlap
            let index = if has_succ { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
            sats.beta_satisfactions.insert(index, sat);
            vec![tp..tp+1]
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred(sats, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ(sats, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
        };

        (tuple, res)
    }
}

fn remove_loop(betas: &mut PastSats0, index: usize, highest_out: usize) -> (Vec<PastSat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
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
    vec![range]
}

fn insert_handle_succ(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.beta_satisfactions.get(index).unwrap().clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
    }

    for next_succ in remove_loop(betas, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.tp = next_succ.tp;
        succ.highest_out = next_succ.highest_out;
    }

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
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
        curr_succ.tp = next_succ.tp;
    }

    if sat.highest_out > curr_succ.highest_out {
        res.push(curr_succ.highest_out+1..sat.highest_out+1);
        new_elem.highest_out = sat.highest_out;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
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





pub fn compute_beta(betas: &mut NegativeBetaAlphaSequence0A, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut updates = Vec::new();
        for (index, b) in beta.beta_satisfactions.iter().enumerate() {
            let lower = if b.tp < b.highest_out {b.highest_out} else {b.tp};
            if lower < alpha_frontier {
                if let Some(intervals) = betas.satisfactions.past_from_to(lower+1, alpha_frontier) {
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
    let high = match extension {
        AntiIntervals::Literal(b) | AntiIntervals::Interval(_, b) => {b}
        _ => {unreachable!()}
    };

    match obs_seq.associated_interval_tp(beta_tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                    Some(if b > high { high } else { b })
                }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                    Some(if b > high { high } else { b })
                }
                _ => { None }
            }
        } _ => { None }
    }
}

fn update_loop(sats: &mut PastSats0, updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
    if updates.is_empty() { return vec![] }

    let number_of_updates = updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = updates[update_counter].clone();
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
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}

pub fn get_beta_information(beta_alpha: &mut NegativeBetaAlphaSequence0A, valuation: Valuation) -> (usize, usize, usize) {
    if let Some(past) = beta_alpha.subscribers.get(&valuation) {
        (past.beta_satisfactions.len(), past.min_tp.unwrap_or(0), past.max_tp.unwrap_or(0))
    } else { (0,0,0) }
}

pub fn get_all_information(beta_alpha: &mut NegativeBetaAlphaSequence0A) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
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

pub fn clean_up_0_b(beta_alpha: &mut NegativeBetaAlphaSequence0A, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {  min_tp(prev_min, fs.tp) } else { prev_min }
    }

    fn _extract_ts(ii: InfinityIntervals) -> usize {
        if let InfinityIntervals::Literal(_, ts) = ii { ts } else { panic!("Index is not literal, shouldn't happen") }
    }

    let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
    let has_gap = has_gap_opt.is_some();

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts = _extract_ts(obs_seq.observations[frontier_ind]);

    beta_alpha.subscribers.retain(|_, subs| {
        subs.timepoints.retain(|tp| tp > &frontier_tp);

        let sub_length = subs.beta_satisfactions.len();
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(sub) = subs.beta_satisfactions.get(running_index) {
                if has_gap && sub.highest_out < has_gap_opt.unwrap() { up_opt = Some(running_index); } else {
                    if sub.tp < frontier_tp {
                        let beta_ts = _extract_ts(obs_seq.observations[find_index_tp_with_upper(&obs_seq.observations, frontier_ind, sub.tp)]);
                        if beta_ts + beta_alpha.interval.get_raw_start() < frontier_ts { up_opt = Some(running_index); } else { break }
                    } else { break }
                }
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
    let verdict = if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp }  else { Keep };

    let min_tps = beta_alpha.subscribers.iter()
        .map(|(_, beta)| beta.beta_satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp).collect::<Vec<usize>>()
        .into_iter().min().unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 { beta_alpha.satisfactions.clean_up(min_tps - 1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}