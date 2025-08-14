use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0, PastSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) { return (valuation, vec![]) }
    }

    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation.clone(), sat)
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> PastSat0 {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                            init_sat_0(tp, seq_low, tp, seq_up, min(seq_up, b))
                        } _ => { init_sat_0(tp, seq_low, tp, seq_up, tp) }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
                        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
                            init_sat_0(tp, seq_low, tp, seq_up, min(seq_up, b))
                        } _ => { init_sat_0(tp, seq_low, tp, seq_up, tp) }
                    }
                } _ => { init_sat_0(tp, tp, tp, seq_up, tp) }
            }
        }
        Literal(_) => { init_sat_0(tp, tp, tp, tp, tp) }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, sat: PastSat0) -> (Valuation, Vec<Range<usize>>) {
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
        return vec![res]
    }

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
        handle_pred_succ(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let pred = betas.beta_satisfactions.get_mut(index).unwrap();
    pred.tp = max(sat.tp, pred.tp);
    let range = pred.highest_out+1..sat.highest_out+1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    vec![range]
}

fn remove_loop_time(betas: &mut PastSats0, index: usize, highest_out: usize, highest_seq: usize) -> (Vec<PastSat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut highest_seq = highest_seq;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions.get(index) {
            let overlap = (highest_seq >= next_succ.lowest_seq || highest_seq+1 >= next_succ.lowest_seq)
                && (highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out);
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.beta_satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                highest_seq = next_succ.highest_seq;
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

fn handle_pred_succ(betas: &mut PastSats0, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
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



pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::with_capacity(2);
    for range in tps {
        if let Some(new_interval) = beta_alpha.satisfactions.range_insert(range) {
            for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
                if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                    result.push((valuation.clone(), insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq)));
                }
            }
        }
    }
    result
}

fn insert_alpha_sats_update(sats: &mut PastSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if sats.beta_satisfactions.len() == 1 {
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

fn insert_alpha_sats_update_simple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    let sat = sats.beta_satisfactions.get_mut(0).unwrap();

    let (lower, upper) = new_interval.flatten();
    if (sat.highest_seq < upper) && (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) {
        sat.highest_seq = max(upper, sat.highest_seq);
        if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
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
    res
}

fn insert_alpha_sats_update_multiple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions.get_mut(index) {
        let (lower, upper) = new_interval.flatten();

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
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => { Some(b) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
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
            let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
            if !res.is_empty() { result.push((valuation.clone(), res)); }
        }
    }
    result
}

fn update_time_sats(sats: &mut PastSats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return vec![] }

    if sats.beta_satisfactions.len() == 1 {
        let sat = sats.beta_satisfactions.get_mut(0).unwrap();
        return time_update_single(sat, interval, obs_seq)
    }

    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = time_update_multiple(sats, new_interval, interval, obs_seq, index) {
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

        let highest_seq = sats.beta_satisfactions.get_mut(adjusted_beta_index).unwrap().clone().highest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index+1, new_highest, highest_seq);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_beta = sats.beta_satisfactions.get_mut(adjusted_beta_index).unwrap();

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
    }
    results
}

fn time_update_single(sat: &mut PastSat0, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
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
    result
}

fn time_update_multiple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions.get_mut(index) {
        let (_, upper) = new_interval.flatten();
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


pub fn get_beta_information(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation) -> (usize, usize, usize) {
    if let Some(past) = beta_alpha.subscribers.get(&valuation) {
        (past.beta_satisfactions.len(), past.min_tp.unwrap_or(0), past.max_tp.unwrap_or(0))
    } else { (0,0,0) }
}

pub fn get_all_information(beta_alpha: &mut BetaAlphaSequence0) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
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


pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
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
                if has_gap && sub.highest_seq < has_gap_opt.unwrap() { up_opt = Some(running_index); } else {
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