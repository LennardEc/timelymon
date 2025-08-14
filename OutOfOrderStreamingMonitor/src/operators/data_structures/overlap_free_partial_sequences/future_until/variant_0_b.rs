use std::cmp::{min};
use std::collections::BTreeSet;
use std::ops::Range;
use itertools::Itertools;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0, FutureSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0};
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

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> FutureSat0 {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
                    match obs_seq.associated_interval_ts_exact(low_ts, beta_ts, Future) {
                        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                            let lower = if a < seq_low { seq_low } else { a };
                            init_sat_0(tp, seq_low, lower, seq_up, tp) }
                        _ => { init_sat_0(tp, seq_low, tp, seq_up, tp) }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
                    if up_low < low_ts {
                        match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
                            InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                let lower = if a < seq_low { seq_low } else { a };
                                init_sat_0(tp, seq_low, lower, seq_up, tp)
                            } _ => { init_sat_0(tp, seq_low , tp, seq_up, tp) }
                        }
                    } else { init_sat_0(tp, seq_low, tp, tp, tp) }
                } _ => { init_sat_0(tp, seq_low, tp, tp, tp) }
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
            satisfactions: vec![sat]
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut FutureSats0, sat: FutureSat0) -> Vec<Range<usize>> {
    if sats.satisfactions.is_empty() {
        let res = sat.lowest_out..sat.highest_out+1;
        sats.satisfactions.push(sat);
        return vec![res]
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.satisfactions, sat.tp);

    let pred_overlap = if opt_pred.is_some() {
        let highest = sats.satisfactions.get(opt_pred.unwrap()).unwrap().highest_out;
        highest >= sat.lowest_out || highest+1 == sat.lowest_out
    } else { false };

    let succ_overlap = if opt_succ.is_some() {
        let lowest = sats.satisfactions.get(opt_succ.unwrap()).unwrap().lowest_out;
        sat.highest_out >= lowest || sat.highest_out+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        let res = sat.lowest_out..sat.highest_out+1;
        sats.satisfactions.insert(index, sat);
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
        if let Some(pred_next) = betas.satisfactions.get(index) {
            let overlap = lowest <= pred_next.highest_out || pred_next.highest_out + 1 == lowest;
            let lower = lowest < pred_next.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                offset += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions.remove(index));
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

    let pred = betas.satisfactions.get_mut(index-offset).unwrap();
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
    let succ = betas.satisfactions.get_mut(index).unwrap();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }
    succ.tp = min(succ.tp, sat.tp);
    ranges
}

fn handle_pred_succ(betas: &mut FutureSats0, sat: FutureSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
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
        if new_ind >= betas.satisfactions.len() {
            betas.satisfactions.push(new_elem);
        } else {
            betas.satisfactions.insert(new_ind, new_elem);
        }
    } else {
        betas.satisfactions.insert(0, new_elem);
    }
    res
}





pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::with_capacity(2);
    for range in tps.clone() {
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

fn insert_alpha_sats_update(sats: &mut FutureSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if sats.satisfactions.len() == 1 {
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
        let new_beta = sats.satisfactions.get_mut(new_ind).unwrap();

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
    let sat = sats.satisfactions.get_mut(0).unwrap();

    let (lower, upper) = new_interval.flatten();

    if (lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1) {
        sat.lowest_seq = lower;
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            if new_low < sat.lowest_out  {
                if new_low < sat.lowest_seq {
                    res.push(sat.lowest_seq..sat.lowest_out);
                    sat.lowest_out = sat.lowest_seq;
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
    if let Some(sat) = sats.satisfactions.get_mut(index) {
        let (lower, upper) = new_interval.flatten();

        if (lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1) {
            sat.lowest_seq = lower;
            if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_low >= sat.lowest_seq && new_low < sat.lowest_out {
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
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts, Future) {
                InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => { Some(a) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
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
            if sats.satisfactions.len() > 0 {
                let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
                if !res.is_empty() { result.push((valuation.clone(), res)); }
            }
        }
    }
    result
}

fn remove_loop_time(betas: &mut FutureSats0, pred_index: usize, lowest_out: usize, lowest_seq: usize) -> (Vec<FutureSat0>, usize, usize) {
    if pred_index == 0 {return (vec![], 0, 1)}
    let mut index = pred_index - 1;
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut lowest_seq = lowest_seq;
    loop {
        if let Some(next_pred) = betas.satisfactions.get(index) {
            let overlap = (next_pred.highest_seq >= lowest_seq || next_pred.highest_seq+1 >= lowest_seq)
                && (next_pred.highest_out >= lowest_out || next_pred.highest_out+1 == lowest_out);
            let lower = lowest_out < next_pred.lowest_out;
            if !overlap {
                break
            } else if overlap && !lower {
                //lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                lowest_seq = next_pred.lowest_seq;
                remove_stack.push(betas.satisfactions.remove(index));
                update_counter += 1;
                off_set += 1;
                if index > 0 { index -= 1 } else { break }
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn update_time_sats(sats: &mut FutureSats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return vec![] }

    if sats.satisfactions.len() == 1 {
        let sat = sats.satisfactions.get_mut(0).unwrap();
        return  time_update_single(sat, interval, obs_seq)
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
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let lowest_seq = sats.satisfactions.get_mut(adjusted_beta_index).unwrap().clone().lowest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index, new_lowest, lowest_seq);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = sats.satisfactions.get_mut(new_ind).unwrap();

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
    if let Some(sat) = sats.satisfactions.get_mut(index) {
        let (lower, _) = new_interval.flatten();
        if lower <= sat.tp && sat.lowest_seq < sat.lowest_out{
            if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_low < sat.lowest_out {
                    return if new_low < sat.lowest_seq {
                        Some(sat.lowest_seq)
                    } else {
                        Some(new_low)
                    }
                }
            }
        }
    }
    None
}


pub fn get_beta_information(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation) -> (usize, usize, usize) {
    if let Some(past) = beta_alpha.subscribers.get(&valuation) {
        (past.satisfactions.len(), past.min_tp.unwrap_or(0), past.max_tp.unwrap_or(0))
    } else { (0,0,0) }
}

pub fn get_all_information(beta_alpha: &mut BetaAlphaSequence0) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
    let mut mins = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut maxs = Vec::with_capacity(beta_alpha.subscribers.len());
    let mut lens = Vec::with_capacity(beta_alpha.subscribers.len());
    for key in beta_alpha.subscribers.keys().sorted() {
        let past = beta_alpha.subscribers.get(key).unwrap();
        lens.push(past.satisfactions.len());
        mins.push(past.min_tp.unwrap_or(0));
        maxs.push(past.max_tp.unwrap_or(0));
    }
    (mins, maxs, lens)
}


pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, stats: &mut RangeStats) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.tp) } else { prev_min }
    }

    beta_alpha.subscribers.retain(|_, subs| {
        subs.timepoints.retain(|tp| *tp > frontier_tp);
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(beta) = subs.satisfactions.get(running_index) {
                if beta.tp < frontier_tp { up_opt = Some(running_index); } else { break }
            } else { break }
            if running_index < subs.satisfactions.len() { running_index += 1 } else { break }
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

    let verdict = if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp } else { Keep };
    if frontier_tp > 0 { beta_alpha.satisfactions.clean_up(frontier_tp - 1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}