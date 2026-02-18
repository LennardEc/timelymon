use std::cmp::{max, min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::find_neighbours_sat_0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_future_generic};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation.clone(), sat)
}

fn overlap(seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> Range<usize>  {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper { lower..upper } else { seq_low..seq_low }
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> FutureSat0 {
    let (seq_low, seq_up) = if let Interval(seq_low, seq_up) = relevant_seq { (seq_low, seq_up) } else { (tp, tp) };
    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        let up_low = up_ts.saturating_sub(interval.get_raw_end());
        if up_low < low_ts {
            match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
                InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                    (if a < seq_low { seq_low } else { a }, tp)
                } _ => { (tp, tp) }
            }
        } else { (tp, tp) }
    } else { (tp, tp) };

    let actual_out = overlap(seq_low, seq_up, out_low, out_up);
    init_sat_0(tp, seq_low, actual_out.start, seq_up, actual_out.end)
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, sat: FutureSat0) -> (Valuation, Vec<Range<usize>>) {
    let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) else {
        let res = sat.lowest_out..sat.highest_out+1;
        let new_sats = FutureSats0 { min_tp: Some(sat.tp), max_tp: Some(sat.tp), satisfactions: vec![sat] };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        return (valuation, vec![res])
    };

    sats.min_tp = min_tp(sats.min_tp, sat.tp);
    sats.max_tp = max_tp(sats.max_tp, sat.tp);
    (valuation, insert_into_satisfactions(sats, sat))
}

fn insert_into_satisfactions(betas: &mut FutureSats0, sat: FutureSat0) -> Vec<Range<usize>> {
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

fn insert_handle_pred(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) = remove_loop_future_generic(&mut betas.satisfactions, index, sat.lowest_out);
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
    let succ = &mut betas.satisfactions[index];
    let mut ranges = Vec::new();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }
    succ.tp = min(succ.tp, sat.tp);
    ranges
}

fn insert_handle_pred_succ(betas: &mut FutureSats0, sat: FutureSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) = remove_loop_future_generic(&mut betas.satisfactions, pred_index+1, sat.lowest_out);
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

    let insert_idx = pred_index.saturating_sub(offset.saturating_sub(1)).min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}





pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence0, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps.into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) else { continue };
            results.push((valuation.clone(), insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq)));
        }
    }
    results
}

fn insert_alpha_sats_update(sats: &mut FutureSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind+1).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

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

fn insert_alpha_sats_update_multiple(sats: &mut FutureSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    // todo should be negated?
    if !((lower < sat.lowest_seq) && (sat.tp <= upper || sat.tp == upper + 1)) { return None; }

    sat.lowest_seq = lower;
    insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_low| new_low >= sat.lowest_seq && new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.lowest_seq))
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    if up_low >= low_ts { return None; }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => { Some(a) }
        _ => { None }
    }
}



pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequence0, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.is_empty() { return result }
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
        result.push((valuation.clone(), res));
    }
    result
}

fn update_time_sats(sats: &mut FutureSats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return vec![] }


    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_lower) = time_update(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_lower));
        }
    }

    if pending_updates.is_empty() { return vec![] }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        for next_pred in remove_stack {
            results.push(next_pred.highest_out+1..new_beta.lowest_out);
            new_beta.tp = next_pred.tp;
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.lowest_seq = next_pred.lowest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

fn time_update(sats: &mut FutureSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let sat = sats.satisfactions.get(index)?;
    let (lower, _) = new_interval.flatten();

    (lower <= sat.tp && sat.lowest_seq < sat.lowest_out)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_low| new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.lowest_seq))
}



pub fn clean_up(beta_alpha: &mut BetaAlphaSequence0, frontier_tp: usize, stats: &mut RangeStats) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.tp) } else { prev_min }
    }

    beta_alpha.subscribers.retain(|_, subs| {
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