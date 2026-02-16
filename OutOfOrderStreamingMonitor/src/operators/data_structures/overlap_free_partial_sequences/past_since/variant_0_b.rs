use std::cmp::{max, min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0, PastSats0, SearchableSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_past_generic};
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

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> PastSat0 {
    let (seq_low, seq_up) = if let Interval(_, seq_up) = relevant_seq { (tp, seq_up) } else { (tp, tp) };

    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        let tps = obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past);
        if let InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) = tps { (tp, b) } else { (tp, tp) }
    } else { (tp, tp) };

    let actual_out = overlap(seq_low, seq_up, out_low, out_up);
    init_sat_0(tp, seq_low, actual_out.start, seq_up, actual_out.end)
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence0, valuation: Valuation, sat: PastSat0) -> (Valuation, Vec<Range<usize>>) {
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
        handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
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
    let mut succ = betas.satisfactions[index].clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }

    for next_succ in remove_loop_past_generic(&mut betas.satisfactions, index+1, sat.highest_out).0{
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

fn handle_pred_succ(betas: &mut PastSats0, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest_out+1..succ.lowest_out);

    let remove_stack = remove_loop_past_generic(&mut betas.satisfactions, pred_index, sat.highest_out).0;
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

fn insert_alpha_sats_update(sats: &mut PastSats0, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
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

fn insert_alpha_sats_update_simple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let sat = &mut sats.satisfactions[0];
    let (lower, upper) = new_interval.flatten();

    let is_relevant = sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq + 1 == lower);
    if !is_relevant { return vec![]; }

    sat.highest_seq = max(upper, sat.highest_seq);

    let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_up| new_up > sat.highest_out)
    else { return vec![]; };

    let capped = new_up.min(sat.highest_seq);
    let range = sat.highest_out + 1..capped + 1;
    sat.highest_out = capped;
    vec![range]
}

fn insert_alpha_sats_update_multiple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    if sat.highest_seq >= upper || (sat.tp < lower && sat.tp + 1 != lower) {
        return None;
    }

    sat.highest_seq = upper;
    insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_up| new_up > sat.highest_out)
        .map(|new_up| new_up.min(sat.highest_seq))
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => { Some(b) } _ => { None }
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

fn update_time_sats(sats: &mut PastSats0, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() { return vec![] }

    if sats.satisfactions.len() == 1 {
        return time_update_single(&mut sats.satisfactions[0], interval, obs_seq)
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

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(&mut sats.satisfactions, adjusted_beta_index+1, new_highest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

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
    let Some(new_up) = (sat.highest_seq > sat.highest_out)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_up| new_up > sat.highest_out)
    else { return vec![]; };

    let capped = new_up.min(sat.highest_seq);
    let range = vec![sat.highest_out + 1..capped + 1];
    sat.highest_out = capped;
    range
}

fn time_update_multiple(sats: &mut PastSats0, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let sat = sats.satisfactions.get(index)?;
    let (_, upper) = new_interval.flatten();
    (sat.tp <= upper)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_up| new_up > sat.highest_out)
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
        let sub_length = subs.satisfactions.len();
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(sub) = subs.satisfactions.get(running_index) {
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
    let verdict = if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp }  else { Keep };

    let min_tps = beta_alpha.subscribers.iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp).collect::<Vec<usize>>()
        .into_iter().min().unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 { beta_alpha.satisfactions.clean_up(min_tps - 1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}