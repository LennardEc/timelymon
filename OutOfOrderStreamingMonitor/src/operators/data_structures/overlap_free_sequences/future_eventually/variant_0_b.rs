use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::{find_neighbours, range_0_b};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::collect_compressed_intervals_0b;
use crate::operators::data_structures::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }
    let tmp_sats = process_data_eventually_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tp);
    eventually_insert_0_b(betas, tp, tmp_sats.start, tmp_sats.end)
}

fn process_data_eventually_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts, Future) {
                Literal(a) | Interval(a, _) => { a..tp }
                InfinityIntervalsReturn::Empty => { tp..tp }
            }
        }
        Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
                    Literal(a) | Interval(a, _) => { a..tp }
                    InfinityIntervalsReturn::Empty => { tp..tp }
                }
            } else { tp..tp }
        }
        _ => { tp..tp }
    }
}

fn eventually_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_0.is_empty() {
        // case 1 trivial insert
        betas.satisfactions_sat_0.push(FutureSat0::new((tp, lowest, highest)));
        return vec![lowest..highest+1]
    }

    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions_sat_0, tp);
    let (pred_overlap, pred_overreached) = if opt_pred.is_some() {
        let pred = betas.satisfactions_sat_0.get(opt_pred.unwrap()).unwrap();
        (pred.highest >= lowest || pred.highest+1 == lowest, lowest < pred.lowest)
    } else { (false, false) };

    let succ_overlap = if opt_succ.is_some() {
        let lowest = betas.satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest;
        highest >= lowest || highest+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        betas.satisfactions_sat_0.insert(index, FutureSat0::new((tp, lowest, highest)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        if pred_overreached {
            eventually_insert_0_b_handle_multi_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        } else {
            eventually_insert_0_b_handle_single_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        }
    } else if !pred_overlap && succ_overlap {
        eventually_insert_0_b_handle_succ(betas, tp, lowest, opt_succ.unwrap())
    } else {
        eventually_handle_pred_succ(betas, lowest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn eventually_handle_pred_succ(betas: &mut BetaSatisfaction0, lowest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions_sat_0.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) = remove_loop(betas, pred_index+1, lowest);
    for prev_next in remove_stack.iter() {
        res.push(prev_next.highest+1..new_elem.lowest);
        new_elem.lowest = prev_next.lowest;
        new_elem.tp = prev_next.tp;
    }

    if lowest < new_elem.lowest {
        res.push(lowest..new_elem.lowest);
        new_elem.lowest = lowest;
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
fn eventually_insert_0_b_handle_multi_pred(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) = remove_loop(betas, index, lowest);
    offset += tmp_offset;

    let pred = betas.satisfactions_sat_0.get_mut(index-offset).unwrap();

    for prev_next in remove_stack.iter() {
        range.push(prev_next.highest+1..pred.lowest);
        pred.lowest = prev_next.lowest;
        pred.tp = prev_next.tp;
    }

    if highest > pred.highest {
        range.push(pred.highest+1..highest+1);
        pred.highest = highest;
    }

    if lowest < pred.lowest {
        range.push(lowest..pred.lowest);
        pred.lowest = lowest;
    }

    pred.tp = min(pred.tp, tp);
    range
}

fn eventually_insert_0_b_handle_single_pred(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let pred = betas.satisfactions_sat_0.get_mut(index).unwrap();
    pred.tp = min(tp, pred.tp);
    range.push(pred.highest+1..highest+1);
    if lowest < pred.lowest {
        range.push(lowest..pred.lowest);
        pred.lowest = lowest;
    }
    pred.highest = max(pred.highest, highest);
    range
}

fn eventually_insert_0_b_handle_succ(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = betas.satisfactions_sat_0.get_mut(index).unwrap();
    if lowest < succ.lowest {
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }
    succ.tp = min(succ.tp, tp);
    ranges
}



pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    match range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp) {
        (Some(lower_ind), Some(upper_ind)) => {
            let res = process_time_eventually_0_b(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
            if let Some(range) = res.first() { betas.min_tp = min_tp(betas.min_tp, range.start); }
            res
        } _ => { vec![] }
    }
}

fn process_time_eventually_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_lower) = handle_eventually_time_0_b(betas.satisfactions_sat_0[index].tp, obs_seq, time_interval) {
            pending_updates_raw.push((index, new_lower));
        }
    }

    if pending_updates_raw.is_empty() { return vec![] }
    let (pending_updates, mut decompression_results) = compress_updates(pending_updates_raw, betas);
    if pending_updates.is_empty() { return decompression_results }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = if beta_index < off_set { 0usize } else { (beta_index as isize - off_set as isize) as usize };

        let (remove_stack, tmp_off_set, tmp_update_counter) = remove_loop(betas, adjusted_beta_index, new_lowest);
        off_set += tmp_off_set;
        update_counter += tmp_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        let new_ind = if beta_index < off_set { 0usize } else { beta_index-off_set };
        let new_beta = betas.satisfactions_sat_0.get_mut(new_ind).unwrap();

        for next_pred in remove_stack {
            results.push(next_pred.highest+1..new_beta.lowest);
            new_beta.lowest = next_pred.lowest;
            new_beta.tp = min(next_pred.tp, new_beta.tp);
        }

        if new_lowest < new_beta.lowest {
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
        }
    }

    results.append(&mut decompression_results);
    results
}

fn compress_updates(pending_updates_raw: Vec<(usize, usize)>, betas: &mut BetaSatisfaction0) -> (Vec<(usize, usize)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_0b(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indices, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indices.start < off_set_decompressed as usize {0} else {indices.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indices.start..indices.end {
                remove_stack.push(betas.satisfactions_sat_0.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.satisfactions_sat_0.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                succ.tp = first.tp;
                let lowest = first.lowest;
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest+1..sat.lowest);
                    first.tp = sat.tp;
                    first.highest = sat.highest;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest+1..succ.lowest);
                succ.lowest = lowest;

            }

            pending_updates.push((final_ind, new_highest));
        } else {
            if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                let new_index = if off_set_decompressed == 0 { index } else {
                    if index < off_set_decompressed as usize { 0 } else { index - off_set_decompressed as usize }
                };
                pending_updates.push((new_index, new_highest));
            }
        }
    }
    (pending_updates, decompression_results)
}

fn handle_eventually_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts, Future) {
                Literal(a) | Interval(a, _) => { Some(a) }
                InfinityIntervalsReturn::Empty => { None }
            }
        }
        Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
                    Literal(a) | Interval(a, _) => { Some(a) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            } else { None }
        } _ => { None }
    }
}

fn remove_loop(betas: &mut BetaSatisfaction0, pred_index: usize, lowest: usize) -> (Vec<FutureSat0>, usize, usize) {
    let mut update_counter = 0usize;
    let mut offset = 0usize;
    let mut remove_stack = Vec::new();
    if pred_index == 0 {return (vec![], 0, 1)}
    let mut index = pred_index - 1;
    loop {
        if let Some(pred_next) = betas.satisfactions_sat_0.get(index) {
            let overlap = lowest <= pred_next.highest || pred_next.highest + 1 == lowest;
            let lower = lowest < pred_next.lowest;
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