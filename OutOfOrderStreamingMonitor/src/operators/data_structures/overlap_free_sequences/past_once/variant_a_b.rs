use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfactionA, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{find_index_sat_a, find_neighbours_a_b, range_a_b};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::collect_compressed_intervals_ab;
use crate::operators::data_structures::types::CompressedUpdateVariantab::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![]; }
    let (start, end, init) = process_data_once_a_b(tp, time_interval, obs_seq);
    once_insert_a_b(betas, tp, start, end, init)
}

fn process_data_once_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> (usize, usize, bool) {
    let res = match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                Literal(b) => { Some(b..b) } Interval(a, b) => { Some(a..b) } _ => { None }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
                Literal(b) => { Some(b..b) } Interval(a, b) => { Some(a..b) } _ => { None }
            }
        } _ => { None }
    };
    if let Some(range) = res { (range.start, range.end, true) } else { (0, 0, false) }
}

fn once_insert_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //park or insert
    if !init { return park_a_b(betas, tp, lowest, highest, init) }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, highest);

    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        betas.satisfactions_sat_a.push(PastSatA::new((tp, lowest, highest, init)));
        return if init { vec![lowest..highest+1] } else { vec![] }
    }

    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours_a_b(&betas.satisfactions_sat_a, tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let beta = betas.satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        beta.highest >= lowest || beta.highest+1 == lowest
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let beta = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        highest >= beta.lowest || highest+1 >= beta.lowest
    } else { false };

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        betas.satisfactions_sat_a.insert(index, PastSatA::new((tp, lowest, highest, init)));
        if init { vec![lowest..highest+1] } else { vec![] }
    } else if pred_overlap && !succ_overlap {
        once_insert_a_b_handle_single_pred(betas, tp, highest, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        once_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap())
    } else {
        once_handle_pred_succ(betas, highest, opt_pred.unwrap(), opt_succ.unwrap())
    };
}

fn once_handle_pred_succ(betas: &mut BetaSatisfactionA, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions_sat_a.get(succ_index).unwrap().clone();
    let mut new_elem = betas.satisfactions_sat_a.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest+1..succ.lowest);

    // succ_index is shifted one left !remember
    let (remove_stack, _, _) = remove_loop(betas, pred_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest+1..next_succ.lowest);
        curr_succ.highest = next_succ.highest;
        curr_succ.highest_tp = next_succ.highest_tp;
    }

    if highest > curr_succ.highest {
        res.push(curr_succ.highest+1..highest+1);
        new_elem.highest = highest;
    } else {
        new_elem.highest = curr_succ.highest;
    };

    new_elem.highest_tp = curr_succ.highest_tp;

    if !betas.satisfactions_sat_a.is_empty() {
        if pred_index == betas.satisfactions_sat_a.len() {
            betas.satisfactions_sat_a.push(new_elem);
        } else {
            betas.satisfactions_sat_a.insert(pred_index, new_elem);
        }
    } else {
        betas.satisfactions_sat_a.insert(0, new_elem);
    }

    res
}


fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    betas.min_tp_parked = min_tp(betas.min_tp_parked, tp);
    betas.max_tp_parked = max_tp(betas.max_tp_parked, tp);
    if betas.parked.is_empty() {
        betas.parked.push(PastSatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, PastSatA::new((tp, lowest, highest, init)));
    }
    vec![]
}

fn remove_loop(betas: &mut BetaSatisfactionA, index: usize, highest: usize) -> (Vec<PastSatA>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    loop {
        if let Some(next_succ) = betas.satisfactions_sat_a.get(index) {
            let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
            let higher = highest > next_succ.highest;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn once_insert_a_b_handle_single_pred(betas: &mut BetaSatisfactionA, tp: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let pred = betas.satisfactions_sat_a.get_mut(index).unwrap();
    pred.highest_tp = max(tp, pred.highest_tp);
    let range = pred.highest+1..highest+1;
    pred.highest = max(pred.highest, highest);
    vec![range]
}

fn once_insert_a_b_handle_succ(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions_sat_a.get(index).unwrap().clone();

    if lowest < succ.lowest {
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }

    for next_succ in remove_loop(betas, index+1, highest).0 {
        ranges.push(succ.highest+1..next_succ.lowest);
        succ.highest_tp = next_succ.highest_tp;
        succ.highest = next_succ.highest;
    }

    if succ.highest < highest {
        ranges.push(succ.highest+1..highest+1);
        succ.highest = highest;
    }

    succ.lowest_tp = min(succ.lowest_tp, tp);

    betas.satisfactions_sat_a[index] = succ;
    ranges
}

fn process_unpark_once_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<(usize, Range<usize>)> {
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_a_b(betas.parked[index].highest_tp, obs_seq, time_interval) {
            pending_updates.push((betas.parked[index].highest_tp, new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        betas.parked.remove(index-offset);
        offset += 1;
    }

    if betas.parked.is_empty() {
        betas.min_tp_parked = None;
        betas.max_tp_parked = None;
    }

    pending_updates
}

pub fn update_variant_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    let (lower_sats, upper_sats) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp_parked, betas.max_tp_parked);

    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none() { return vec![] }

    if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none() {
        // no parked values
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        process_time_once_a_b(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
    } else if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_some() && upper_park.is_some() {
        let mut res = Vec::new();
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            res.append(&mut once_insert_a_b(betas, sats_tp, sats_range.start, sats_range.end, true));
        }
        res
    } else {
        let mut res = Vec::new();
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        res.append(&mut process_time_once_a_b(betas, time_interval, obs_seq, lower_ind..upper_ind+1));

        // parked values
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            res.append(&mut once_insert_a_b(betas, sats_tp, sats_range.start, sats_range.end, true));
        }
        res
    }
}


fn process_time_once_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        let sat = betas.satisfactions_sat_a[index].clone();
        if sat.lowest_tp == sat.highest_tp {
            if let Some(new_upper) = handle_once_time_a_b(betas.satisfactions_sat_a[index].highest_tp, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        } else {
            if let Some(new_upper) = handle_once_time_a_b_2(sat, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        }
    }

    if pending_updates_raw.is_empty() { return vec![] }
    betas.set_max_tp(pending_updates_raw.last().unwrap().1.end-1);
    let (pending_updates, mut decompression_results) = compressed_updates(pending_updates_raw, betas);

    if pending_updates.is_empty() { return decompression_results }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(betas, adjusted_beta_index + 1, new_highest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let new_beta = betas.satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();

        if new_lowest < new_beta.lowest {
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
        }

        if remove_stack.is_empty() { update_counter += 1; }

        for next_succ in remove_stack {
            results.push(new_beta.highest+1..next_succ.lowest);
            new_beta.highest_tp = next_succ.highest_tp;
            new_beta.highest = next_succ.highest;
        }

        if new_beta.highest < new_highest {
            results.push(new_beta.highest+1..new_highest+1);
            new_beta.highest = new_highest;
        }
    }

    results.append(&mut decompression_results);
    results
}

fn handle_once_time_a_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts, Past) {
                Literal(b) => { Some(b..b) }
                Interval(a, b) => { Some(a..b) }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(snd_lower_bound_ts, fst_upper_bound_ts, Past) {
                Literal(b) => { Some(b..b) }
                Interval(a, b) => { Some(a..b) }
                _ => None
            }
        }
        _ => None
    }
}

fn handle_once_time_a_b_2(beta: PastSatA, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    let lower_range = handle_once_time_a_b(beta.lowest_tp, obs_seq, interval);
    let upper_range = handle_once_time_a_b(beta.highest_tp, obs_seq, interval);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => { Some(i.start..j.end) },
    }
}

fn compressed_updates(pending_updates_raw: Vec<(usize, Range<usize>)>, betas: &mut BetaSatisfactionA) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.satisfactions_sat_a.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.satisfactions_sat_a.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest+1..sat.lowest);
                    first.highest_tp = sat.highest_tp;
                    first.highest = sat.highest;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest+1..succ.lowest);
                succ.lowest_tp = first.lowest_tp;
                succ.lowest = first.lowest;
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