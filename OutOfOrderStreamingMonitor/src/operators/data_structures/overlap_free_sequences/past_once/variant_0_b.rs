use std::cmp::max;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{find_neighbours, range_0_b};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::collect_compressed_intervals_0b;
use crate::operators::data_structures::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![]; }
    let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);
    once_insert_0_b(betas, tp, tmp_sats.start, tmp_sats.end, true)
}

fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                Literal(b) | Interval(_, b)  => { tp..b } _ => { tp..tp }
            }
        }
        Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
                Literal(b) | Interval(_, b) => { tp..b } _ => { tp..tp }
            }
        } _ => { tp..tp }
    }
}

pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    match range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp) {
        (Some(lower_ind), Some(upper_ind)) => {
            process_time_once_0_b(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
        }
        (_,_) => vec![]
    }
}

fn once_insert_0_b_handle_single_pred(betas: &mut BetaSatisfaction0, tp: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let pred = betas.satisfactions_sat_0.get_mut(index).unwrap();
    pred.tp = max(pred.tp, tp);
    let range = pred.highest+1..highest+1;
    pred.highest = max(pred.highest, highest);
    vec![range]
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction0, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions_sat_0.get(index).unwrap().clone();

    if lowest < succ.lowest {
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }

    for next_succ in remove_loop(betas, index+1, highest).0 {
        ranges.push(succ.highest+1..next_succ.lowest);
        succ.tp = next_succ.tp;
        succ.highest = next_succ.highest;
    }

    if succ.highest < highest {
        ranges.push(succ.highest+1..highest+1);
        succ.highest = highest;
    }

    betas.satisfactions_sat_0[index] = succ;
    ranges
}

fn remove_loop(betas: &mut BetaSatisfaction0, index: usize, highest: usize) -> (Vec<PastSat0>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let i = index;
    loop {
        if let Some(next_succ) = betas.satisfactions_sat_0.get(i) {
            let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
            let higher = highest > next_succ.highest;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.satisfactions_sat_0.remove(i));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions_sat_0.remove(i));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn once_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_0.is_empty() {
        // case 1 trivial insert
        betas.satisfactions_sat_0.push(PastSat0::new((tp, lowest, highest, init)));
        return vec![lowest..highest+1]
    }

    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions_sat_0, tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let highest = betas.satisfactions_sat_0.get(opt_pred.unwrap()).unwrap().highest;
        highest >= lowest || highest+1 == lowest
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = betas.satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest;
        highest >= lowest || highest+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        betas.satisfactions_sat_0.insert(index, PastSat0::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        once_insert_0_b_handle_single_pred(betas, tp, highest, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        once_insert_0_b_handle_succ(betas, lowest, highest, opt_succ.unwrap())
    } else {
       once_handle_pred_succ(betas, highest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn once_handle_pred_succ(betas: &mut BetaSatisfaction0, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions_sat_0.get(succ_index).unwrap().clone();
    let mut new_elem = betas.satisfactions_sat_0.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest+1..succ.lowest);

    // succ_index is shifted one left !remember
    let remove_succ_index = pred_index;
    // collapses successors
    let (remove_stack, _, _) = remove_loop(betas, remove_succ_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest+1..next_succ.lowest);
        curr_succ.highest = next_succ.highest;
        curr_succ.tp = next_succ.tp;
    }

    if highest > curr_succ.highest {
        res.push(curr_succ.highest+1..highest+1);
        new_elem.highest = highest;
    } else {
        new_elem.highest = curr_succ.highest;
    };

    new_elem.tp = curr_succ.tp;

    if !betas.satisfactions_sat_0.is_empty() {
        if pred_index == betas.satisfactions_sat_0.len() {
            betas.satisfactions_sat_0.push(new_elem);
        } else {
            betas.satisfactions_sat_0.insert(pred_index, new_elem);
        }
    } else {
        betas.satisfactions_sat_0.insert(0, new_elem);
    }
    res
}


fn process_time_once_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_0_b(betas.satisfactions_sat_0[index].tp, obs_seq, time_interval) {
            pending_updates_raw.push((index, new_upper));
        }
    }

    if pending_updates_raw.is_empty() { return vec![] }
    betas.set_max_tp(pending_updates_raw.last().unwrap().1);
    let (pending_updates, mut decompression_results) = compress_updates(pending_updates_raw, betas);

    if pending_updates.is_empty() { return decompression_results }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(betas, adjusted_beta_index+1, new_highest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let new_beta = betas.satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();

        if remove_stack.is_empty() { update_counter += 1 }

        for next_succ in remove_stack {
            results.push(new_beta.highest+1..next_succ.lowest);
            new_beta.tp = next_succ.tp;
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

fn compress_updates(pending_updates_raw: Vec<(usize, usize)>, betas: &mut BetaSatisfaction0) -> (Vec<(usize, usize)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_0b(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.satisfactions_sat_0.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.satisfactions_sat_0.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest+1..sat.lowest);
                    first.tp = sat.tp;
                    first.highest = sat.highest;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest+1..succ.lowest);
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

fn handle_once_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end(), Past) {
                Literal(b) | Interval(_, b) => { Some(b) }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
                Literal(b) | Interval(_, b) => { Some(b) }
                _ => None
            }
        }
        _ => None
    }
}