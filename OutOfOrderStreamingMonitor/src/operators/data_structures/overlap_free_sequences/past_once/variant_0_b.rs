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

#[inline]
fn overlaps_or_adjacent(high: usize, low: usize) -> bool { high >= low || high.wrapping_add(1) == low }

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);
    once_insert_0_b(betas, tp, tmp_sats.start, tmp_sats.end)
}

fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if let Literal(b) | Interval(_, b) = obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
            return tp..b
        }
    }
    tp..tp
}

pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    if let (Some(lower_ind), Some(upper_ind)) = range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions, betas.min_tp, betas.max_tp) {
        process_time_once_0_b(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
    } else { vec![] }
}

fn once_insert_0_b_handle_single_pred(betas: &mut BetaSatisfaction0, tp: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let pred = &mut betas.satisfactions[index];
    pred.tp = max(pred.tp, tp);
    let range = pred.highest+1..highest+1;
    pred.highest = max(pred.highest, highest);
    vec![range]
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction0, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();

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

    betas.satisfactions[index] = succ;
    ranges
}

fn remove_loop(betas: &mut BetaSatisfaction0, index: usize, highest: usize) -> (Vec<PastSat0>, usize, usize) {
    let mut end_index = index;
    for succ in betas.satisfactions.iter().skip(index) {
        if overlaps_or_adjacent(highest, succ.lowest) {
            end_index += 1;
            if highest <= succ.highest { break; }
        } else { break; }
    }

    let count = end_index - index;
    if count == 0 { return (Vec::new(), 0, 0); }
    let remove_stack: Vec<PastSat0> = betas.satisfactions.drain(index..end_index).collect();
    (remove_stack, count, count)
}

fn once_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions, tp);
    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest, lowest)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(highest, betas.satisfactions[succ_idx].lowest)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
        betas.satisfactions.insert(index, PastSat0::new((tp, lowest, highest)));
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
    let succ = betas.satisfactions.get(succ_index).unwrap().clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest+1..succ.lowest);

    // collapses successors
    let (remove_stack, _, _) = remove_loop(betas, pred_index, highest);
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

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}


fn process_time_once_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval) {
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
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(betas, adjusted_beta_index+1, new_highest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_beta = &mut betas.satisfactions[adjusted_beta_index];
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
    let mut off_set_decompressed = 0usize;
    let pending_updates_decompress = collect_compressed_intervals_0b(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = indicies.start.saturating_sub(off_set_decompressed);
            let count = indicies.end - indicies.start;
            let remove_stack: Vec<_> = betas.satisfactions.drain(final_ind..final_ind + count).collect();
            off_set_decompressed += count;

            if let Some(succ) = betas.satisfactions.get_mut(final_ind) {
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
                pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
            }
        }
    }

    (pending_updates, decompression_results)
}

fn handle_once_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(beta_tp) {
        if let Literal(b) | Interval(_, b) = obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end(), Past) {
            return Some(b)
        }
    }
    None
}