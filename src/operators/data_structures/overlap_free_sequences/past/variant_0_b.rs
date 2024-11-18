use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::past::shared_functionalities::{find_neighbours, range_0_b};
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{CompressedUpdateVariant0b, PastSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
        //println!("Before {:?}\n@ {:?} tmp_sats {:?}", betas.satisfactions_sat_0, tp, tmp_sats);
        //println!(" Obs_seq {:?}", obs_seq.observations);
        //println!("@ {:?} tmp_sats {:?}", tp, tmp_sats);
        let x = (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, true);
        //println!("After {:?}", betas.satisfactions_sat_0);
        x
    } else {
        vec![]
    }
}

pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    let (lower, upper) = range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp);
    if lower.is_none() && upper.is_none() {
        return vec![]
    } else {
        let lower_ind = lower.unwrap();
        let upper_ind = upper.unwrap();
        (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
    }
}

fn once_insert_0_b_handle_pred(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions_sat_0.get_mut(index) {
        overlap = pred.tp >= tp || pred.tp+1 == tp || pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);
        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, pred.tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions_sat_0.len() && is_succ {
        betas.satisfactions_sat_0.remove(index+1);
    }

    range
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions_sat_0.len();
    let mut succ = betas.satisfactions_sat_0.get(index).unwrap().clone();
    if highest > succ.highest {
        let has_next = index <= beta_length-1;
        let initial_range = tp..succ.lowest;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            //println!("    .1");
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions_sat_0.get(i) {
                    let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
                    let higher = highest > next_succ.highest;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions_sat_0.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.satisfactions_sat_0.remove(i));
                    }
                } else {
                    break
                }
            }

            succ.lowest = min(lowest, succ.lowest);
            let mut right_bound = succ.highest.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                ranges.push(succ.highest+1..elem.lowest);

                succ.tp = elem.tp;
                succ.highest = elem.highest;
                right_bound = elem.highest;
            }

            if right_bound <= highest {
                let end_range = right_bound+1..highest+1;
                ranges.push(end_range);
                succ.highest = max(succ.highest, highest);
            }
        } else {
            //println!("    .2");
            // add end range
            succ.lowest = min(lowest, succ.lowest);
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("    .3");
        if lowest < succ.lowest {
            ranges.push(lowest..succ.lowest);
            succ.lowest = lowest;
        }
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.satisfactions_sat_0[index] = succ;
    ranges
}

pub fn once_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.satisfactions_sat_0.is_empty() {
        // case 1 trivial insert
        //println!("   1");
        betas.timepoints.insert(tp);
        betas.min_tp = Some(tp);
        betas.max_tp = Some(tp);
        betas.satisfactions_sat_0.push(PastSat0::new((tp, lowest, highest, init)));
        return vec![lowest..highest+1]
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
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
        //println!("   2");
        // trivial insert no overlap
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_0.insert(index, PastSat0::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        //println!("   3");
        vec![once_insert_0_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false)]
    } else if !pred_overlap && succ_overlap {
        //println!("   4");
        once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap())
    } else {
        //println!("   5");
        let mut res = once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred
        let sat = betas.satisfactions_sat_0.get(opt_succ.unwrap()).unwrap();

        if let Some(pred) = betas.satisfactions_sat_0.get(opt_pred.unwrap()) {
            let mut tmp_res = res.clone();
            for r in tmp_res.iter_mut() {
                if r.start <= pred.highest {
                    r.start = pred.highest+1;
                }
            }
            res = tmp_res;
        }

        once_insert_0_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
        res
    }
}


pub fn process_time_once_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_0_b(betas.satisfactions_sat_0[index].tp, obs_seq, time_interval) {
            pending_updates_raw.push((index, new_upper));
        }
    }

    if pending_updates_raw.is_empty() {
        return vec![]
    }

    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals(pending_updates_raw);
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

    if pending_updates.is_empty() {
        return decompression_results
    }

    //println!("Before {:?}\n Pending {:?}", betas.satisfactions_sat_0, pending_updates);

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let mut remove_stack = Vec::new();
        let i = adjusted_beta_index + 1;
        loop {
            if let Some(next_succ) = betas.satisfactions_sat_0.get(i) {
                let overlap = new_highest >= next_succ.lowest || new_highest + 1 == next_succ.lowest;
                let higher = new_highest > next_succ.highest;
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

        if remove_stack.is_empty() {
            let mut new_beta = betas.satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();
            results.push(new_beta.highest + 1..new_highest + 1);
            new_beta.highest = new_highest;
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            update_counter += 1;
        } else {
            let new_beta = betas.satisfactions_sat_0.get(adjusted_beta_index).unwrap();
            // init range
            let mut succ = remove_stack[0].clone();
            results.push(new_beta.highest+1..succ.lowest);
            succ.lowest = new_beta.lowest;

            for succ_next in remove_stack.iter().skip(1) {
                // gaps between
                results.push(succ.highest+1..succ_next.lowest);
                succ.tp = succ_next.tp;
                succ.highest = succ_next.highest;
            }

            // final overreaching
            if new_highest > succ.highest {
                results.push(succ.highest+1..new_highest+1);
                succ.highest = new_highest;
            }

            betas.satisfactions_sat_0[adjusted_beta_index] = succ;
        }
    }
    //println!("After {:?}\n  Decomp {:?}\n  Res  {:?}", betas.satisfactions_sat_0, decompression_results, results);

    results.append(&mut decompression_results);
    results
}

fn collect_compressed_intervals(input: Vec<(usize, usize)>) -> Vec<CompressedUpdateVariant0b> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_end = input[0].1;

    for &(start, end) in input.iter().skip(1) {
        if end == current_end {
            // If the second value is equal, add the start value to the current segment
            current_segment.push(start);
        } else {
            // Push the collected segment and the current_end to the result
            compressed.push((current_segment, current_end));
            // Start a new segment
            current_segment = vec![start];
            current_end = end;
        }
    }
    // Push the last segment into the result
    compressed.push((current_segment, current_end));

    let mut res = Vec::new();
    for (tps, val) in compressed {
        if tps.len() == 1 {
            res.push(Uncompressed(tps[0], val))
        } else {
            let first = *tps.first().unwrap();
            let last = *tps.last().unwrap();

            res.push(Compressed(first..last, val))
        }
    }
    res
}

fn handle_once_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) | Interval(_, b) => { Some(b) }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) | Interval(_, b) => { Some(b) }
                _ => None
            }
        }
        _ => None
    }
}

fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) | Interval(_, b)  => { tp..b }
                _ => { tp..tp }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_exact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) | Interval(_, b) => { tp..b }
                _ => { tp..tp }
            }
        }
        _ => { tp..tp }
    }
}