use std::cmp::{max, min};
use std::ops::Range;
use crate::constants::dprintln;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::BetaSatisfactionA;
use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::{find_index_sat_a, find_neighbours_a_b, range_a_b};
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariantab::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{CompressedUpdateVariantab, FutureSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    }

    if !betas.timepoints.contains(&tp) {
        let tmp_sats_opt = process_data_eventually_a_b(tp, time_interval, obs_seq);
        let (start, end, init) = if let Some(range) = tmp_sats_opt {
            (range.start, range.end, true)
        } else {
            (0, 0, false)
        };

        (betas.insert_data)(betas, tp, start, end, init)
    } else {
        vec![]
    }
}

fn process_data_eventually_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Option<Range<usize>> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_negative = interval.get_raw_start() > beta_ts;

            let zero_ts_satisfied = if let Some(low_ts) = obs_seq.zero_ts() {
                !out_of_bounds_negative && (beta_ts - interval.get_raw_start() >= low_ts) } else { false };
            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_negative && (lower_bound_ts >= lowest_ts) } else { false };

            if (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative {
                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                    Literal(b) => { Some(b..b) }
                    Interval(a, b) => { Some(a..b) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            } else { None }
        }
        Interval(low_ts, up_ts) => {
            let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
            let out_of_bounds_low = interval.get_raw_end() > low_ts;
            let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_higher = interval.get_raw_start() > up_ts;
            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

            let zero_ts_satisfied = if let Some(lowest_ts) = obs_seq.zero_ts() {
                if !out_of_bounds_low { low_ts - interval.get_raw_end() >= lowest_ts } else { false }
            } else { false };

            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_low && (lower >= lowest_ts) } else { false };

            if (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative {
                match obs_seq.associated_interval_ts_exact(lower, higher) {
                    Literal(b) => { Some(b..b) }
                    Interval(a, b) => { Some(a..b) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            } else { None }
        }
        _ => { None }
    }
}

fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) {
    if betas.parked.is_empty() {
        betas.parked.push(FutureSatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, FutureSatA::new((tp, lowest, highest, init)));
    }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, tp);
}

fn eventually_insert_a_b_handle_pred(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions_sat_a.get_mut(index) {
        overlap = pred.highest >= lowest || pred.highest+1 == lowest;
        pred.highest_tp = max(tp, pred.highest_tp);

        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, pred.highest_tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions_sat_a.len() && is_succ {
        betas.satisfactions_sat_a.remove(index+1);
    }

    range
}

fn eventually_insert_a_b_handle_succ(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions_sat_a.len();
    let mut succ = betas.satisfactions_sat_a.get(index).unwrap().clone();
    if highest > succ.highest {
        let has_next = index <= beta_length-1;
        let initial_range = lowest..succ.lowest;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions_sat_a.get(i) {
                    let overlap = next_succ.init && (highest >= next_succ.lowest || highest+1 == next_succ.lowest);
                    let higher = highest > next_succ.highest;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions_sat_a.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.satisfactions_sat_a.remove(i));
                    }
                } else {
                    break
                }
            }

            succ.lowest_tp = min(succ.lowest_tp, tp);
            succ.lowest = lowest;
            let mut right_bound = succ.highest.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                let gap_range = succ.highest+1..elem.lowest;
                ranges.push(gap_range);

                succ.highest_tp = elem.highest_tp;
                succ.highest = elem.highest;
                right_bound = elem.highest;
            }

            if right_bound <= highest {
                let end_range = right_bound+1..highest+1;
                ranges.push(end_range);
                succ.highest = max(succ.highest, highest);
            }
        } else {
            // add end range
            succ.lowest = lowest;
            succ.lowest_tp = min(succ.lowest_tp, tp);
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        // initial range
        ranges.push(lowest..succ.lowest);
        succ.lowest_tp = min(succ.lowest_tp, tp);
        succ.lowest = min(succ.lowest, lowest);
    }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, succ.highest_tp);
    betas.satisfactions_sat_a[index] = succ;
    ranges
}

pub fn eventually_insert_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //park or insert
    if !init {
        park_a_b(betas, tp, lowest, highest, init);
        return vec![]
    }

    if betas.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.push(FutureSatA::new((tp, lowest, highest, init)));
        return if init {
            vec![lowest..highest+1]
        } else {
            vec![]
        }
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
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
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.insert(index, FutureSatA::new((tp, lowest, highest, init)));
        if init {
            vec![lowest..highest+1]
        } else {
            vec![]
        }
    } else if pred_overlap && !succ_overlap {
        vec![eventually_insert_a_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false)]
    } else if !pred_overlap && succ_overlap {
        eventually_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap())
    } else {
        let mut res = eventually_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred
        let sat = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();

        if let Some(pred) = betas.satisfactions_sat_a.get(opt_pred.unwrap()) {
            let mut tmp_res = res.clone();
            for r in tmp_res.iter_mut() {
                if r.start <= pred.highest {
                    r.start = pred.highest+1;
                }
            }
            res = tmp_res;
        }

        eventually_insert_a_b_handle_pred(betas, sat.highest_tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
        res
    };
}

fn process_unpark_eventually_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<(usize, Range<usize>)> {
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_eventually_time_a_b(betas.parked[index].highest_tp, obs_seq, time_interval) {
            pending_updates.push((betas.parked[index].highest_tp, new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        betas.parked.remove(index-offset);
        offset += 1;
    }

    pending_updates
}

pub fn update_variant_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    let (lower_sats, upper_sats) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp, betas.max_tp);

    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none() {
        return vec![]
    } else if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none() {
        // no parked values
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
    } else if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_some() && upper_park.is_some() {
        let mut res = Vec::new();
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_eventually_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    } else {
        let mut res = Vec::new();
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        let mut x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        res.append(&mut x);

        // parked values
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_eventually_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    }
}

pub fn process_time_eventually_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();

    for index in range {
        let sat = betas.satisfactions_sat_a[index].clone();
        if sat.lowest_tp == sat.highest_tp {
            if let Some(new_upper) = handle_eventually_time_a_b(betas.satisfactions_sat_a[index].highest_tp, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        } else {
            if let Some(new_upper) = handle_eventually_time_a_b_2(sat, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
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

    if pending_updates.is_empty() {
        return decompression_results
    }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;
    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        let mut new_beta = betas.satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();
        let mut beta_update = false;

        if adjusted_beta_index == 0 {
            if new_highest > new_beta.highest {
                results.push(new_beta.highest+1..new_highest+1);
                new_beta.highest = new_highest;
            }

            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;

            beta_update = true;
            update_counter += 1;
        } else {
            if let Some(pred) = betas.satisfactions_sat_a.get_mut(adjusted_beta_index-1) {
                let overlap = new_lowest <= pred.highest || pred.highest+1 == new_lowest;
                if !overlap {
                    if new_highest > new_beta.highest {
                        results.push(new_beta.highest+1..new_highest+1);
                        new_beta.highest = new_highest;
                    }

                    results.push(new_lowest..new_beta.lowest);
                    new_beta.lowest = new_lowest;

                    beta_update = true;
                    update_counter += 1;
                } else {
                    results.push(pred.highest+1..new_beta.lowest);
                    pred.lowest = new_lowest;

                    if new_lowest < pred.lowest {
                        results.push(new_lowest..pred.lowest);
                    }

                    if new_highest > new_beta.highest {
                        results.push(new_beta.highest+1..new_highest+1);
                        pred.highest = new_highest;
                    }

                    remove = true;
                    off_set += 1;
                    if let Some((_, next_lowest)) = pending_updates.get(update_counter + 1) {
                        if next_lowest.start > pred.lowest {
                            update_counter += 1;
                        } else {
                            update_counter += 2;
                        }
                    } else {
                        update_counter += 2;
                    }
                }
            } else {
                results.push(new_lowest..new_beta.lowest);
                results.push(new_beta.highest+1..new_highest+1);
                new_beta.lowest = min(new_beta.lowest, new_lowest);
                new_beta.highest = new_highest;
                beta_update = true;
                update_counter += 1;
            }
        }

        if beta_update {
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            betas.satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions_sat_a.remove(adjusted_beta_index);
            remove = false;
        }
    }

    results.append(&mut decompression_results);
    results
}

fn handle_eventually_time_a_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = if beta_ts >= interval.get_raw_end() { beta_ts - interval.get_raw_end() } else { 0 };
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
            let out_of_bounds_negative = interval.get_raw_start() > beta_ts;

            let zero_ts_satisfied = if let Some(low_ts) = obs_seq.zero_ts() {
                !out_of_bounds_negative && (beta_ts - interval.get_raw_start() >= low_ts) } else { false };
            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_negative && (lower_bound_ts >= lowest_ts) } else { false };

            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;

            if lowest_satisfied {
                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                    Literal(a) => Some(a..a),
                    Interval(a, b) => Some(a..b),
                    _ => {None}
                }
            } else { None }
        }
        Interval(low_ts, up_ts) => {
            let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
            let out_of_bounds_low = interval.get_raw_end() > low_ts;
            let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_higher = interval.get_raw_start() > up_ts;
            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

            let zero_ts_satisfied = if let Some(lowest_ts) = obs_seq.zero_ts() {
                if !out_of_bounds_low { low_ts - interval.get_raw_end() >= lowest_ts } else { false }
            } else { false };
            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_low && (lower >= lowest_ts) } else { false };

            if (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative {
                match obs_seq.associated_interval_ts_exact(lower, higher) {
                    Literal(a) => Some(a..a),
                    Interval(a, b) => Some(a..b),
                    _ => { None }
                }
            } else { None }
        }
        _ => { None }
    }
}

fn handle_eventually_time_a_b_2(beta: FutureSatA, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    let lower_range = handle_eventually_time_a_b(beta.lowest_tp, obs_seq, interval);
    let upper_range = handle_eventually_time_a_b(beta.highest_tp, obs_seq, interval);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => { Some(i.start..j.end) },
    }
}

pub fn is_relevant_a_b(_beta: &mut BetaSatisfactionA, _tp: usize) -> bool { true }

fn collect_compressed_intervals(input: Vec<(usize, Range<usize>)>) -> Vec<CompressedUpdateVariantab> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_start = input[0].1.start;
    let mut current_end = input[0].1.end;

    for (start, val_range) in input.iter().skip(1) {
        if current_end >= val_range.start {
            //println!("    1");
            // If the second value is equal, add the start value to the current segment
            current_segment.push(*start);
            current_start = min(current_start, val_range.start);
            current_end = val_range.end;
        } else {
            compressed.push((current_segment, current_start..current_end));
            // Start a new segment
            current_segment = vec![*start];
            current_start = val_range.start;
            current_end = val_range.end;
        }
    }
    // Push the last segment into the result
    compressed.push((current_segment, current_start..current_end));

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