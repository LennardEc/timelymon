use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::BetaSatisfactionA;
use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::{find_index_sat_a, find_neighbours_a_b, range_a_b};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::collect_compressed_intervals;
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariantab::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if tp == 0 || betas.timepoints.contains(&tp) { return vec![]; }
    let (start, end, init) = process_data_eventually_a_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, tp);
    (betas.insert_data)(betas, tp, start, end, init)
}

fn process_data_eventually_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> (usize, usize, bool) {
    let res = match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { None } else {
                let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
                let upper_bound_ts = beta_ts - interval.get_raw_start();

                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                    Literal(a) => { Some(a..a) }
                    Interval(a, b) => { Some(a..b) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            }
        }
        Interval(low_ts, up_ts) => {
            if low_ts < interval.get_raw_start() { None } else {
                let lowest = if up_ts >= interval.get_raw_end() {up_ts - interval.get_raw_end()} else {0};
                let highest = low_ts - interval.get_raw_start();

                if lowest < highest {
                    match obs_seq.associated_interval_ts_exact(lowest, highest) {
                        Literal(b) => { Some(b..b) }
                        Interval(a, b) => { Some(a..b) }
                        InfinityIntervalsReturn::Empty => { None }
                    }
                } else { None }
            }
        }
        _ => { None }
    };

    if let Some(range) = res { (range.start, range.end, true) } else { (0, 0, false) }
}

pub fn eventually_insert_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //park or insert
    if !init { return park_a_b(betas, tp, lowest, highest, init) }
    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        betas.satisfactions_sat_a.push(FutureSatA::new((tp, lowest, highest, init)));
        return if init { vec![lowest..highest+1] } else { vec![] }
    }

    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours_a_b(&betas.satisfactions_sat_a, tp);

    let has_pred = opt_pred.is_some();
    let (pred_overlap, pred_overreached) = if has_pred {
        let pred = betas.satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        (pred.highest >= lowest || pred.highest+1 == lowest,  lowest < pred.lowest)
    } else { (false, false) };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let beta = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        highest >= beta.lowest || highest+1 >= beta.lowest
    } else { false };

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        betas.satisfactions_sat_a.insert(index, FutureSatA::new((tp, lowest, highest, init)));
        if init { vec![lowest..highest+1] } else { vec![] }
    } else if pred_overlap && !succ_overlap {
        if pred_overreached {
            eventually_insert_a_b_handle_multi_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        } else {
            eventually_insert_a_b_handle_single_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        }
    } else if !pred_overlap && succ_overlap {
        eventually_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap())
    } else {
        eventually_handle_pred_succ(betas, lowest, opt_pred.unwrap(), opt_succ.unwrap())
    };
}

fn eventually_handle_pred_succ(betas: &mut BetaSatisfactionA, lowest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let pred = betas.satisfactions_sat_a.get(pred_index).unwrap().clone();
    let mut new_elem = betas.satisfactions_sat_a.remove(succ_index);

    let mut res = Vec::new();
    res.push(pred.highest+1..new_elem.lowest);

    if pred_index == 0 {
        if lowest < pred.lowest {
            res.push(lowest..pred.lowest);
            new_elem.lowest = lowest;
        } else {
            new_elem.lowest = pred.lowest
        }
        new_elem.lowest_tp = pred.lowest_tp;
        betas.satisfactions_sat_a[pred_index] = new_elem;
    } else if pred.lowest > lowest {
        new_elem.lowest = pred.lowest;
        new_elem.lowest_tp = pred.lowest_tp;
        betas.satisfactions_sat_a[pred_index] = new_elem;
    } else {
        let (mut remove_stack, offset, _) = remove_loop(betas, pred_index, lowest);
        if remove_stack.is_empty() {
            if lowest < pred.lowest {
                res.push(lowest..pred.lowest);
                new_elem.lowest = lowest;
            } else {
                new_elem.lowest = pred.lowest
            }
            new_elem.lowest_tp = pred.lowest_tp;
            betas.satisfactions_sat_a[pred_index] = new_elem;
        } else {
            let pred =  betas.satisfactions_sat_a.get_mut(pred_index - offset).unwrap();

            for prev_next in remove_stack.iter() {
                res.push(prev_next.highest+1..pred.lowest);
                pred.lowest = prev_next.lowest;
                pred.lowest_tp = prev_next.lowest_tp;
            }

            if lowest < pred.lowest {
                res.push(lowest..pred.lowest);
                new_elem.lowest = lowest;
            }

            new_elem.lowest_tp = pred.lowest_tp;
            betas.satisfactions_sat_a[pred_index-offset] = pred.clone();
        }
    }

    res
}

fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.parked.is_empty() {
        betas.parked.push(FutureSatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, FutureSatA::new((tp, lowest, highest, init)));
    }
    vec![]
}

fn remove_loop(betas: &mut BetaSatisfactionA, pred_index: usize, lowest: usize) -> (Vec<FutureSatA>, usize, usize) {
    let mut update_counter = 0usize;
    let mut offset = 0usize;
    let mut remove_stack = Vec::new();
    let mut i = pred_index-1;
    loop {
        if let Some(pred_next) = betas.satisfactions_sat_a.get(i) {
            let overlap = lowest <= pred_next.highest || pred_next.highest + 1 == lowest;
            let lower = lowest < pred_next.lowest;
            if !overlap {
                break
            } else if overlap && !lower {
                remove_stack.push(betas.satisfactions_sat_a.remove(i));
                update_counter += 1;
                offset += 1;
                break
            } else {
                remove_stack.push(betas.satisfactions_sat_a.remove(i));
                update_counter += 1;
                offset += 1;
                if i > 0 { i -= 1 } else { break }
            }
        } else {
            break
        }
    }
    (remove_stack, offset, update_counter)
}

fn eventually_insert_a_b_handle_multi_pred(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut remove_stack = Vec::new();
    let mut offset: usize = 0;
    if index > 0 {
        let (tmp_remove_stack, tmp_offset, _) = remove_loop(betas, index, lowest);
        offset += tmp_offset;
        remove_stack = tmp_remove_stack;
    }

    if remove_stack.is_empty() {
        let pred = betas.satisfactions_sat_a.get_mut(index-offset).unwrap();
        pred.highest_tp = tp;

        if highest > pred.highest {
            range.push(pred.highest+1..highest+1);
            pred.highest = highest;
        }

        if lowest < pred.lowest {
            range.push(lowest..pred.lowest);
            pred.lowest = lowest;
        }
    } else {
        let pred =  betas.satisfactions_sat_a.get_mut(index - offset).unwrap();
        for prev_next in remove_stack.iter() {
            range.push(prev_next.highest+1..pred.lowest);
            pred.lowest = prev_next.lowest;
            pred.lowest_tp = prev_next.lowest_tp;
        }

        if highest > pred.highest {
            range.push(pred.highest+1..highest+1);
            pred.highest = highest;
        }

        if lowest < pred.lowest {
            range.push(lowest..pred.lowest);
            pred.lowest = lowest;
        }

        pred.highest_tp = tp;
        betas.satisfactions_sat_a[index-offset] = pred.clone();
    }
    range
}

fn eventually_insert_a_b_handle_single_pred(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let pred = betas.satisfactions_sat_a.get_mut(index).unwrap();
    pred.highest_tp = tp;

    if highest > pred.highest {
        range.push(pred.highest+1..highest+1);
        pred.highest = highest;
    }

    if lowest < pred.lowest {
        range.push(lowest..pred.lowest);
        pred.lowest = lowest;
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
                    let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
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

    betas.satisfactions_sat_a[index] = succ;
    ranges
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

    if pending_updates_raw.is_empty() { return vec![] }

    //println!("Before Betas {:?}\n Raw updates {:?}", betas.satisfactions_sat_a, pending_updates_raw);

    let (pending_updates, mut decompression_results) = compressed_updates(pending_updates_raw, betas);

    if pending_updates.is_empty() { return decompression_results }
    //println!(" Pending Updates {:?}\n results {:?}", pending_updates, decompression_results);

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        if adjusted_beta_index == 0 {
            //println!(" Case 1");
            let new_beta = betas.satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();
            if new_lowest < new_beta.lowest {
                results.push(new_lowest..new_beta.lowest);
                new_beta.lowest = new_lowest;
            }
            if new_highest > new_beta.highest {
                results.push(new_beta.highest+1..new_highest+1);
                new_beta.highest = new_highest;
            }
            update_counter += 1;
        } else {
            let (mut remove_stack, new_offset, new_update_counter) = remove_loop(betas, adjusted_beta_index, new_lowest);
            update_counter += new_update_counter;
            off_set += new_offset as isize;

            if remove_stack.is_empty() {
                //println!(" Case 2");
                let new_beta = betas.satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();
                if new_lowest < new_beta.lowest {
                    results.push(new_lowest..new_beta.lowest);
                    new_beta.lowest = new_lowest;
                }
                if new_highest > new_beta.highest {
                    results.push(new_beta.highest+1..new_highest+1);
                    new_beta.highest = new_highest;
                }
                update_counter += 1;
            } else {
                //println!(" Case 3");
                let beta = betas.satisfactions_sat_a.get(adjusted_beta_index-off_set as usize).unwrap();
                let mut pred = remove_stack[0].clone();

                //println!(" Beta {:?}", beta);
                //println!(" Pred {:?}", pred);

                if new_highest > beta.highest {
                    results.push(beta.highest+1..new_highest+1);
                    pred.highest = new_highest;
                } else {
                    pred.highest = beta.highest;
                }

                for pred_next in remove_stack.iter().skip(1) {
                    results.push(pred_next.highest..pred.lowest);
                    pred.lowest = pred_next.lowest;
                    pred.lowest_tp = pred_next.lowest_tp;
                }

                if new_lowest < pred.lowest {
                    results.push(new_lowest..pred.lowest+1);
                    pred.lowest = new_lowest;
                }
                pred.highest_tp = beta.highest_tp;

                betas.satisfactions_sat_a[adjusted_beta_index-off_set as usize] = pred;
            }
        }
    }

    //println!("After Betas {:?}", betas.satisfactions_sat_a);
    //println!(" Res {:?}", results);

    results.append(&mut decompression_results);
    results
}

fn handle_eventually_time_a_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    return match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            if beta_ts < interval.get_raw_start() { return None }

            let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let upper_bound_ts = beta_ts - interval.get_raw_start();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(a) => { Some(a..a) }
                Interval(a, b) => { Some(a..b) }
                InfinityIntervalsReturn::Empty => { None }
            }
        }
        Interval(low_ts, up_ts) => {
            if low_ts < interval.get_raw_start() { return None }

            let lowest = if up_ts >= interval.get_raw_end() {up_ts - interval.get_raw_end()} else {0};
            let highest = low_ts - interval.get_raw_start();
            if lowest < highest {
                match obs_seq.associated_interval_ts_exact(lowest, highest) {
                    Literal(b) => { Some(b..b) }
                    Interval(a, b) => { Some(a..b) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            } else {
                None
            }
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

fn compressed_updates(pending_updates_raw: Vec<(usize, Range<usize>)>, betas: &mut BetaSatisfactionA) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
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

    (pending_updates, decompression_results)
}