use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::{find_neighbours, range_0_b};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::collect_compressed_intervals_0b;
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        let tmp_sats = process_data_eventually_0_b(tp, time_interval, obs_seq);
        //println!("Before {:?}", betas.satisfactions_sat_0);
        //println!(" Beta {:?}", tmp_sats);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end)
    } else {
        vec![]
    }
}

fn process_data_eventually_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts) {
                Literal(a) | Interval(a, _) => { a..tp }
                InfinityIntervalsReturn::Empty => { tp..tp }
            }
        }
        Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts) {
                    Literal(a) | Interval(a, _) => { a..tp }
                    InfinityIntervalsReturn::Empty => { tp..tp }
                }
            } else { tp..tp }
        }
        _ => { tp..tp }
    }
}

pub fn eventually_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
    if betas.satisfactions_sat_0.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.satisfactions_sat_0.push(FutureSat0::new((tp, lowest, highest)));
        return vec![lowest..highest+1]
    }

    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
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
        // trivial insert no overlap
        //println!(" Case 1");
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        betas.satisfactions_sat_0.insert(index, FutureSat0::new((tp, lowest, highest)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        //println!(" Case 2");
        if pred_overreached {
            eventually_insert_0_b_handle_multi_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        } else {
            eventually_insert_0_b_handle_single_pred(betas, tp, lowest, highest, opt_pred.unwrap())
        }
    } else if !pred_overlap && succ_overlap {
        //println!(" Case 3");
        eventually_insert_0_b_handle_succ(betas, lowest, highest, opt_succ.unwrap())
    } else {
        //println!(" Case 4");
        if pred_overreached {
            println!("\n\n Before Succ {:?}\n Sats {:?}", betas.satisfactions_sat_0, (lowest, highest));
        }

        let mut res = eventually_insert_0_b_handle_succ(betas, lowest, highest, opt_succ.unwrap());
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

        if pred_overreached {
            println!("Before pred {:?}\n Sats {:?}", betas.satisfactions_sat_0, (lowest, highest));
        }

        eventually_insert_0_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap());

        if pred_overreached {
            println!("After pred {:?}", betas.satisfactions_sat_0);
            println!("Res {:?}", res);
        }
        res
    }
}

fn eventually_insert_0_b_pred_succ(betas: &mut BetaSatisfaction0, lowest: usize, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {

    // first do lower merge everything to the left

    // pred.highest..succ.lowest

    // merge all concerned by highest


    vec![]
}

fn eventually_insert_0_b_handle_multi_pred(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut remove_stack = Vec::new();
    let mut offset: usize = 0;
    //println!("Before Betas {:?}\nIndex {:?}\n Sats {:?}", betas.satisfactions_sat_0, index, (tp, lowest, highest));
    if index > 0 {
        let mut i = index-1;
        //println!("i {i}");
        loop {
            if let Some(pred_next) = betas.satisfactions_sat_0.get(i) {
                //println!("pred_next {:?}", pred_next);
                let overlap = lowest <= pred_next.highest || pred_next.highest + 1 == lowest;
                let lower = lowest < pred_next.lowest;
                //println!("  overlap {:?}  lower {:?}", overlap, lower);
                if !overlap {
                    break
                } else if overlap && !lower {
                    remove_stack.push(betas.satisfactions_sat_0.remove(i));
                    offset += 1;
                    break
                } else {
                    remove_stack.push(betas.satisfactions_sat_0.remove(i));
                    offset += 1;
                    if i > 0 { i -= 1 } else { break }
                }
            } else {
                break
            }
        }
    }

    if remove_stack.is_empty() {
        let pred = betas.satisfactions_sat_0.get_mut(index-offset).unwrap();
        pred.tp = min(tp, pred.tp);
        range.push(pred.highest+1..highest+1);

        if lowest < pred.lowest {
            range.push(lowest..pred.lowest);
            pred.lowest = lowest;
        }
        pred.highest = max(pred.highest, highest);
    } else {
        let pred =  betas.satisfactions_sat_0.get_mut(index - offset).unwrap();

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
        betas.satisfactions_sat_0[index-offset] = pred.clone();
    }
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

fn eventually_insert_0_b_handle_pred(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize, index: usize) {
    let pred = betas.satisfactions_sat_0.get_mut(index).unwrap();
    let overlap = pred.tp >= tp || pred.tp+1 == tp || pred.highest >= lowest || pred.highest+1 == lowest;
    pred.tp = min(tp, pred.tp);
    pred.highest = max(pred.highest, highest);

    if overlap && index+1 < betas.satisfactions_sat_0.len() {
        betas.satisfactions_sat_0.remove(index+1);
    }
}

fn eventually_insert_0_b_handle_succ(betas: &mut BetaSatisfaction0, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions_sat_0.len();
    let mut succ = betas.satisfactions_sat_0.get(index).unwrap().clone();
    if highest > succ.highest {
        //println!("  Case 1");
        let has_next = index <= beta_length-1;
        let initial_range = lowest..succ.lowest;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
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

                succ.tp = min(succ.tp, elem.tp);
                succ.highest = elem.highest;
                right_bound = elem.highest;
            }

            if right_bound <= highest {
                ranges.push(right_bound+1..highest+1);
                succ.highest = max(succ.highest, highest);
            }
        } else {
            // add end range
            succ.lowest = min(lowest, succ.lowest);
            ranges.push(succ.highest+1..highest+1);
            succ.highest = highest;
        }
    } else {
        //println!("  Case 2");
        if lowest < succ.lowest {
            ranges.push(lowest..succ.lowest);
            succ.lowest = lowest;
        }
    }

    succ.tp = min(succ.tp, highest);
    betas.satisfactions_sat_0[index] = succ;
    ranges
}



pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    match range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp) {
        (Some(lower_ind), Some(upper_ind)) => {
            (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
        }
        _ => { vec![] }
    }
}

pub fn process_time_eventually_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_lower) = handle_eventually_time_0_b(betas.satisfactions_sat_0[index].tp, obs_seq, time_interval) {
            pending_updates_raw.push((index, new_lower));
        }
    }

    if pending_updates_raw.is_empty() { return vec![] }
    //println!("Obs_seq {:?}", obs_seq.observations);
    //println!("Before Before {:?}\nPending {:?}", betas.satisfactions_sat_0, pending_updates_raw);

    let (pending_updates, mut decompression_results) = compress_updates(pending_updates_raw, betas);

    if pending_updates.is_empty() { return decompression_results }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    //println!("Before {:?}\nPending {:?}", betas.satisfactions_sat_0, pending_updates);

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set as isize;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        if adjusted_beta_index == 0 {
            let new_beta = betas.satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
            update_counter += 1;
        } else {
            let mut remove_stack = Vec::new();
            let mut i = adjusted_beta_index - 1;
            loop {
                if let Some(pred) = betas.satisfactions_sat_0.get(i) {
                    let overlap = new_lowest <= pred.highest || pred.highest+1 == new_lowest;
                    let lower = new_lowest < pred.lowest;
                    if !overlap {
                        break
                    } else if overlap && !lower {
                        remove_stack.push(betas.satisfactions_sat_0.remove(i));
                        update_counter += 1;
                        off_set += 1;
                        break
                    } else {
                        remove_stack.push(betas.satisfactions_sat_0.remove(i));
                        update_counter += 1;
                        off_set += 1;
                        if i > 0 { i -= 1} else { break }
                    }
                } else {
                    break
                }
            }

            if remove_stack.is_empty() {
                let new_beta = betas.satisfactions_sat_0.get_mut(adjusted_beta_index).unwrap();
                results.push(new_lowest..new_beta.lowest);
                new_beta.lowest = new_lowest;
                update_counter += 1;
            } else {
                //println!("index {:?}  offset {:?}\nBetas after remove {:?}", adjusted_beta_index, off_set, betas.satisfactions_sat_0);
                let beta = betas.satisfactions_sat_0.get(adjusted_beta_index-off_set).unwrap();
                let mut pred = remove_stack[0].clone();

                if new_lowest < pred.lowest {
                    results.push(new_lowest..pred.lowest);
                }
                pred.lowest = min(pred.lowest, new_lowest);

                for pred_next in remove_stack.iter().skip(1) {
                    results.push(pred.highest+1..pred_next.lowest);
                    pred.highest = pred_next.highest;
                    pred.tp = min(pred.tp, pred_next.tp);
                }

                results.push(pred.highest+1..beta.lowest);

                pred.highest = max(pred.highest, beta.highest);
                pred.tp = min(pred.tp, beta.tp);

                betas.satisfactions_sat_0[adjusted_beta_index-off_set] = pred;
            }
        }
    }

    //println!("After {:?}", betas.satisfactions_sat_0);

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

fn handle_eventually_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let low_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            match obs_seq.associated_interval_ts_exact(low_ts, beta_ts) {
                Literal(a) | Interval(a, _) => { Some(a) }
                InfinityIntervalsReturn::Empty => { None }
            }
        }
        Interval(low_ts, up_ts) => {
            let up_low = if up_ts >= interval.get_raw_end() { up_ts - interval.get_raw_end() } else { 0 };
            if up_low < low_ts {
                match obs_seq.associated_interval_ts_exact(up_low, up_ts) {
                    Literal(a) | Interval(a, _) => { Some(a) }
                    InfinityIntervalsReturn::Empty => { None }
                }
            } else { None }
        }
        _ => { None }
    }
}