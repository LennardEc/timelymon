use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfactionA;
use crate::operators::data_structures::overlap_free_sequences::past::shared_functionalities::{find_index_sat_a, find_neighbours_a_b, range_a_b};
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariantab::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{CompressedUpdateVariantab, SatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(betas: &mut BetaSatisfactionA, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        let tmp_sats_opt = process_data_once_a_b(tp, time_interval, obs_seq);
        // pass result to insertion
        let (start, end, init) = if let Some(range) = tmp_sats_opt {
            (range.start, range.end, true)
        } else {
            (0, 0, false)
        };

        //println!(" Obseq: {:?}", obs_seq.observations);
        /*println!("  {:?}", (start, end , init));

        println!("   Before {:?}", betas.satisfactions_sat_a);
        println!("          {:?}", betas.parked);*/
        //calls once_insert_a_b
        let x = (betas.insert_data)(betas, tp, start, end, init);
        /*println!("   After {:?}", betas.satisfactions_sat_a);
        println!("          {:?}", betas.parked);*/
        x
    } else {
        vec![]
    }
}

pub fn update_variant_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    let (lower_sats, upper_sats) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp, betas.max_tp);
    //println!(" sats low {:?} up {:?}", lower_sats, upper_sats);
    //println!(" park low {:?} up {:?}", lower_park, upper_park);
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
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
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
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    }
}

fn park_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) {
    if betas.parked.is_empty() {
        betas.parked.push(SatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat_a(&betas.parked, tp).unwrap();
        betas.parked.insert(index, SatA::new((tp, lowest, highest, init)));
    }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, tp);
}

fn once_insert_a_b_handle_pred(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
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
        //println!("   Pred {:?}", pred);
    }

    if overlap && index+1 < betas.satisfactions_sat_a.len() && is_succ {
        betas.satisfactions_sat_a.remove(index+1);
    }

    range
}

fn once_insert_a_b_handle_succ(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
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
    //println!("   Succ {:?}", succ);
    betas.satisfactions_sat_a[index] = succ;
    ranges
}

pub fn once_insert_a_b(betas: &mut BetaSatisfactionA, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("   Before {:?}", betas.satisfactions_sat_a);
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
        betas.satisfactions_sat_a.push(SatA::new((tp, lowest, highest, init)));
        //println!("   After {:?}", betas.satisfactions_sat_a);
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
        betas.satisfactions_sat_a.insert(index, SatA::new((tp, lowest, highest, init)));
        //println!("   After {:?}", betas.satisfactions_sat_a);
        if init {
            vec![lowest..highest+1]
        } else {
            vec![]
        }
    } else if pred_overlap && !succ_overlap {
        //println!("   case 2");
        let res = once_insert_a_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false);
        //println!("   After {:?}", betas.satisfactions_sat_a);
        vec![res]
    } else if !pred_overlap && succ_overlap {
        //println!("   case 3");
        let x = once_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        //println!("   After {:?}", betas.satisfactions_sat_a);
        x
    } else {
        //println!("   case 4");
        let mut res = once_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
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

        once_insert_a_b_handle_pred(betas, sat.highest_tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
        //println!("   After {:?}", betas.satisfactions_sat_a);
        res
    };
}

fn process_data_once_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) ->  Option<Range<usize>> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => { Some(b..b) }
                Interval(a, b) => { Some(a..b) }
                _ => { None }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => { Some(b..b) }
                Interval(a, b) => { Some(a..b) }
                _ => { None }
            }
        }
        _ => { None }
    }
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

    pending_updates
}

pub fn process_time_once_a_b(betas: &mut BetaSatisfactionA, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  Before\n  Sats: {:?}\n  Park: {:?}", betas.satisfactions_sat_a, betas.parked);
    let mut pending_updates_raw = Vec::new();

    //println!("Index {:?}", range);
    for index in range {
        //println!(" Try updates");
        let sat = betas.satisfactions_sat_a[index].clone();
        if sat.lowest_tp == sat.highest_tp {
            //println!("  Same");
            if let Some(new_upper) = handle_once_time_a_b(betas.satisfactions_sat_a[index].highest_tp, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        } else {
            //println!("   Diff");
            if let Some(new_upper) = handle_once_time_a_b_2(sat, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        }
    }
    //println!("  Pending raw: {:?}", pending_updates_raw);
    if pending_updates_raw.is_empty() {
        return vec![]
    }

    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    //println!(" Before decompression updates\n    {:?}", pending_updates_decompress);
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.satisfactions_sat_a.remove(final_ind));
                off_set_decompressed += 1;
            }

            //println!("  Remove stack\n    {:?}", remove_stack);
            //let index_adjusted_raw = (indicies.end as isize - off_set_decompressed);
            //let index_adjusted = if index_adjusted_raw < 0 { 0usize } else { index_adjusted_raw as usize };
            if let Some(succ) = betas.satisfactions_sat_a.get_mut(final_ind) {
                //println!("   Before Succ {:?}", succ);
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
                //println!("   After Succ {:?}", succ);
            }

            //println!("    new highest {:?}", new_highest);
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

    //println!("  Compressed Pending updates: {:?}", pending_updates);
    if pending_updates.is_empty() {
        return decompression_results
    }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;
    //let mut remove_stack = Vec::new();
    while number_of_updates >= update_counter {
        //println!("   Loop\n    before {:?}", betas.satisfactions_sat_a);
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        let mut new_beta = betas.satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();
        //println!("   Beta {:?}", new_beta);
        //println!("     index {adjusted_beta_index}  low {new_lowest}  up {new_highest}");

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = betas.satisfactions_sat_a.get_mut(adjusted_beta_index+1) {
            //println!("    succ {:?}", succ.clone());
            let overlap = new_highest >= succ.lowest || new_highest+1 == succ.lowest;
            if !overlap {
                //println!("     1");
                // case 1 no overlap output data adjust new_highest
                results.push(new_beta.highest+1..new_highest+1);

                if new_lowest < new_beta.lowest {
                    results.push(new_lowest..new_beta.lowest);
                }

                new_beta.lowest = min(new_lowest, new_beta.lowest);
                new_beta.highest = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                //println!("     2");
                // case 2 overlap with next in betas.satisfactions[beta_index+1]
                results.push(new_beta.highest+1..succ.lowest);

                if new_lowest < new_beta.lowest {
                    results.push(new_lowest..new_beta.lowest);
                }

                if new_highest > succ.highest {
                    results.push(succ.highest+1..new_highest+1);
                    succ.highest = new_highest;
                }

                succ.lowest = min(new_lowest, new_beta.lowest);
                succ.lowest_tp = new_beta.lowest_tp;
                remove = true;
                off_set += 1;
                if let Some((_, next_highest)) = pending_updates.get(update_counter+1) {
                    if next_highest.end > succ.highest {
                        update_counter += 1;
                    } else {
                        update_counter += 2;
                    }
                } else {
                    update_counter += 2;
                }
            }
        } else {
            //println!("     3");
            //println!("      new {new_lowest}   new_beta {:?}", new_beta.lowest);
            results.push(new_lowest..new_beta.lowest);
            results.push(new_beta.highest+1..new_highest+1);
            new_beta.lowest = min(new_beta.lowest, new_lowest);
            new_beta.highest = new_highest;
            beta_update = true;
            update_counter += 1;
        }

        if beta_update {
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            //println!("   New Beta {:?}", beta);
            betas.satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions_sat_a.remove(adjusted_beta_index);
            //println!("REMOVED");
            remove = false;
        }

        //println!("   Loop\n    after {:?}", betas.satisfactions_sat_a);
        //println!("-----------------------");
    }

    //println!("  After\n  Sats: {:?}\n  Park: {:?}", betas.satisfactions_sat_a, betas.parked);
    results.append(&mut decompression_results);
    results
}

fn handle_once_time_a_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => {
                    Some(b..b)
                }
                Interval(a, b) => {
                    Some(a..b)
                }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => {
                    Some(b..b)
                }
                Interval(a, b) => {
                    Some(a..b)
                }
                _ => None
            }
        }
        _ => None
    }
}

fn handle_once_time_a_b_2(beta: SatA, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<Range<usize>> {
    let lower_range = handle_once_time_a_b(beta.lowest_tp, obs_seq, interval);
    let upper_range = handle_once_time_a_b(beta.highest_tp, obs_seq, interval);
    //println!("     lower {:?}", lower_range);
    //println!("     upper {:?}", upper_range);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => { Some(i.start..j.end) },
    }

    /*match (lower_range.clone(), upper_range.clone()) {
        (None, None) => {
            println!("      update 1");
            None
        },
        (Some(_), None) => {println!("      update 2");lower_range},
        (None, Some(_)) => {println!("      update 3");upper_range},
        (Some(i), Some(j)) => { println!("      update 4");Some(i.start..j.end) },
    }*/
}

pub fn is_relevant_a_b(_beta: &mut BetaSatisfactionA, _tp: usize) -> bool {
    true
}

fn collect_compressed_intervals(input: Vec<(usize, Range<usize>)>) -> Vec<CompressedUpdateVariantab> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_start = input[0].1.start;
    let mut current_end = input[0].1.end;

    //println!("Init:\n segment {:?}\n start {:?}\n end {:?}", current_segment, current_start, current_end);

    for (start, val_range) in input.iter().skip(1) {
        //println!("   curr {:?} >= {:?}  <==> {:?}", current_end, val_range, current_end >= val_range.start);
        if current_end >= val_range.start {
            //println!("    1");
            // If the second value is equal, add the start value to the current segment
            current_segment.push(*start);
            current_start = min(current_start, val_range.start);
            current_end = val_range.end;
        } else {
            //println!("    2");
            // Push the collected segment and the current_end to the result
            //println!("   curr {:?} > {:?}", current_end, val_range.end);
            //let new_high = if current_end > val_range.end { current_end } else { val_range.end };
            //println!("  Push segment {:?}", (current_segment.clone(), current_start..current_end));
            compressed.push((current_segment, current_start..current_end));
            // Start a new segment
            current_segment = vec![*start];
            current_start = val_range.start;
            current_end = val_range.end;

            //println!("   New Segment {:?}", (current_segment.clone(), current_start..current_end));
        }
    }
    // Push the last segment into the result
    //println!("  Final segment {:?}", (current_segment.clone(), current_start..current_end));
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

#[cfg(test)]
mod test {
    use crate::operators::data_structures::overlap_free_sequences::past::variant_a_b::collect_compressed_intervals;
    use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariantab::{Compressed, Uncompressed};

    #[test]
    fn empty() {
        let empty = vec![];
        let res = collect_compressed_intervals(empty);
        assert_eq!(res, vec![]);

    }

    #[test]
    fn uncompressed() {
        let val = vec![(0, 0..10), (1, 11..12), (2, 13..15)];
        let res = collect_compressed_intervals(val);
        assert_eq!(res, vec![Uncompressed(0, 0..10),
                             Uncompressed(1, 11..12),
                             Uncompressed(2, 13..15)]);
    }

    #[test]
    fn compressed() {
        let val = vec![(0, 0..10), (1, 10..12), (2, 13..15)];
        let res = collect_compressed_intervals(val);
        assert_eq!(res, vec![Compressed(0..1, 0..12), Uncompressed(2, 13..15)]);
    }

    #[test]
    fn compressed1() {
        let val = vec![(0, 7..13), (1, 13..19)];
        let res = collect_compressed_intervals(val);
        assert_eq!(res, vec![Compressed(0..1, 7..19)]);
    }

    #[test]
    fn compressed2() {
        let val = vec![(0, 7..13), (1, 14..16), (2, 15..20), (3, 24..25), (4, 27..30), (5, 30..32)];
        let res = collect_compressed_intervals(val);
        assert_eq!(res, vec![
            Uncompressed(0, 7..13), Compressed(1..2, 14..20),
            Uncompressed(3, 24..25), Compressed(4..5, 27..32)]);
    }

    #[test]
    fn compressed3() {
        let val = vec![(0, 8..10), (1, 4..49)];
        let res = collect_compressed_intervals(val);
        assert_eq!(res, vec![Compressed(0..1, 4..49)]);
    }
}