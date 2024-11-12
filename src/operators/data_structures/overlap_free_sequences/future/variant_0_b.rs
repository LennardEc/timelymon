use std::cmp::{max, min};
use std::ops::Range;
use crate::constants::dprintln;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::{find_neighbours, range_0_b};
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};
use crate::operators::data_structures::overlap_free_sequences::types::{CompressedUpdateVariant0b, FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction0, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end)
    } else {
        vec![]
    }
}

fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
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
                    Literal(b) => { b..tp }
                    Interval(a, _b) => { a..tp }
                    InfinityIntervalsReturn::Empty => { tp..tp }
                }
            } else { tp..tp }
        }
        Interval(low_ts, up_ts) => {
            let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
            let out_of_bounds_low = interval.get_raw_end() > low_ts;
            let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_higher = interval.get_raw_start() > up_ts;
            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

            let zero_ts_satisfied = if let Some(lowest_ts) = obs_seq.zero_ts() {
                !out_of_bounds_low && (low_ts - interval.get_raw_end() >= lowest_ts) } else { false };
            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_low && (lower >= lowest_ts) } else { false };

            if (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative {
                match obs_seq.associated_interval_ts_exact(lower, higher) {
                    Literal(b) => { b..tp }
                    Interval(_a, b) => { b..tp }
                    InfinityIntervalsReturn::Empty => { tp..tp }
                }
            } else { tp..tp }
        }
        _ => { tp..tp }
    }
}

pub fn once_insert_0_b(betas: &mut BetaSatisfaction0, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
    if betas.satisfactions_sat_0.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.min_tp = Some(tp);
        betas.max_tp = Some(tp);
        betas.satisfactions_sat_0.push(FutureSat0::new((tp, lowest, highest)));
        return vec![lowest..highest+1]
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions_sat_0, tp);
    let pred_overlap = if opt_pred.is_some() {
        let highest = betas.satisfactions_sat_0.get(opt_pred.unwrap()).unwrap().highest;
        highest >= lowest || highest+1 == lowest
    } else { false };

    let succ_overlap = if opt_succ.is_some() {
        let lowest = betas.satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest;
        highest >= lowest || highest+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if opt_succ.is_some() {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_0.insert(index, FutureSat0::new((tp, lowest, highest)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        vec![once_insert_0_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false)]
    } else if !pred_overlap && succ_overlap {
        //println!("Insert 4");
        once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap())
    } else {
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
        //println!("  Case 1");
        let has_next = index <= beta_length-1;
        let initial_range = tp..succ.lowest;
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

            succ.lowest = lowest;
            let mut right_bound = succ.highest.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                let gap_range = succ.highest+1..elem.lowest;
                ranges.push(gap_range);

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
            // add end range
            succ.lowest = tp;
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("  Case 2");
        if lowest < succ.lowest {
            ranges.push(tp..succ.lowest);
            succ.lowest = lowest;
        }
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.satisfactions_sat_0[index] = succ;
    ranges
}




pub fn update_variant_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    dprintln(format!("Update {:?}", range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp)));
    dprintln(format!("  Sats {:?}", betas.satisfactions_sat_0));
    match range_0_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_0, betas.min_tp, betas.max_tp) {
        (Some(lower_ind), Some(upper_ind)) => {
            (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
        }
        _ => { vec![] }
    }
}

pub fn process_time_once_0_b(betas: &mut BetaSatisfaction0, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_lower) = handle_once_time_0_b(betas.satisfactions_sat_0[index].tp, obs_seq, time_interval) {
            pending_updates_raw.push((index, new_lower));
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

    if pending_updates.is_empty() {
        return decompression_results
    }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();
    let mut remove = false;
    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };
        let mut new_beta = betas.satisfactions_sat_0.get(adjusted_beta_index).unwrap().clone();

        let mut beta_update = false;
        if adjusted_beta_index == 0 {
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
            beta_update = true;
        } else {
            if let Some(pred) = betas.satisfactions_sat_0.get_mut(adjusted_beta_index - 1) {
                let overlap = new_lowest <= pred.highest || pred.highest+1 == new_lowest;
                if !overlap {
                    // case 1 no overlap output data adjust new_highest
                    results.push(new_lowest..new_beta.lowest);
                    new_beta.lowest = new_lowest;
                    beta_update = true;
                    update_counter += 1;
                } else {
                    results.push(pred.highest+1..new_beta.lowest);
                    pred.lowest = new_lowest;

                    if new_lowest < pred.lowest {
                        results.push(new_lowest..pred.lowest);
                        pred.lowest = new_lowest;
                    }

                    remove = true;
                    off_set += 1;
                    if let Some((_, next_lowest)) = pending_updates.get(update_counter + 1) {
                        if *next_lowest > pred.lowest {
                            update_counter += 1;
                        } else {
                            update_counter += 2;
                        }
                    } else {
                        update_counter += 2;
                    }
                }
            } else {
                //println!("    No succ");
                results.push(new_lowest..new_beta.highest+1);
                new_beta.lowest = new_lowest;
                beta_update = true;
                update_counter += 1;
            }
        }

        if beta_update {
            betas.min_tp = min_tp(betas.max_tp, min(new_beta.lowest, new_lowest));
            betas.satisfactions_sat_0[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions_sat_0.remove(adjusted_beta_index);
            remove = false;
        }
    }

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
                    Literal(a) | Interval(a, _) => Some(a),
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

            let zero_ts_satisfied = if let Some(low_ts) = obs_seq.zero_ts() {
                !out_of_bounds_negative && (low_ts - interval.get_raw_start() >= low_ts) } else { false };
            let lowest_ts_satisfied = if let Some(lowest_ts) = obs_seq.lowest_ts() {
                !out_of_bounds_negative && (lower >= lowest_ts) } else { false };

            if (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative {
                match obs_seq.associated_interval_ts_inexact(lower, higher) {
                    Literal(a) | Interval(a, _) => Some(a),
                    _ => { None }
                }
            } else { None }
        }
        _ => { None }
    }
}


#[cfg(test)]
mod test {
    use std::collections::BTreeSet;
    use std::ops::{Range};
    use itertools::Itertools;
    use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::{BetaSatisfaction0};
    use crate::operators::data_structures::overlap_free_sequences::future::shared_functionalities::{find_neighbours, range_0_b};
    use crate::operators::data_structures::overlap_free_sequences::future::variant_0_b::{insert_variant_0_b, once_insert_0_b, process_time_once_0_b, update_variant_0_b};
    use crate::operators::data_structures::overlap_free_sequences::future::variant_0_inf::is_relevant_0_inf;
    use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
    use crate::timeunits::TimeInterval;
    use crate::TS::{FINITE};

    fn init_overlap_free_past0(interval: TimeInterval) -> BetaSatisfaction0 {
        let fn_insert_variant = insert_variant_0_b;
        let fn_time_process = process_time_once_0_b;
        let fn_update_variant = update_variant_0_b;
        let fn_insert = once_insert_0_b;
        let fn_relevant = is_relevant_0_inf;

        BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            relevant: fn_relevant,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None
        }
    }

    #[test]
    fn test_find_neighbours() {
        let v = Vec::from([FutureSat0::new((0, 0, 0)), FutureSat0::new((2, 2, 2))]);
        assert_eq!((Some(0), Some(1)), find_neighbours(&v, 1));
        assert_eq!((Some(1), None), find_neighbours(&v, 3));

        let v = Vec::from([FutureSat0::new((0, 0, 0)), FutureSat0::new((2, 2, 2)), FutureSat0::new((5, 5, 5))]);
        assert_eq!((Some(1), Some(2)), find_neighbours(&v, 3));
        assert_eq!((Some(2), None), find_neighbours(&v, 6));

        let v = Vec::from([FutureSat0::new((2, 2, 2)), FutureSat0::new((5, 5, 5))]);
        assert_eq!((None, Some(0)), find_neighbours(&v, 1));
        assert_eq!((None, Some(0)), find_neighbours(&v, 0));
    }

    #[test]
    fn test_find_range() {
        let v = Vec::from([FutureSat0::new((0, 0, 0)), FutureSat0::new((2, 2, 2))]);
        assert_eq!((Some(0), Some(0)), range_0_b(0, 1, &v, Some(0), Some(2)));
        assert_eq!((Some(1), Some(1)), range_0_b(2, 3, &v, Some(0), Some(2)));

        let v = Vec::from([FutureSat0::new((0, 0, 0)), FutureSat0::new((2, 2, 2)), FutureSat0::new((5, 5, 5))]);
        assert_eq!((Some(1), Some(1)), range_0_b(2, 3, &v, Some(0), Some(5)));
        assert_eq!((Some(1), Some(2)), range_0_b(2, 6, &v, Some(0), Some(5)));
        assert_eq!((None, None), range_0_b(6, 7, &v, Some(0), Some(5)));

        let v = Vec::from([FutureSat0::new((2, 2, 2)), FutureSat0::new((5, 5, 5))]);
        assert_eq!((None, None), range_0_b(1, 1, &v, Some(2), Some(5)));
        assert_eq!((None, None), range_0_b(0, 1, &v, Some(2), Some(5)));

        let v = vec![FutureSat0::new((0, 0, 0)), FutureSat0::new((3, 3, 3)), FutureSat0::new((6, 6, 6)), ];
        assert_eq!((Some(0), Some(0)), range_0_b(0, 1, &v, Some(0), Some(6)));
        assert_eq!((Some(1), Some(1)), range_0_b(3, 4, &v, Some(0), Some(6)));
    }

    #[test]
    fn property_1_insert_0_b() {
        let data = vec![
            FutureSat0::new((0, 0, 2)),
            FutureSat0::new((1, 1, 1)),
            FutureSat0::new((2, 2, 4)),
            FutureSat0::new((3, 3, 3)),
        ];

        let expected_state = vec![FutureSat0::new((3, 0, 4))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past0(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_0);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest);
                println!("State after insert:  {:?}", betas.satisfactions_sat_0);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_0_b() {
        let data = vec![
            FutureSat0::new((0, 0, 8)),
            FutureSat0::new((2, 2, 4)),
            FutureSat0::new((3, 3, 3)),
        ];

        let expected_state = vec![FutureSat0::new((3, 0, 10))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past0(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                //println!("State before insert: {:?}", betas.satisfactions_sat_0);
                //println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest);
                //println!("State after insert:  {:?}", betas.satisfactions_sat_0);
                //println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_0_b() {
        let data = vec![
            FutureSat0::new((0, 0, 1)),
            FutureSat0::new((2, 2, 4)),
            FutureSat0::new((3, 3, 3)),

            FutureSat0::new((6, 6, 7)),
            FutureSat0::new((7, 7, 9))
        ];

        let expected_state = vec![FutureSat0::new((3, 0, 4)), FutureSat0::new((7, 6, 9))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past0(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_0);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest);
                println!("State after insert:  {:?}", betas.satisfactions_sat_0);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    fn materialize_range(ranges: Vec<Range<usize>>) -> Vec<usize> {
        let mut res = Vec::new();
        for ran in ranges {
            for r in ran {
                res.push(r);
            }
        }
        res
    }

    fn process_res(res: &mut Vec<usize>) -> Vec<usize> {
        res.sort();
        res.clone()
    }

    fn flatten(input: Vec<Range<usize>>, res: &mut Vec<usize>) {
        for r in input {
            for i in r {
                res.push(i);
            }
        }
    }
}