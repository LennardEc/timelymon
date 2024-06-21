use std::cmp::{max, min};
use std::collections::Bound::{Excluded, Included};
use std::ops::Range;
use operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{find_index_satA, find_neighbours_a_b, max_tp, min_tp, range, range_a_b};
use operators::data_structures::partial_sequence::safe_to_remove_sub;
use timeunits::TimeInterval;
use types::{Sat0, SatA};

/*fn peek_lowest_active_tp(betas: &mut BetaSatisfaction, lower: usize, higher: usize) -> Option<Vec<usize>> {
    let mut res = None;
    if let Some(lowest_active_beta) = betas.satisfactions_sat_a.get(0) {
        let lowest_tp = lowest_active_beta.tp;
        let liabilities = match (betas.min_tp, lowest_tp) {
            (Some(minimum), y) => {
                minimum < y
            },
            (_, _) => {
                false
            }
        };

        if liabilities {
            let mut vec_res = Vec::new();
            for x in betas.timepoints.range((Included(lower), Excluded(lowest_tp))) {
                vec_res.push(*x);
            }

            if !vec_res.is_empty() {
                res = Some(vec_res);
            }
        }
    }
    res
}*/

pub fn insert_variant_a_b(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    //println!("Insert");
    if !betas.timepoints.contains(&tp) {
        //println!(" Insert");
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats_opt = process_data_once_a_b(tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats_opt);
        // pass result to insertion
        let (start, end, init) = if let Some(range) = tmp_sats_opt {
            (range.start, range.end, true)
        } else {
            (0, 0, false)
        };

        (betas.insert_data)(betas, tp, start, end, init)

    } else {
        vec![0..0]
    }
}
pub fn update_variant_a_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    //println!("Update Function: {:?} {:?}\n{:?}\n{:?}\n{:?}{:?}", relevant_tp.start, relevant_tp.end, betas.min_tp, betas.max_tp, &betas.satisfactions_sat_a, &betas.parked);
    let (lower_sats, upper_sats) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp, betas.max_tp);
    //let has_liabilties = peek_lowest_active_tp(betas, relevant_tp.start, relevant_tp.end);
    //println!("Sats: {:?}  {:?}\nPark: {:?}  {:?}", lower_sats, upper_sats, lower_park, upper_park);
    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none() {
        //println!("    is none");
        return vec![0..0]
    } else if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none() {
        // no parked values
        //println!("    Update");
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        //println!("Relevant TP: {:?}", relevant_tp);
        //println!("      Indices {:?}", lower_ind..upper_ind+1);
        let x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        //println!("{:?}", self.satisfactions);
        x
    } else if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_some() && upper_park.is_some() {
        //println!("    Unpark");
        let mut res = Vec::new();
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    } else {
        //println!("    Unpark AND Update");
        let mut res = Vec::new();
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        //println!("Relevant TP: {:?}", relevant_tp);
        //println!("      Indices {:?}", lower_ind..upper_ind+1);
        let mut x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        res.append(&mut x);

        // parked values
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        //println!("Res {:?}", res);
        res
    }
}



fn park_a_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) {
    //println!("    Park_a_b");
    if betas.parked.is_empty() {
        betas.parked.push(SatA::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_satA(&betas.parked, tp).unwrap();
        betas.parked.insert(index, SatA::new((tp, lowest, highest, init)));
    }

    //println!("{:?}   {:?}", betas.min_tp, betas.max_tp);
    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, tp);
    //println!("{:?}   {:?}", betas.min_tp, betas.max_tp);
}
fn once_insert_a_b_handle_pred(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions_sat_a.get_mut(index) {
        overlap = pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);

        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions_sat_a.len() && is_succ {
        betas.satisfactions_sat_a.remove(index+1);
    }

    range
}
fn once_insert_a_b_handle_succ(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions_sat_a.len();
    let mut succ = betas.satisfactions_sat_a.get(index).unwrap().clone();
    if highest > succ.highest {
        //println!("    case 1");
        let has_next = index <= beta_length-1;
        let initial_range = lowest..succ.lowest;
        //println!("       intital range {:?}", initial_range);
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

            succ.prev_tp = min(succ.prev_tp, tp);
            succ.lowest = lowest;
            //println!("          succ: {:?}", succ);
            let mut right_bound = succ.highest.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                //println!("          elem: {:?}", elem);
                let gap_range = succ.highest+1..elem.lowest;
                ranges.push(gap_range);

                succ.tp = elem.tp;
                succ.highest = elem.highest;
                right_bound = elem.highest;
            }

            //println!("        right_bound {:?}    highest {:?}", right_bound, highest);
            if right_bound <= highest {
                let end_range = right_bound+1..highest+1;
                ranges.push(end_range);
                succ.highest = max(succ.highest, highest);
            }
        } else {
            //println!("       case 2");
            // add end range
            succ.lowest = lowest;
            succ.prev_tp = min(succ.prev_tp, tp);
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("      case 3");
        // initial range
        ranges.push(lowest..succ.lowest);
        succ.prev_tp = min(succ.prev_tp, tp);
        succ.lowest = min(succ.lowest, lowest);
    }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.satisfactions_sat_a[index] = succ;
    //println!("Min {:?}   Max {:?}", betas.min_tp, betas.max_tp);
    ranges
}
pub fn once_insert_a_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("  INSERT ONCE A B");
    //println!("   Attempted update {:?}",(tp, lowest, highest, init));
    //println!("   State before insert: {:?}", betas.satisfactions_sat_a);
    //park or insert
    if !init {
        //println!("    Park");
        //println!("     Before: {:?}", betas.parked);
        park_a_b(betas, tp, lowest, highest, init);
        //println!("     After:  {:?}", betas.parked);
        return vec![]
    }

    if betas.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        //println!("    Case 1");
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.push(SatA::new((tp, lowest, highest, init)));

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
    //println!("{:?}  {:?}", opt_pred, opt_succ);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let beta = betas.satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        //init && beta.init && (beta.highest >= lowest || beta.highest+1 == lowest)
        beta.highest >= lowest || beta.highest+1 == lowest
    } else { false };

    //println!("pred overlap {:?}", pred_overlap);

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let beta = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        //init && beta.init && (highest >= beta.lowest || highest+1 >= beta.lowest)
        highest >= beta.lowest || highest+1 >= beta.lowest
    } else { false };

    //println!("     Case (pred: {:?}, succ {:?})", has_pred, has_succ);
    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        //println!("    Case 2");
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.insert(index, SatA::new((tp, lowest, highest, init)));
        if init {
            vec![lowest..highest+1]
        } else {
            vec![]
        }
    } else if pred_overlap && !succ_overlap {
        //println!("       has pred");
        let res = once_insert_a_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false);
        vec![res]
    } else if !pred_overlap && succ_overlap {
        //println!("       has succ");
        let res = once_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        res
    } else {
        //println!("       has both");
        let res = once_insert_a_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred
        let sat = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        once_insert_a_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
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




fn process_unpark_once_a_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<(usize, Range<usize>)> {
    // println!("  UPDATE Park");
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        //println!("    Index {:?}", index);
        if let Some(new_upper) = handle_once_time_a_b(betas.parked[index].tp, obs_seq, time_interval) {
            //println!("     New upper {:?}", new_upper);
            pending_updates.push((betas.parked[index].tp, new_upper));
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
pub fn process_time_once_a_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE RANGE {:?}", range);
    let mut pending_updates = Vec::new();

    for index in range {
        let sat = betas.satisfactions_sat_a[index].clone();
        if sat.prev_tp == sat.tp {
            if let Some(new_upper) = handle_once_time_a_b(betas.satisfactions_sat_a[index].tp, obs_seq, time_interval) {
                pending_updates.push((index, new_upper));
            }
        } else {
            println!("prev {:?}   tp {:?}", sat.prev_tp, sat.tp);
            if let Some(new_upper) = handle_once_time_a_b_2(sat, obs_seq, time_interval) {
                println!("     {:?}", new_upper);
                pending_updates.push((index, new_upper));
            }
        }
    }
    //println!("   Pending updates {:?}", pending_updates);

    if pending_updates.is_empty() {
        return vec![0..0]
    }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    //println!("    Pending updates: {:?}", pending_updates);

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;
    let mut remove_stack = Vec::new();
    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        //println!("Adj Beta index {:?}, {:?}", adjusted_beta_index, off_set);
        let beta = betas.satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();
        //println!("    Beta before: {:?}", beta);
        let mut new_beta = beta.clone();

        let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = betas.satisfactions_sat_a.get(adjusted_beta_index+1) {
            let overlap = new_highest >= succ.lowest || new_highest+1 == succ.lowest;
            if !overlap {
                //println!("          Case 1 NO overlap");
                // case 1 no overlap output data adjust new_highest
                results.push(new_beta.highest+1..new_highest+1);
                new_beta.highest = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                over_extends = new_highest > succ.highest;
                if !over_extends {
                    //println!("          Case 1 Extended");
                    // case 2 overlap with next in betas.satisfactions[beta_index+1]
                    results.push(new_beta.highest+1..succ.lowest);
                    new_beta.tp = succ.tp;
                    new_beta.highest = succ.highest;
                    remove = true;
                    beta_update = true;
                    off_set += 1;
                    update_counter += 2;
                }
            }
        } else {
            //println!("   Case 4 {:?}", new_beta);
            //println!("    New low  {:?}", new_lowest..new_beta.lowest);
            results.push(new_lowest..new_beta.lowest);
            //println!("    New high {:?}", new_beta.highest+1..new_highest+1);
            results.push(new_beta.highest+1..new_highest+1);
            new_beta.lowest = min(new_beta.lowest, new_lowest);
            new_beta.highest = new_highest;
            beta_update = true;
            update_counter += 1;
            //println!("   Case 4 {:?}", new_beta);
            //println!("          new beta: {:?}", new_beta);
        }

        if beta_update {
            //println!("         update");
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            betas.satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions_sat_a.remove(adjusted_beta_index);
        }

        // handle over extension case
        if over_extends {
            //println!("          Case 3");
            //println!("Results {:?}", results);
            // case 3 overlaps with multiple following betas
            let i = adjusted_beta_index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions_sat_a.get(i) {
                    let overlap = new_highest >= next_succ.lowest || new_highest+1 == next_succ.lowest;
                    let higher = new_highest > next_succ.highest;

                    if !overlap {
                        update_counter += 1;
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions_sat_a.remove(i));
                        update_counter += 1;
                        break
                    } else {
                        remove_stack.push(betas.satisfactions_sat_a.remove(i));
                        update_counter += 1;
                    }
                } else {
                    update_counter += 1;
                    break
                }
            }

            //off_set += if remove_stack.len() > 0 {remove_stack.len() as isize - 1isize} else {0isize};
            for elem in remove_stack.drain(..) {
                off_set += 1;
                //println!("Beta {:?}", new_beta);
                //println!("Elem {:?}", elem);
                //println!("Range {:?}", new_beta.highest+1..elem.lowest);
                results.push(new_beta.highest+1..elem.lowest);
                new_beta.tp = elem.tp;
                new_beta.highest = elem.highest;
            }

            //println!("new highest {new_highest}");
            //println!("New beta {:?}", new_beta);

            if new_highest > new_beta.highest {
                //println!("Final Range {:?}", new_beta.highest + 1..new_highest + 1);

                results.push(new_beta.highest + 1..new_highest+1);
            }
            new_beta.highest = max(new_highest, new_beta.highest);

            //println!("    Beta after: {:?}", new_beta);
            betas.min_tp = min_tp(betas.min_tp, min(new_beta.lowest, new_lowest));
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            betas.satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
            over_extends = false;
        }
    }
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
    let lower_range = handle_once_time_a_b(beta.prev_tp, obs_seq, interval);
    let upper_range = handle_once_time_a_b(beta.tp, obs_seq, interval);

    println!("  lower {:?}   upper {:?}", lower_range, upper_range);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => {
            Some(i.start..j.end)
        },
    }
}