use std::cmp::max;
use std::ops::Range;
use operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{find_neighbours, max_tp, min_tp, range};
use timeunits::TimeInterval;
use types::Sat0;

pub fn insert_variant_0_b(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}

pub fn update_variant_0_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    //println!("\nUpdate Function: {:?} {:?} \n{:?}", relevant_tp.start, relevant_tp.end, &self.satisfactions);
    let (lower, upper) = range(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    if lower.is_none() && upper.is_none() {
        //println!("is none");
        return vec![0..0]
    } else {
        let lower_ind = lower.unwrap();
        let upper_ind = upper.unwrap();
        //println!("Relevant TP: {:?}", relevant_tp);
        //println!("      Indices {:?}", lower_ind..upper_ind+1);
        let x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        //println!("{:?}", self.satisfactions);
        x
    }
}


fn once_insert_0_b_handle_pred(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions_sat_a.get_mut(index) {
        overlap = pred.tp >= tp || pred.tp+1 == tp || pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);
        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, pred.tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions_sat_a.len() && is_succ {
        betas.satisfactions_sat_a.remove(index+1);
    }

    range
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions_sat_a.len();
    let mut succ = betas.satisfactions_sat_a.get(index).unwrap().clone();
    if highest > succ.highest {
        //println!("case 1");
        let has_next = index <= beta_length-1;
        let initial_range = tp..succ.lowest;
        //println!("       intital range {:?}", initial_range);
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
            //println!("case 2");
            // add end range
            succ.lowest = tp;
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("case 3");
        // initial range
        ranges.push(tp..succ.lowest);
        succ.lowest = lowest;
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.satisfactions_sat_a[index] = succ;
    ranges
}

pub fn once_insert_0_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("  INSERT");
    //println!("   Attempted update {:?}",(tp, lowest, highest));
    //println!("   State before insert: {:?}", betas.satisfactions);
    if betas.satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.min_tp = Some(tp);
        betas.max_tp = Some(tp);
        betas.satisfactions_sat_a.push(Sat0::new((tp, lowest, highest, init)));
        return vec![lowest..highest+1]
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions_sat_a, tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let highest = betas.satisfactions_sat_a.get(opt_pred.unwrap()).unwrap().highest;
        highest >= lowest || highest+1 == lowest
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap().lowest;
        highest >= lowest || highest+1 >= lowest
    } else { false };

    //println!("     Case (pred: {:?}, succ {:?})", has_pred, has_succ);

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.insert(index, Sat0::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else if pred_overlap && !succ_overlap {
        //println!("       has pred");
        let res = once_insert_0_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false);
        vec![res]
    } else if !pred_overlap && succ_overlap {
        //println!("       has succ");
        let res = once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        res
    } else {
        //println!("       has both");
        let res = once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred
        let sat = betas.satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        once_insert_0_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
        res
    }
}

fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();

            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) | Interval(_, b)  => {
                    tp..b
                }
                _ => {
                    tp..tp
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) | Interval(_, b) => {
                    tp..b
                }
                _ => {
                    tp..tp
                }
            }
        }
        _ => {
            tp..tp
        }
    }
}

pub fn process_time_once_0_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE");
    let mut pending_updates = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_0_b(betas.satisfactions_sat_a[index].tp, obs_seq, time_interval) {
            pending_updates.push((index, new_upper));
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
        let (beta_index, new_highest) = pending_updates[update_counter];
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
                //println!("          Case 1");
                // case 1 no overlap output data adjust new_highest
                results.push(new_beta.highest+1..new_highest+1);
                new_beta.highest = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                over_extends = new_highest > succ.highest;
                if !over_extends {
                    //println!("          Case 1");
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
            //println!("          Case 4");
            results.push(new_beta.highest+1..new_highest+1);
            new_beta.highest = new_highest;
            beta_update = true;
            update_counter += 1;
            //println!("          new beta: {:?}", new_beta);
        }

        if beta_update {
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

                results.push(new_beta.highest + 1..new_highest + 1);
            }
            new_beta.highest = max(new_highest, new_beta.highest);

            //println!("    Beta after: {:?}", new_beta);
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            betas.satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
            over_extends = false;
        }
    }
    results
}

// the function returns None or B (the newest highest output, given that we can update sat and merge or ouput
fn handle_once_time_0_b(beta_tp: usize, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> Option<usize> {
    match obs_seq.associated_interval_tp(beta_tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) | Interval(_, b) => {
                    Some(b)
                }
                _ => None
            }
        }
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) | Interval(_, b) => {
                    Some(b)
                }
                _ => None
            }
        }
        _ => None
    }
}

