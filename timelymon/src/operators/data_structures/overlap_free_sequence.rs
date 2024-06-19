use std::cmp::{max, min, Ordering};
use std::collections::BTreeSet;
use std::hash::Hash;
use std::ops::Range;
use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use timeunits::TimeInterval;
use types::Sat;

pub trait OverlapFreeSequencesPast {
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn clean_up(self: &mut Self, frontier_tp: usize) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
}

impl Default for BetaSatisfaction {
    fn default() -> Self {
        BetaSatisfaction {
            timepoints: BTreeSet::new(),
            satisfactions: Vec::new(),
            parked: Vec::new(),
            insert_variant: insert_variant_0_b,
            process_time: process_time_once_0_b,
            insert_data: once_insert_0_b,
            update_variant: update_variant_0_b,
            min_tp: None,
            max_tp: None,
        }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction {
    timepoints: BTreeSet<usize>,
    satisfactions: Vec<Sat>,
    parked: Vec<Sat>,
    insert_variant: fn(&mut BetaSatisfaction, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    process_time: fn(&mut BetaSatisfaction, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    insert_data: fn(&mut BetaSatisfaction, usize, usize, usize, bool) -> Vec<Range<usize>>,
    update_variant: fn(&mut BetaSatisfaction, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    min_tp: Option<usize>,
    max_tp: Option<usize>,
}

pub fn init_overlap_free_past(interval: TimeInterval) -> BetaSatisfaction {
    let fn_insert_variant = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { insert_variant_0_inf } else { insert_variant_a_inf }
    } else {
        if interval.get_raw_start() == 0 { insert_variant_0_b } else { insert_variant_a_b }
    };

    let fn_time_process = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { process_time_once_0_inf } else { process_time_once_a_inf }
    } else {
        if interval.get_raw_start() == 0 { process_time_once_0_b } else { process_time_once_a_b }
    };

    let fn_update_variant= if interval.get_raw_start() == 0 {
        update_variant_0_b
    } else {
        update_variant_a_b
    };

    let fn_insert = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { once_insert_0_inf } else { once_insert_a_inf }
    } else {
        if interval.get_raw_start() == 0 { once_insert_0_b } else { once_insert_a_b }
    };
    BetaSatisfaction {
        timepoints: BTreeSet::new(),
        satisfactions: Vec::new(),
        parked: Vec::new(),
        insert_variant: fn_insert_variant,
        process_time: fn_time_process,
        insert_data: fn_insert,
        update_variant: fn_update_variant,
        min_tp: None,
        max_tp: None
    }
}

impl OverlapFreeSequencesPast for BetaSatisfaction {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize) -> bool {
        if self.satisfactions.is_empty() {
            return false
        }

        // remove all
        if let Some(max_tp) = self.max_tp {
            if frontier_tp >= max_tp {
                return false
            }
        } else {
            return false
        }

        // keep all
        if let Some(min_tp) = self.min_tp {
            if frontier_tp < min_tp {
                return true
            }
        } else {
            return true
        }

        //find index
        let index = match self.satisfactions.binary_search_by(|x| { if x.tp > frontier_tp { Ordering::Greater } else { Ordering::Less } }) {
            Ok(idx) | Err(idx) => idx
        };

        println!("index {index}");

        /*if index > 0 && index < self.satisfactions.len() {
            if let Some(beta) = self.satisfactions.get_mut(index) {
                if beta.tp < frontier_tp {
                    beta.lowest = frontier_tp;
                    beta.highest = frontier_tp;
                    beta.tp = frontier_tp;
                }
            }
        }*/
        println!(" Frontier TP {:?}", frontier_tp);
        println!(" {:?}", self.satisfactions);
        for _ in 0..index {
            let x = self.satisfactions.remove(0);
            println!("   removed {:?}", x);
        }
        println!(" {:?}", self.satisfactions);

        true
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }
}

fn insert_variant_0_b(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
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
fn insert_variant_a_b(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats = process_data_once_a_b(tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}
fn insert_variant_a_inf(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats = process_data_once_a_inf(tp, betas.max_tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}
fn insert_variant_0_inf(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats = process_data_once_0_inf(tp, betas.max_tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}




fn update_variant_0_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    //println!("\nUpdate Function: {:?} {:?} \n{:?}", relevant_tp.start, relevant_tp.end, &self.satisfactions);
    let (lower, upper) = range(relevant_tp.start, relevant_tp.end, &betas.satisfactions, betas.min_tp, betas.max_tp);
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

fn update_variant_a_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    //println!("\nUpdate Function: {:?} {:?}\n {:?} {:?} \n{:?}\n{:?}", relevant_tp.start, relevant_tp.end, betas.min_tp, betas.max_tp, &betas.satisfactions, &betas.parked);
    let (lower_sats, upper_sats) = range(relevant_tp.start, relevant_tp.end, &betas.satisfactions, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp, betas.max_tp);
    //println!("Sats: {:?}  {:?}\nPark: {:?}  {:?}", lower_sats, upper_sats, lower_park, upper_park);
    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none() {
        //println!("is none");
        return vec![0..0]
    } else if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none() {
        // no parked values
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        //println!("Relevant TP: {:?}", relevant_tp);
        //println!("      Indices {:?}", lower_ind..upper_ind+1);
        let x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        //println!("{:?}", self.satisfactions);
        x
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

        res
    }
}

fn park_a_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) {
    //println!("    Park_a_b");
    if betas.parked.is_empty() {
        betas.parked.push(Sat::new((tp, lowest, highest, init)));
    } else {
        // find index and insert sorted
        let index = find_index_sat(&betas.parked, tp).unwrap();
        betas.parked.insert(index, Sat::new((tp, lowest, highest, init)));
    }

    //println!("{:?}   {:?}", betas.min_tp, betas.max_tp);
    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, tp);
    //println!("{:?}   {:?}", betas.min_tp, betas.max_tp);
}
fn once_insert_a_b_handle_pred(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions.get_mut(index) {
        overlap = pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);

        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, pred.tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions.len() && is_succ {
        betas.satisfactions.remove(index+1);
    }

    range
}
fn once_insert_a_b_handle_succ(betas: &mut BetaSatisfaction, _tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions.len();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();
    if highest > succ.highest {
        //println!("case 1");
        let has_next = index <= beta_length-1;
        let initial_range = lowest..succ.lowest;
        //println!("       intital range {:?}", initial_range);
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions.get(i) {
                    let overlap = next_succ.init && (highest >= next_succ.lowest || highest+1 == next_succ.lowest);
                    let higher = highest > next_succ.highest;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.satisfactions.remove(i));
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
            succ.lowest = lowest;
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("case 3");
        // initial range
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.satisfactions[index] = succ;
    ranges
}
fn once_insert_a_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("  INSERT");
    //println!("   Attempted update {:?}",(tp, lowest, highest, init));
    //println!("   State before insert: {:?}", betas.satisfactions);

    //park or insert
    if !init {
        //println!("    Park");
        //println!("     Before: {:?}", betas.parked);
        park_a_b(betas, tp, lowest, highest, init);
        //println!("     After:  {:?}", betas.parked);
        return vec![]
    }

    if betas.satisfactions.is_empty() {
        // case 1 trivial insert
        //println!("    Case 1");
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions.push(Sat::new((tp, lowest, highest, init)));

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
    let (opt_pred, opt_succ) = find_neighbours_a_b(&betas.satisfactions, tp);
    //println!("{:?}  {:?}", opt_pred, opt_succ);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let beta = betas.satisfactions.get(opt_pred.unwrap()).unwrap();
        //init && beta.init && (beta.highest >= lowest || beta.highest+1 == lowest)
        beta.highest >= lowest || beta.highest+1 == lowest
    } else { false };

    //println!("pred overlap {:?}", pred_overlap);

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let beta = betas.satisfactions.get(opt_succ.unwrap()).unwrap();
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
        betas.satisfactions.insert(index, Sat::new((tp, lowest, highest, init)));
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
        let sat = betas.satisfactions.get(opt_succ.unwrap()).unwrap();
        once_insert_a_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
        res
    };
}
fn process_data_once_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) ->  Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => { b..b }
                Interval(a, b) => { a..b }
                _ => { 0..0 }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => { b..b }
                Interval(a, b) => { a..b }
                _ => { 0..0 }
            }
        }
        _ => { 0..0 }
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
        betas.parked.remove((index-offset));
        offset += 1;
    }

    pending_updates
}
fn process_time_once_a_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE");
    let mut pending_updates = Vec::new();

    // depark
    for index in range {
        if let Some(new_upper) = handle_once_time_a_b(betas.satisfactions[index].tp, obs_seq, time_interval) {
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
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        //println!("Adj Beta index {:?}, {:?}", adjusted_beta_index, off_set);
        let beta = betas.satisfactions.get(adjusted_beta_index).unwrap().clone();
        //println!("    Beta before: {:?}", beta);
        let mut new_beta = beta.clone();

        let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = betas.satisfactions.get(adjusted_beta_index+1) {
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
            betas.satisfactions[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions.remove(adjusted_beta_index);
        }

        // handle over extension case
        if over_extends {
            //println!("          Case 3");
            //println!("Results {:?}", results);
            // case 3 overlaps with multiple following betas
            let i = adjusted_beta_index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions.get(i) {
                    let overlap = new_highest >= next_succ.lowest || new_highest+1 == next_succ.lowest;
                    let higher = new_highest > next_succ.highest;

                    if !overlap {
                        update_counter += 1;
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions.remove(i));
                        update_counter += 1;
                        break
                    } else {
                        remove_stack.push(betas.satisfactions.remove(i));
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
            betas.max_tp = max_tp(betas.max_tp, max(new_beta.highest, new_highest));
            betas.satisfactions[adjusted_beta_index] = new_beta.clone();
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







fn once_insert_0_b_handle_pred(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions.get_mut(index) {
        overlap = pred.tp >= tp || pred.tp+1 == tp || pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);
        if output {
            range = pred.highest+1..highest+1;
        }

        betas.min_tp = min_tp(betas.min_tp, pred.tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions.len() && is_succ {
        betas.satisfactions.remove(index+1);
    }

    range
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions.len();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();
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
                if let Some(next_succ) = betas.satisfactions.get(i) {
                    let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
                    let higher = highest > next_succ.highest;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.satisfactions.remove(i));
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
    betas.satisfactions[index] = succ;
    ranges
}

fn once_insert_0_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("  INSERT");
    //println!("   Attempted update {:?}",(tp, lowest, highest));
    //println!("   State before insert: {:?}", betas.satisfactions);
    if betas.satisfactions.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.min_tp = Some(tp);
        betas.max_tp = Some(tp);
        betas.satisfactions.push(Sat::new((tp, lowest, highest, init)));
        return vec![lowest..highest+1]
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
    // in case the new satisfaction was merged with the successor notify pred
    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions, tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().highest;
        highest >= lowest || highest+1 == lowest
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = betas.satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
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
        betas.satisfactions.insert(index, Sat::new((tp, lowest, highest, init)));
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
        let sat = betas.satisfactions.get(opt_succ.unwrap()).unwrap();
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

fn process_time_once_0_b(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE");
    let mut pending_updates = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_once_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval) {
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
        let beta = betas.satisfactions.get(adjusted_beta_index).unwrap().clone();
        //println!("    Beta before: {:?}", beta);
        let mut new_beta = beta.clone();

        let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = betas.satisfactions.get(adjusted_beta_index+1) {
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
            betas.satisfactions[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            betas.satisfactions.remove(adjusted_beta_index);
        }

        // handle over extension case
        if over_extends {
            //println!("          Case 3");
            //println!("Results {:?}", results);
            // case 3 overlaps with multiple following betas
            let i = adjusted_beta_index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions.get(i) {
                    let overlap = new_highest >= next_succ.lowest || new_highest+1 == next_succ.lowest;
                    let higher = new_highest > next_succ.highest;

                    if !overlap {
                        update_counter += 1;
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions.remove(i));
                        update_counter += 1;
                        break
                    } else {
                        remove_stack.push(betas.satisfactions.remove(i));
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
            betas.satisfactions[adjusted_beta_index] = new_beta.clone();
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






fn once_insert_a_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    todo!()
}



fn process_data_once_a_inf(tp: usize, highest: Option<usize>, _interval: TimeInterval, _obs_seq : &mut ObservationSequence) -> Range<usize> {
    todo!()
}




fn process_data_once_0_inf(tp: usize, highest: Option<usize>, _interval: TimeInterval, _obs_seq : &mut ObservationSequence) -> Range<usize> {
    if let Some(high) = highest {
        tp..high+1
    } else {
        tp..tp
    }
}

fn once_insert_0_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("   Before: {:?}", betas.satisfactions);
    let x = if betas.satisfactions.is_empty() {
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions.push(Sat::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else {
        let mut result = Vec::new();
        if !betas.timepoints.contains(&tp) {
            if let Some(beta) = betas.satisfactions.get_mut(0) {
                let new_lower = beta.lowest > lowest;
                let new_upper = beta.highest < highest;

                if new_lower {
                    result.push(lowest..beta.lowest);
                }

                if new_upper {
                    result.push(beta.highest+1..highest);
                }

                betas.min_tp = min_tp(betas.min_tp, tp);
                betas.max_tp = max_tp(betas.max_tp, tp);

                beta.tp = min(beta.tp, tp);
                beta.lowest = min(beta.lowest, lowest);
                beta.highest = max(beta.highest, highest);
            }
        }
        result
    };
    //println!("     Output: {:?}", x);
    //println!("   After: {:?}", betas.satisfactions);
    x
}

fn process_time_once_0_inf(betas: &mut BetaSatisfaction, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE");
    //println!("    Before {:?}", betas.satisfactions);
    let mut res = Vec::new();
    if let Some(max) = betas.max_tp {
        //println!("    Max {:?}", max);
        if let Some(beta) = betas.satisfactions.get_mut(0) {
            res.push(beta.highest+1..(max+1));
            beta.highest = max;
        }
    }
    //println!("    After {:?}", betas.satisfactions);
    //println!("    Res   {:?}\n", res);
    res
}




fn process_time_once_a_inf(betas: &mut BetaSatisfaction, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    todo!()
}




fn range(lower: usize, upper: usize, betas: &Vec<Sat>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        return (None, None)
    }

    if min_opt.is_some() && max_opt.is_some() {
        if (upper < min_opt.unwrap()) || (lower > max_opt.unwrap()) {
            return (None, None)
        }
    }

    let lower_index = match betas.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   lower index {:?}", lower_index);

// Binary search for the upper bound
    let upper_index = match betas.binary_search_by(|x| { if x.tp > upper { Ordering::Greater } else { Ordering::Less } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   upper index {:?}", upper_index);

// Check if indices are within bounds and valid
    if lower_index < betas.len() && upper_index >= 0 && lower_index <= upper_index {
        if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index-1))
        }

    } else {
        (None, None)
    }
}

fn find_neighbours_a_b(v: &Vec<Sat>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].tp > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}

fn find_neighbours(v: &Vec<Sat>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].lowest > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}

fn find_index_sat(tmp : &Vec<Sat>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
// Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat(tup : &Sat, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp {
        1
    } else if time_point < tup_tp {
        -1
    } else {
        0
    }
}

fn max_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(max(x, tp))}
    }
}

fn min_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(min(x, tp))}
    }
}


#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
    use operators::data_structures::overlap_free_sequence::{Sat, find_neighbours, OverlapFreeSequencesPast, once_insert_0_b, range, init_overlap_free_past, once_insert_0_inf, once_insert_a_b};
    use timeunits::TimeInterval;
    use TS::{FINITE, INFINITY};

    /*#[test]
    fn clean_up_test() {
        let interval = TimeInterval::new(FINITE(0), FINITE(1));
        let mut betas = init_overlap_free_past(interval);
        let mut data = vec![Sat::new((0, 0, 0, true)), Sat::new((3, 3, 3, true)), Sat::new((6, 6, 6, true)), ];
        for d in data.clone() {
            once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
        }

        let mut betas0 = betas.clone();
        assert_eq!(true, betas0.clean_up(1));
        assert_eq!(betas0.satisfactions, vec![Sat::new((3, 3, 3, true)), Sat::new((6, 6, 6, true)), ]);
        assert_eq!(true, betas0.clean_up(1));
        assert_eq!(betas0.satisfactions, betas0.satisfactions);

        let mut betas1 = betas.clone();
        assert_eq!(true, betas1.clean_up(5));
        assert_eq!(betas1.satisfactions, vec![Sat::new((6, 6, 6, true)), ]);

        let mut betas2 = betas.clone();
        assert_eq!(false, betas2.clean_up(7));
        assert_eq!(betas2.satisfactions, betas.satisfactions);
    }*/

    #[test]
    fn property_0_update_0_inf() {
        let mut data = vec![
            Sat::new((0, 0, 0, true)),
            Sat::new((3, 3, 3, true)),
            Sat::new((6, 6, 6, true)),
        ];

        let expected_state = vec![
            Sat::new((0, 0, 7, true)),
        ];
        let expected_output = vec![7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_0_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                betas.set_max_tp(tp);
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = 0..tp+1;
                //println!("TP {tp}");
                let res = betas.update(interval, &mut obs_seq, range);
                //println!("Res {:?}", res);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_1_update_0_inf() {
        let mut data = vec![
            Sat::new((0, 0, 0, true)),
        ];

        let expected_state = vec![
            Sat::new((0, 0, 7, true)),
        ];
        let expected_output = vec![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_0_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                betas.set_max_tp(tp);
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = 0..tp+1;
                //println!("TP {tp}");
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 0, true)),
            Sat::new((3, 3, 3, true)),
            Sat::new((6, 6, 6, true)),
        ];

        let expected_state = vec![
            Sat::new((0, 0, 1, true)),
            Sat::new((3, 3, 4, true)),
            Sat::new((6, 6, 7, true)),
        ];
        let expected_output = vec![1usize,4usize,7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }

        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else {
                    0..0
                };
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);
        }
    }

    #[test]
    fn update_0_b_over_extended() {
        let mut data = vec![
            Sat::new((0, 0, 0, true)),
            Sat::new((2, 2, 2, true)),
            Sat::new((4, 4, 4, true))
        ];

        let expected_state = vec![
            Sat::new((4, 0, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let interval = TimeInterval::new(FINITE(0), FINITE(5));
        let mut betas = init_overlap_free_past(interval);
        for d in data.clone() {
            once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
        }

        let mut obs_seq = ObservationSequence::init();
        for i in 0..5 {
            obs_seq.insert(i,i);
        }

        let tp = 5;
        let ts = 5;
        obs_seq.insert(tp, ts);

        let a = interval.get_raw_start();
        let lower = if a > ts { None } else { Some(ts - a) };
        let b = interval.get_raw_end();
        let upper = if b > ts { None } else { Some(ts - b) };

        let range = if lower.is_some() && upper.is_some() {
            match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                Literal(a) => { a..a+1 }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {0..0}
            }
        } else if lower.is_some() {
            match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                Literal(a) => {
                    0..a+1
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {0..0}
            }
        } else {
            0..0
        };

        let mut output = Vec::new();
        let res = betas.update(interval, &mut obs_seq, range);
        flatten(res, &mut output);
        assert_eq!(process_res(&mut output), expected_output);
        assert_eq!(expected_state, betas.satisfactions);
    }


    #[test]
    fn property_1_update_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 0, true)),
            Sat::new((2, 2, 2, true)),
            Sat::new((4, 4, 4, true))
        ];

        let expected_state = vec![
            Sat::new((4, 0, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let mut time = Vec::new();
        for i in 0..6 {
            time.push((i,i));
        }

        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), FINITE(4));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.clone().into_iter() {
                //println!("tp : {tps}");
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else {
                    0..0
                };

                //println!("Relevant time points {:?}", range);
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(expected_state, betas.satisfactions);
            assert_eq!(process_res(&mut output), expected_output);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn test_find_neighbours() {
        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false))]);
        assert_eq!((Some(0), Some(1)), find_neighbours(&v, 1));
        assert_eq!((Some(1), None), find_neighbours(&v, 3));

        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((Some(1), Some(2)), find_neighbours(&v, 3));
        assert_eq!((Some(2), None), find_neighbours(&v, 6));

        let v = Vec::from([Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((None, Some(0)), find_neighbours(&v, 1));
        assert_eq!((None, Some(0)), find_neighbours(&v, 0));
    }

    #[test]
    fn test_find_range() {
        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false))]);
        assert_eq!((Some(0), Some(0)), range(0, 1, &v, Some(0), Some(2)));
        assert_eq!((Some(1), Some(1)), range(2, 3, &v, Some(0), Some(2)));

        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((Some(1), Some(1)), range(2, 3, &v, Some(0), Some(5)));
        assert_eq!((Some(1), Some(2)), range(2, 6, &v, Some(0), Some(5)));
        assert_eq!((None, None), range(6, 7, &v, Some(0), Some(5)));

        let v = Vec::from([Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((None, None), range(1, 1, &v, Some(2), Some(5)));
        assert_eq!((None, None), range(0, 1, &v, Some(2), Some(5)));

        let v = vec![Sat::new((0, 0, 0, true)), Sat::new((3, 3, 3, true)), Sat::new((6, 6, 6, true)), ];
        assert_eq!((Some(0), Some(0)), range(0, 1, &v, Some(0), Some(6)));
        assert_eq!((Some(1), Some(1)), range(3, 4, &v, Some(0), Some(6)));
    }

    #[test]
    fn property_1_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 2, true)),
            Sat::new((1, 1, 1, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat::new((3, 0, 4, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 8, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat::new((3, 0, 10, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 1, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),

            Sat::new((6, 6, 7, true)),
            Sat::new((7, 7, 9, true))
        ];

        let expected_state = vec![Sat::new((3, 0, 4, true)), Sat::new((7, 6, 9, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn parking() {
        let mut data = vec![
            Sat::new((0, 0, 0, false)),
            Sat::new((1, 0, 0, false)),
            Sat::new((2, 0, 0, false)),
            Sat::new((3, 0, 0, false)),
        ];

        let expected_state = vec![Sat::new((0, 0, 0, false)), Sat::new((1, 0, 0, false)),  Sat::new((2, 0, 0, false)), Sat::new((3, 0, 0, false))];

        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            for d in perm {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }
            println!("\n");
            assert_eq!(expected_state, betas.parked);
        }

    }

    #[test]
    fn property_1_insert_a_b() {
        let mut data = vec![
            Sat::new((0, 0, 2, true)),
            Sat::new((1, 0, 0, false)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 0, 0, false)),
        ];

        let expected_state = vec![Sat::new((2, 0, 4, true))];
        let expected_parking = vec![Sat::new((1, 0, 0, false)), Sat::new((3, 0, 0, false))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);
            assert_eq!(expected_parking, betas.parked);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_a_b() {
        let mut data = vec![
            Sat::new((0, 1, 8, true)),
            Sat::new((2, 4, 4, true)),
            Sat::new((3, 5, 5, true)),
        ];

        let expected_state = vec![Sat::new((3, 1, 8, true))];
        let expected_output = vec![1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_a_b() {
        let mut data = vec![
            Sat::new((0, 0, 1, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),

            Sat::new((6, 6, 7, true)),
            Sat::new((7, 7, 9, true))
        ];

        let expected_state = vec![Sat::new((3, 0, 4, true)), Sat::new((7, 6, 9, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_a_b() {
        let mut data = vec![
            Sat::new((0, 0, 0, false)),
            Sat::new((3, 0, 0, false)),
            Sat::new((6, 0, 0, false)),
        ];

        let expected_state = vec![
            Sat::new((0, 1, 1, true)),
            Sat::new((3, 4, 4, true)),
            Sat::new((6, 7, 7, true)),
        ];
        let expected_output = vec![1usize,4usize,7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }

        let mut c = 1;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);
                //println!("\n\nInsert {tp}, {ts}\nobs_seq {:?}", obs_seq.observations);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };
                //println!("lower {:?}   upper {:?}", lower, upper);

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {tp..tp}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {tp..tp}
                    }
                } else {
                    tp..tp
                };
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            //println!("---------------------------- iteration {c} \n");
            c+=1;
        }
    }

    #[test]
    fn property_1_update_a_b() {
        let mut data = vec![
            Sat::new((0, 0, 0, false)),
            Sat::new((2, 0, 0, false)),
            Sat::new((4, 0, 0, false))
        ];

        let expected_state = vec![
            Sat::new((0, 1, 1, true)),
            Sat::new((2, 3, 3, true)),
            Sat::new((4, 5, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let mut time = Vec::new();
        for i in 0..6 {
            time.push((i,i));
        }

        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.clone().into_iter() {
                //println!("tp : {tps}");
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => { tp..tp}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => { tp..tp}
                    }
                } else {
                    tp..tp
                };

                //println!("Relevant time points {:?}", range);
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(expected_state, betas.satisfactions);
            assert_eq!(process_res(&mut output), expected_output);
            println!("-----------------{c}");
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