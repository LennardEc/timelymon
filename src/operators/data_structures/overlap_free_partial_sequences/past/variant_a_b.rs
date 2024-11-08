use std::cmp::{max, min};
use std::collections::{BTreeSet};
use std::ops::Range;
use crate::constants::dprintln;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequenceA, SatsA, SearchableSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{SatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, vec![])
        }
    }

    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);

    insert_into_sats(beta_alpha, valuation.clone(), sat)
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> SatA {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    let lower_bound_ts = beta_ts + interval.get_raw_start();
                    let upper_bound_ts = beta_ts + interval.get_raw_end();
                    match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            if b <= seq_up as usize {
                                init_sat_a(tp, seq_low as usize, b, seq_up as usize, b, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                            }
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            let seq_up = seq_up as usize;
                            if a <= seq_up && b <= seq_up {
                                init_sat_a(tp, seq_low as usize, a, seq_up, b, true)
                            } else if a <= seq_up && b > seq_up {
                                init_sat_a(tp, seq_low as usize, a, seq_up, seq_up, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up, tp, false)
                            }
                        }
                        _ => {
                            init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                    let fst_upper_bound_ts = low_ts + interval.get_raw_end();
                    match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            if b <= seq_up as usize {
                                init_sat_a(tp, seq_low as usize, b, seq_up as usize, b, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                            }
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            let seq_up = seq_up as usize;
                            if a <= seq_up && b <= seq_up {
                                init_sat_a(tp, seq_low as usize, a, seq_up, b, true)
                            } else if a <= seq_up && b > seq_up {
                                init_sat_a(tp, seq_low as usize, a, seq_up, seq_up, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up, tp, false)
                            }
                        }
                        _ => {
                            init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                        }
                    }
                }
                _ => {
                    init_sat_a(tp, tp, tp, seq_up as usize, tp, false)
                }
            }
        }
        Literal(_) => {
            init_sat_a(tp, tp, tp, tp, tp, false)
        }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, sat: SatA) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        // insert or park into existing sats
        sats.timepoints.insert(sat.current_tp);
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);

        if sat.init {
            (valuation, insert_into_satisfactions(sats, sat))
        } else {
            (valuation, insert_into_park(sats, sat))
        }
    } else {
        //create new sats and either park or insert new sat
        let tps = BTreeSet::from([sat.current_tp]);
        if sat.init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = SatsA {
                timepoints: tps,
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                beta_satisfactions_sat_a: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![res])
        } else {
            let new_sats = SatsA {
                timepoints: tps,
                beta_satisfactions_sat_a: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![])
        }
    }
}

fn insert_into_park(sats: &mut SatsA, sat: SatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() {
        sats.parked.push(sat);
    } else {
        let index = find_index_sat_a(&sats.parked, sat.current_tp).unwrap();
        sats.parked.insert(index, sat);
    }
    vec![]
}

fn single_insert(sats: &mut SatsA, sat: SatA) -> Vec<Range<usize>> {
    let curr = sats.beta_satisfactions_sat_a.get_mut(0).unwrap();
    let is_larger = curr.current_tp < sat.prev_tp;
    let prev_connects = curr.highest_out >= sat.lowest_out || curr.highest_out+1 == sat.lowest_out;

    let is_smaller = curr.prev_tp > sat.current_tp;
    let succ_connects = sat.highest_out >= curr.lowest_out || sat.highest_out+1 >= curr.lowest_out;

    let mut res = Vec::new();
    if is_larger {
        return if prev_connects {
            if sat.lowest_out < curr.lowest_out {
                res.push(sat.lowest_out..curr.lowest_out);
            }
            res.push(curr.highest_out+1..sat.highest_out+1);
            merge_elems(curr, &sat);
            res
        } else {
            res.push(sat.lowest_out..sat.highest_out+1);
            sats.beta_satisfactions_sat_a.push(sat);
            res
        };
    }

    if is_smaller {
        return if succ_connects {
            res.push(sat.lowest_out..curr.lowest_out);
            if sat.highest_out > curr.highest_out {
                res.push(curr.highest_out+1..sat.highest_out+1);
            }
            merge_elems(curr, &sat);
            res
        } else {
            res.push(sat.lowest_out..sat.highest_out+1);
            sats.beta_satisfactions_sat_a.insert(0, sat);
            res
        };
    }
    res
}

fn insert_into_satisfactions(sats: &mut SatsA, sat: SatA) -> Vec<Range<usize>> {
    //park or insert
    if sats.beta_satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.push(sat);
        return res
    }

    if sats.beta_satisfactions_sat_a.len() == 1 { return single_insert(sats, sat) }

    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.beta_satisfactions_sat_a, sat.current_tp);
    let (pred_overlap, in_between_pred, succ_overlap, in_between_succ) = match (opt_pred, opt_succ) {
        (Some(pred_ind), Some(succ_ind)) => {
            let pred = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap();
            let highest = pred.highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;
            let in_between_pred = (pred.prev_tp != pred.current_tp) && (pred.prev_tp < sat.prev_tp && sat.current_tp < pred.current_tp);

            let succ = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap();
            let lowest = succ.lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            let in_between_succ = (succ.prev_tp != succ.current_tp) && (succ.prev_tp < sat.prev_tp && sat.current_tp < succ.current_tp);
            (pred_overlap, in_between_pred, succ_overlap, in_between_succ)
        }
        (None, Some(succ_ind)) => {
            let succ = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap();
            let lowest = succ.lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            let in_between_succ = (succ.prev_tp != succ.current_tp) && (succ.prev_tp < sat.prev_tp && sat.current_tp < succ.current_tp);
            (false, false, succ_overlap, in_between_succ)
        }
        (Some(pred_ind), None) => {
            let pred = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap();
            let highest = pred.highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;
            let in_between_pred = (pred.prev_tp != pred.current_tp) && (pred.prev_tp < sat.prev_tp && sat.current_tp < pred.current_tp);
            (pred_overlap, in_between_pred, false, false)
        }
        (None, None) => (false, false, false, false)
    };

    if in_between_pred && !succ_overlap {
        return insert_handle_pred_simple(sats, sat, opt_pred.unwrap(), true, false)
    }

    if in_between_succ && !pred_overlap {
        return insert_handle_succ(sats, sat,opt_succ.unwrap())
    }

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if opt_succ.is_some() {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        let pred_elem = sats.beta_satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        let over_reaches_pred = pred_elem.lowest_out > sat.lowest_out;
        if over_reaches_pred {
            insert_handle_pred_complex(sats, sat, opt_pred.unwrap(), true)
        } else {
            insert_handle_pred_simple(sats, sat, opt_pred.unwrap(), true, false)
        }
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        let succ_elem = sats.beta_satisfactions_sat_a.get(opt_succ.unwrap()).unwrap().clone();
        let mut res = insert_handle_succ(sats, sat, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred
        let curr_elem = sats.beta_satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        let pred_elem = sats.beta_satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        let over_reaches_pred = pred_elem.lowest_out > curr_elem.lowest_out;
        let upper_range = pred_elem.highest_out+1..succ_elem.lowest_out;

        if over_reaches_pred {
            let mut pred_res = insert_handle_pred_complex(sats, curr_elem.clone(), opt_pred.unwrap(), false);
            pred_res.push(upper_range);
            return pred_res
        } else {
            let mut tmp_res = res.clone();
            for r in tmp_res.iter_mut() {
                if r.start <= pred_elem.highest_out {
                    r.start = pred_elem.highest_out + 1;
                }
            }
            res = tmp_res;

            let sat_a = sats.beta_satisfactions_sat_a.get(opt_succ.unwrap()).unwrap().clone();
            insert_handle_pred_simple(sats, sat_a, opt_pred.unwrap(), false, true);
            res
        }
    };
}

fn insert_handle_pred_simple(betas: &mut SatsA, sat: SatA, index: usize, output: bool, is_succ: bool) -> Vec<Range<usize>> {
    let mut res = vec![];
    let mut overlap = false;
    if let Some(pred) = betas.beta_satisfactions_sat_a.get_mut(index) {
        overlap = pred.current_tp >= sat.current_tp
            || pred.current_tp+1 == sat.current_tp
            || pred.highest_out >= sat.lowest_out
            || pred.highest_out+1 == sat.lowest_out;

        if output {
            res.push(pred.highest_out+1..sat.highest_out+1);
        }

        if sat.lowest_out < pred.lowest_out {
            res.push(sat.lowest_out..pred.lowest_out);
        }

        merge_elems(pred, &sat);
    }

    if overlap && index+1 < betas.beta_satisfactions_sat_a.len() && is_succ {
        betas.beta_satisfactions_sat_a.remove(index+1);
    }
    res
}

fn insert_handle_pred_complex(betas: &mut SatsA, sat: SatA, index: usize, no_succ: bool) -> Vec<Range<usize>> {
    let mut res = vec![];
    let mut pred = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();

    if sat.highest_out > pred.highest_out && no_succ {
        res.push(pred.highest_out+1 .. sat.highest_out+1)
    }

    if pred.lowest_out > sat.lowest_out && index > 0 {
        let mut loop_ind = index-1;
        let mut offset = 0;
        let mut remove_stack = Vec::new();
        loop {
            if let Some(pred_pred) = betas.beta_satisfactions_sat_a.get(loop_ind).clone() {
                if (sat.lowest_out <= pred_pred.highest_out || sat.lowest_out <= pred_pred.highest_out+1)
                    && (pred_pred.highest_seq >= sat.lowest_seq || pred_pred.highest_seq == sat.lowest_seq) {
                    remove_stack.push(betas.beta_satisfactions_sat_a.remove(loop_ind));
                    offset += 1;
                    if loop_ind > 0 {
                        loop_ind -= 1;
                    } else {
                        break
                    }
                } else {
                    break
                }
            }
        }

        if remove_stack.is_empty() {
            res.push(sat.lowest_out..pred.lowest_out);
            merge_elems(&mut pred, &sat);
        } else {
            remove_stack.reverse();

            let mut base_elem = remove_stack[0].clone();
            for elem in remove_stack.iter().skip(1) {
                res.push(base_elem.highest_out+1..elem.lowest_out);
                merge_elems(&mut base_elem, &elem);
            }

            res.push(base_elem.highest_out+1..pred.lowest_out);

            // merge sat into pred
            merge_elems(&mut pred, &sat);
            // merge base_elem into pred
            merge_elems(&mut pred, &base_elem);
        }

        betas.beta_satisfactions_sat_a[index-offset] = pred;
    } else {
        if pred.lowest_out > sat.lowest_out {
            //handle case with index 0
            if sat.lowest_out < pred.lowest_out {
                res.push(sat.lowest_out..pred.lowest_out);
            }
            merge_elems(&mut pred, &sat);
            betas.beta_satisfactions_sat_a[index] = pred;
        }
    }
    res
}

fn merge_elems(left: &mut SatA, right: &SatA) {
    left.prev_tp = min(left.prev_tp, right.prev_tp);
    left.current_tp = max(left.current_tp, right.current_tp);
    left.lowest_seq = min(left.lowest_seq, right.lowest_seq);
    left.highest_seq = max(left.highest_seq, right.highest_seq);
    left.lowest_out = min(left.lowest_out, right.lowest_out);
    left.highest_out = max(left.highest_out, right.highest_out);
}

//assumption betas has element at index and is non-empty
fn insert_handle_succ(betas: &mut SatsA, sat: SatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.beta_satisfactions_sat_a.len();
    let mut succ = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();
    let sat = sat;

    if sat.highest_out > succ.highest_out {
        let has_next = index <= beta_length-1;
        ranges.push(sat.lowest_out..succ.lowest_out);

        succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
        succ.lowest_seq = min(succ.highest_seq, sat.lowest_seq);
        succ.lowest_out = min(succ.lowest_out, sat.lowest_out);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.beta_satisfactions_sat_a.get(i) {
                    let overlap = sat.highest_out >= next_succ.lowest_out || sat.highest_out+1 == next_succ.lowest_out;
                    let higher = sat.highest_out > next_succ.highest_out;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.beta_satisfactions_sat_a.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.beta_satisfactions_sat_a.remove(i));
                    }
                } else {
                    break
                }
            }

            succ.lowest_out = min(sat.lowest_out, succ.lowest_out);
            let mut right_bound = succ.highest_out.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                ranges.push(succ.highest_out+1..elem.lowest_out);
                merge_elems(&mut succ, &elem);
                right_bound = succ.highest_out;
            }

            if right_bound <= sat.highest_out {
                let end_range = right_bound+1..sat.highest_out+1;
                ranges.push(end_range);
                merge_elems(&mut succ, &sat);
            }
        } else {
            // extends a single succ to the left and right
            ranges.push(succ.highest_out+1..sat.highest_out+1);
            merge_elems(&mut succ, &sat);
        }
    } else {
        ranges.push(sat.lowest_out..succ.lowest_out);
        merge_elems(&mut succ, &sat);
    }

    betas.beta_satisfactions_sat_a[index] = succ;
    ranges
}




pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequenceA, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_interval_op = beta_alpha.satisfactions.insert(tp);
    if new_interval_op.is_none() {
        return vec![]
    }

    let new_interval = new_interval_op.unwrap();
    let mut result = Vec::with_capacity(4);
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        // find relevant entries
        if !sats.beta_satisfactions_sat_a.is_empty() || !sats.parked.is_empty() {
            // perform the update
            let res = insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq);
            if !res.is_empty() {
                result.push((valuation.clone(), res));
            }
        }
    }
    result
}

fn insert_alpha_sats_update(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    // perform the update
    let new_interval_ind = match new_interval {
        Literal(a) => {
            if a > 0 { Interval(a-1, a) } else { Literal(a) }
        }
        Interval(a, b) => {
            let low = if a > 0 {a-1} else { a };
            Interval(low, b)
        }
    };
    let ind_a_op = sats.relevant_sats_a_b(new_interval_ind);
    let park_a_op = sats.relevant_sats_parked_a_b(new_interval_ind);
    if ind_a_op.is_none() && park_a_op.is_none() {
        return vec![];
    }

    if ind_a_op.is_some() && sats.beta_satisfactions_sat_a.len() == 1 && sats.parked.is_empty() {
        return insert_alpha_sats_update_simple(sats, new_interval, interval, obs_seq);
    }

    if park_a_op.is_some() && sats.beta_satisfactions_sat_a.is_empty() && sats.parked.len() > 0 {
        let mut res = Vec::new();
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
        return res;
    }

    let mut res = Vec::new();
    if park_a_op.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    if ind_a_op.is_none() {
        return res;
    }

    let (lower_ind, upper_ind) = if park_a_op.is_none() {
        ind_a_op.unwrap()
    } else {
        match sats.relevant_sats_a_b(new_interval) {
            None => {(1,0)} // evaluates to empty range
            Some(res) => {res}
        }
    };

    //println!(" Compute updates");
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind {
        let sat = sats.beta_satisfactions_sat_a.get(index).unwrap();
        if sat.prev_tp == sat.current_tp {
            if let Some((new_lower, new_upper)) = insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index) {
                pending_updates.push((index, new_lower, new_upper));
            }
        } else {
            if let Some((new_lower, new_upper)) = insert_alpha_sats_update_multiple_2(sats, new_interval, interval, obs_seq, index) {
                pending_updates.push((index, new_lower, new_upper));
            }
        }
    }

    if pending_updates.is_empty() {
        return res
    }

    let mut results = perform_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn perform_updates(sats: &mut SatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        let mut new_beta = sats.beta_satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();

        // first merge with successors and if touches_pred merge with pred as last step
        let touches_pred = if adjusted_beta_index > 0 {
            if let Some(pred) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index-1) {
                pred.highest_out >= new_lowest || pred.highest_out+1 >= new_lowest
            } else { false }
        } else { false };

        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index+1) {
            let overlap = new_highest >= succ.lowest_out || new_highest+1 == succ.lowest_out;
            if !overlap {
                dprintln("    No overlap".to_string());
                // case 1 no overlap output data adjust new_highest
                if (new_lowest < new_beta.lowest_out) && !touches_pred {
                    results.push(new_lowest..new_beta.lowest_out);
                    new_beta.lowest_out = new_lowest;
                }

                if new_highest > new_beta.highest_out {
                    results.push(new_beta.highest_out+1..new_highest+1);
                    new_beta.highest_out = new_highest;
                }

                beta_update = true;
                update_counter += 1;
            } else {
                if (new_lowest < new_beta.lowest_out) && !touches_pred {
                    results.push(new_lowest..new_beta.lowest_out);
                    new_beta.lowest_out = new_lowest;
                }

                results.push(new_beta.highest_out+1..succ.lowest_out);
                succ.lowest_out = new_beta.lowest_out;
                succ.lowest_seq = min(succ.lowest_seq, new_beta.lowest_seq);
                succ.prev_tp = min(succ.prev_tp, new_beta.prev_tp);
                remove = true;

                off_set += 1;
                if let Some((_, _, next_highest)) = pending_updates.get(update_counter+1) {
                    if *next_highest > succ.highest_out {
                        update_counter += 1;
                    } else {
                        update_counter += 2;
                    }
                } else {
                    update_counter += 2;
                }
            }
        } else {
            if (new_lowest < new_beta.lowest_out) && !touches_pred {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }

            if new_highest > new_beta.highest_out {
                if new_highest > new_beta.highest_seq {
                    results.push(new_beta.highest_out+1..new_beta.highest_seq+1);
                    new_beta.highest_out = new_beta.highest_seq;
                } else {
                    results.push(new_beta.highest_out+1..new_highest+1);
                    new_beta.highest_out = new_highest;
                }
            }

            beta_update = true;
            update_counter += 1;
        }


        if touches_pred {
            if beta_update {
                sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
                sats.beta_satisfactions_sat_a[adjusted_beta_index] = new_beta;
            }

            if remove {
                sats.beta_satisfactions_sat_a.remove(adjusted_beta_index);
                remove = false;
            }

            let mut succ = sats.beta_satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();

            let mut remove_stack = Vec::new();
            let mut ind = adjusted_beta_index-1;
            let mut local_off_set = 0;
            loop {
                if let Some(pred) = sats.beta_satisfactions_sat_a.get(ind) {
                    let touches = pred.highest_out >= new_lowest || pred.highest_out+1 >= new_lowest;
                    let overreaches = new_lowest < pred.lowest_out;
                    if touches && overreaches {
                        remove_stack.push(sats.beta_satisfactions_sat_a.remove(ind));
                        local_off_set += 1;
                    } else if touches {
                        remove_stack.push(sats.beta_satisfactions_sat_a.remove(ind));
                        local_off_set += 1;
                        break
                    } else {
                        break
                    }
                }
                if ind == 0 {
                    break
                } else {
                    ind -= 1
                }
            }

            remove_stack.reverse();
            if remove_stack.len() == 1 {
                let lowest_pred = remove_stack.remove(0);
                if lowest_pred.lowest_out > new_lowest {
                    results.push(new_lowest..lowest_pred.lowest_out);
                    succ.lowest_out = new_lowest;
                } else {
                    if lowest_pred.highest_out+1 == succ.lowest_out {
                        results.push(new_lowest..new_lowest+1);
                    } else {
                        results.push(lowest_pred.highest_out+1..succ.lowest_out);
                    }
                    succ.lowest_out = lowest_pred.lowest_out;
                }

                succ.prev_tp = lowest_pred.prev_tp;
                succ.lowest_seq = lowest_pred.lowest_seq;
            } else {
                let mut lowest_pred = remove_stack.remove(0);
                if lowest_pred.lowest_out < new_lowest {
                    results.push(new_lowest..lowest_pred.lowest_out);
                    lowest_pred.lowest_out = new_lowest;
                }

                for f_pred in remove_stack {
                    results.push(lowest_pred.highest_out+1..f_pred.lowest_out);
                    lowest_pred.current_tp = f_pred.current_tp;
                    lowest_pred.highest_out = f_pred.highest_out;
                }

                results.push(lowest_pred.highest_out..succ.lowest_out+1);
                succ.prev_tp = lowest_pred.prev_tp;
                succ.lowest_out = lowest_pred.lowest_out;
                succ.lowest_seq = lowest_pred.lowest_seq;
            }

            off_set += local_off_set;
            let index = adjusted_beta_index-(local_off_set as usize);
            sats.beta_satisfactions_sat_a[index] = succ;
        } else {
            if beta_update {
                sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
                sats.beta_satisfactions_sat_a[adjusted_beta_index] = new_beta;
            }

            if remove {
                sats.beta_satisfactions_sat_a.remove(adjusted_beta_index);
                remove = false;
            }
        }
    }
    results
}


fn insert_alpha_sats_unpark(sats: &mut SatsA, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };

            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq < upper {
                sat.highest_seq = upper;
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        if new_low <= sat.highest_seq {
                            if new_low > sat.lowest_out {
                                sat.lowest_out = new_low;
                                sat.highest_out = new_low;
                                sat.init = true;
                            }
                        }

                        if new_up <= sat.highest_seq {
                            sat.highest_out = new_up;
                            if !sat.init {
                                sat.lowest_out = new_up;
                            }
                            sat.init = true;
                        } else {
                            if sat.highest_seq > sat.highest_out {
                                sat.highest_out = sat.highest_seq;
                                if !sat.init {
                                    sat.lowest_out = sat.highest_seq;
                                }
                                sat.init = true;
                            }
                        }
                    }

                    if sat.init {
                        to_remove.push(index);
                    }
                }
            }
        }
    }

    let mut offset = 0;
    for index in to_remove {
        let new_sat = sats.parked.remove(index-offset);
        pending_updates.push(new_sat);
        offset += 1;
    }

    pending_updates
}

fn insert_alpha_sats_update_simple(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(0) {
       let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        if sat.highest_seq < upper && (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) {
            sat.highest_seq = upper;
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        res.push(sat.highest_out + 1..sat.highest_seq + 1);
                        sat.highest_out = sat.highest_seq;
                    } else {
                        res.push(sat.highest_out + 1..new_up + 1);
                        sat.highest_out = new_up;
                    }
                }

                if new_low < sat.lowest_out {
                    res.push(new_low..sat.lowest_out);
                    sat.lowest_out = new_low;
                }
            }
        }
    }
    res
}

fn insert_alpha_sats_update_multiple(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower || (sat.highest_seq >= lower && sat.highest_seq < upper);
        if (sat.highest_seq < upper || sat.lowest_out > lower) && connects {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.highest_seq = upper;
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        upper_op = Some(sat.highest_seq);
                    } else {
                        upper_op = Some(new_up);
                    }
                }

                if new_low < sat.lowest_out {
                    lower_op = Some(new_low);
                }
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_sats_update_multiple_2(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower || (sat.highest_seq >= lower && sat.highest_seq < upper);
        if (sat.highest_seq < upper || sat.lowest_out > lower) && connects {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.highest_seq = upper;
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        upper_op = Some(sat.highest_seq);
                    } else {
                        upper_op = Some(new_up);
                    }
                }

                if new_low < sat.lowest_out {
                    lower_op = Some(new_low);
                }
            }

            if let Some((new_low, _new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
                if new_low < sat.lowest_out {
                    lower_op = Some(new_low);
                }
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<(usize, usize)> {
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        _ => { None }
    }
}



pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequenceA, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        let new_interval_op = beta_alpha.satisfactions.get(tp);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if !sats.beta_satisfactions_sat_a.is_empty() || !sats.parked.is_empty(){
                let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
            }
        }
    }
    result
}

fn update_time_sats(sats: &mut SatsA, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    if new_interval_op.is_none() {
        return vec![]
    }

    let relevant_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
    let new_interval = new_interval_op.unwrap();
    let range_opt = sats.relevant_sats_a_b(relevant_interval);
    let parked_opt = sats.relevant_sats_parked_a_b(relevant_interval);
    if range_opt.is_none() && parked_opt.is_none() {
        return vec![]
    }

    if sats.beta_satisfactions_sat_a.is_empty() && parked_opt.is_some() && sats.parked.len() > 0 {
        let mut res = Vec::new();
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        for sat in insert_time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
        return res
    }

    if sats.beta_satisfactions_sat_a.len() == 1 && sats.parked.is_empty() {
        return time_update(sats, interval, obs_seq, 0 )
    }

    //unpark and insert
    let mut res = Vec::new();
    if parked_opt.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        for sat in time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    let (lower_ind, upper_ind) = if parked_opt.is_none() {
        range_opt.unwrap()
    } else {
        match sats.relevant_sats_a_b(new_interval) {
            None => {(1,0)} // evaluates to empty range
            Some(res) => {res}
        }
    };

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some((new_lower, new_upper)) = time_update_vals(sats, interval, obs_seq, index) {
            pending_updates.push((index, new_lower, new_upper));
        }
    }

    if pending_updates.is_empty() {
        return res
    }

    let mut results = perform_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn time_update(sats: &mut SatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        if sat.prev_tp == sat.current_tp {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                if new_low < sat.lowest_out {
                    result.push(new_low..sat.lowest_out);
                    sat.lowest_out = new_low;
                }

                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        result.push(sat.highest_out + 1..sat.highest_seq + 1);
                        sat.highest_out = sat.highest_seq;
                    } else {
                        result.push(sat.highest_out + 1..new_up + 1);
                        sat.highest_out = new_up;
                    }
                }
            }
        } else {
            // handle prev tp and current tp
            let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
            let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

            match (prev_opt, curr_opt) {
                (Some((prev_new_low, prev_new_up)), Some((curr_new_low, curr_new_up))) => {
                    let mut tmp_res = Vec::new();
                    if prev_new_low <= sat.highest_seq && prev_new_low < sat.lowest_out {
                        tmp_res.push(prev_new_low..sat.lowest_out);
                        sat.lowest_out = prev_new_low;
                    }

                    if curr_new_low <= sat.highest_seq && curr_new_low < sat.lowest_out {
                        tmp_res.push(curr_new_low..sat.lowest_out);
                        sat.lowest_out = curr_new_low;
                    }

                    let prev_new_up = if prev_new_up > sat.highest_seq { sat.highest_seq } else { prev_new_up };
                    if prev_new_up <= sat.highest_seq && prev_new_up > sat.highest_out {
                        tmp_res.push(sat.highest_out + 1..prev_new_up + 1);
                        sat.highest_out = prev_new_up;
                    }

                    let curr_new_up = if curr_new_up > sat.highest_seq { sat.highest_seq } else { curr_new_up };
                    if curr_new_up <= sat.highest_seq && curr_new_up > sat.highest_out {
                        tmp_res.push(sat.highest_out + 1..curr_new_up + 1);
                        sat.highest_out = curr_new_up;
                    }

                    if tmp_res.len() > 1 {
                        result.append(&mut merge_ranges(tmp_res))
                    } else {
                        result.append(&mut tmp_res)
                    }
                }
                (Some((new_low, new_up)), None) |
                (None, Some((new_low, new_up))) => {
                    if new_low <= sat.highest_seq && new_low < sat.lowest_out {
                        result.push(new_low..sat.lowest_out);
                        sat.lowest_out = new_low;
                    }

                    let new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    if new_up <= sat.highest_seq && new_up > sat.highest_out {
                        result.push(sat.highest_out + 1..new_up + 1);
                        sat.highest_out = new_up;
                    }
                }
                (_, _) => {}
            }
        }
    }
    result
}

fn time_update_vals(sats: &mut SatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        if sat.prev_tp == sat.current_tp {
            let mut l = None;
            let mut r = None;
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                if new_low < sat.lowest_out {
                    l = Some(new_low);
                }

                if new_up > sat.highest_out {
                    r = Some(new_up);
                }
            }

            return match (l, r) {
                (Some(x), Some(y)) => Some((x,y)),
                (Some(x), None) | (None, Some(x)) => Some((x,x)),
                (_,_) => None
            }
        } else {
            // handle prev tp and current tp
            let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
            let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

            let mut ll = None;
            let mut lr = None;
            let mut ul = None;
            let mut ur = None;

            return match (prev_opt, curr_opt) {
                (Some((prev_new_low, prev_new_up)), Some((curr_new_low, curr_new_up))) => {
                    if prev_new_low <= sat.highest_seq && prev_new_low < sat.lowest_out {
                        ll = Some(prev_new_low);
                    }

                    if curr_new_low <= sat.highest_seq && curr_new_low < sat.lowest_out {
                        ul = Some(curr_new_low);
                    }

                    let prev_new_up = if prev_new_up > sat.highest_seq { sat.highest_seq } else { prev_new_up };
                    if prev_new_up <= sat.highest_seq && prev_new_up > sat.highest_out {
                        lr = Some(prev_new_up);
                    }

                    let curr_new_up = if curr_new_up > sat.highest_seq { sat.highest_seq } else { curr_new_up };
                    if curr_new_up <= sat.highest_seq && curr_new_up > sat.highest_out {
                        ur = Some(curr_new_up);
                    }

                    let lower = match (ll, lr) {
                        (Some(x), Some(y)) => Some(min(x,y)),
                        (Some(x), None) | (None, Some(x)) => Some(x),
                        (_, _) => None
                    };

                    let upper = match (ul, ur) {
                        (Some(x), Some(y)) => Some(max(x,y)),
                        (Some(x), None) | (None, Some(x)) => Some(x),
                        (_, _) => None
                    };

                    match (lower, upper) {
                        (Some(x), Some(y)) => Some((x,y)),
                        (Some(x), None) | (None, Some(x)) => Some((x,x)),
                        (_,_) => None
                    }
                }
                (Some((new_low, new_up)), None) |
                (None, Some((new_low, new_up))) => {
                    if new_low <= sat.highest_seq && new_low < sat.lowest_out {
                        ll = Some(new_low);
                    }

                    let new_up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    if new_up <= sat.highest_seq && new_up > sat.highest_out {
                        lr = Some(new_up);
                    }

                    match (ll, lr) {
                        (Some(x), Some(y)) => Some((x,y)),
                        (Some(x), None) | (None, Some(x)) => Some((x,x)),
                        (_,_) => None
                    }
                }
                (_, _) => {None}
            }
        }
    } else {
        None
    }
}

fn insert_time_sats_unpark(sats: &mut SatsA, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };

            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq <= upper {
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    sat.highest_seq = upper;
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        if new_low <= sat.highest_seq && new_low > sat.lowest_out {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_low;
                            sat.init = true;
                        }

                        if new_up <= sat.highest_seq {
                            sat.highest_out = new_up;
                            if !sat.init {
                                sat.lowest_out = new_up;
                            }
                            sat.init = true;
                        } else {
                            if sat.highest_seq > sat.highest_out {
                                sat.highest_out = sat.highest_seq;
                                if !sat.init {
                                    sat.lowest_out = sat.highest_seq;
                                }
                                sat.init = true;
                            }
                        }
                    }

                    if sat.init {
                        to_remove.push(index);
                    }
                }
            }
        }
    }

    let mut offset = 0;
    for index in to_remove {
        let new_sat = sats.parked.remove(index-offset);
        pending_updates.push(new_sat);
        offset += 1;
    }

    pending_updates
}

fn merge_ranges(ranges: Vec<Range<usize>>) -> Vec<Range<usize>> {
    let mut merged_ranges = Vec::new();
    let mut current_range = ranges[0].clone();

    for range in ranges.iter().skip(1) {
        // Check if current range overlaps or is adjacent to the next range
        if current_range.end > range.start - 1 {
            // Merge the ranges by extending the end of the current range
            current_range.end = current_range.end.max(range.end.clone());
        } else {
            // No overlap, push the current range and start a new one
            merged_ranges.push(current_range);
            current_range = range.clone();
        }
    }

    // Push the last range
    merged_ranges.push(current_range);

    merged_ranges
}

fn time_sats_unpark(sats: &mut SatsA, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };

            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq <= upper {
                sat.highest_seq = upper;
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        if new_low <= sat.highest_seq && new_low > sat.lowest_out {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_low;
                            sat.init = true;
                        }

                        if new_up <= sat.highest_seq {
                            sat.highest_out = new_up;
                            if !sat.init {
                                sat.lowest_out = new_up;
                            }
                            sat.init = true;
                        } else {
                            if sat.highest_seq > sat.highest_out {
                                sat.highest_out = sat.highest_seq;
                                if !sat.init {
                                    sat.lowest_out = sat.highest_seq;
                                }
                                sat.init = true;
                            }
                        }
                    }

                    if sat.init {
                        to_remove.push(index);
                    }
                }
            }
        }
    }

    let mut offset = 0;
    for index in to_remove {
        let new_sat = sats.parked.remove(index-offset);
        pending_updates.push(new_sat);
        offset += 1;
    }

    pending_updates
}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequenceA, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    beta_alpha.subscribers.retain(|_, betas| {
        let mut remove = false;
        if let Some(beta) = betas.beta_satisfactions_sat_a.get(0) {
            if beta.current_tp <= frontier_tp && beta.highest_seq < frontier_tp {
                remove = true;
            } else {
                if beta.current_tp <= frontier_tp && beta.highest_out <= frontier_tp {
                    if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.current_tp) {
                        let max_relevant_ts = beta_ts + beta_alpha.interval.get_raw_end();
                        let relevant_tp = beta.highest_out+1;
                        if let InfinityIntervalsReturn::Literal(upper_ts) = obs_seq.associated_interval_tp(relevant_tp) {
                            if max_relevant_ts < upper_ts {
                                remove = true;
                            }
                        }
                    }
                }
            }
        }

        if remove {
            let _ = betas.beta_satisfactions_sat_a.remove(0);
        }

        !(betas.beta_satisfactions_sat_a.is_empty() && betas.parked.is_empty())
    });

    let mut flag = false;
    let mut min_tp = 0usize;
    for (_, beta) in beta_alpha.subscribers.iter() {
        if let Some(beta) = beta.beta_satisfactions_sat_a.get(0) {
            if !flag {
                min_tp = beta.prev_tp;
                flag = true;
            } else {
                min_tp = min(min_tp, beta.prev_tp);
            }
        }
    }

    if flag && min_tp > 0{
        beta_alpha.satisfactions.clean_up(min_tp-1);
    }

    !(beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty())
}