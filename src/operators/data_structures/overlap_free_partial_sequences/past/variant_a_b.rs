use std::cmp::{max, min};
use std::collections::{BTreeSet};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequenceA, SatsA, SearchableSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::collect_compressed_intervals_ab;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{SatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::CompressedUpdateVariantab::{Compressed, Uncompressed};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};



pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) { if sats.timepoints.contains(&tp) { return (valuation, vec![]) } }
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    //println!("BETA ==> SAT   {:?}", sat);
    //println!("BETA ==> After  SATS  {:?}", beta_alpha.subscribers.get(&valuation));
    let x = insert_into_sats(beta_alpha, valuation.clone(), sat);
    //println!("BETA ==> Before SATS  {:?}", beta_alpha.subscribers.get(&valuation).unwrap().beta_satisfactions_sat_a);
    x
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> SatA {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end()) {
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
                        _ => { init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false) }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end()) {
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
                        _ => { init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false) }
                    }
                }
                _ => { init_sat_a(tp, tp, tp, seq_up as usize, tp, false) }
            }
        }
        Literal(_) => { init_sat_a(tp, tp, tp, tp, tp, false) }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequenceA, valuation: Valuation, sat: SatA) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        // insert or park into existing sats
        sats.timepoints.insert(sat.current_tp);
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        let res = if sat.init { insert_into_satisfactions(sats, sat) } else { insert_into_park(sats, sat) };
        (valuation, res)
    } else {
        //create new sats and either park or insert new sat
        let tps = BTreeSet::from([sat.current_tp]);
        if sat.init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = SatsA {
                timepoints: tps, parked: vec![], min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp), beta_satisfactions_sat_a: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![res])
        } else {
            let new_sats = SatsA {
                timepoints: tps, beta_satisfactions_sat_a: vec![],
                min_tp: Some(sat.current_tp), max_tp: Some(sat.current_tp), parked: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![])
        }
    }
}

fn insert_into_park(sats: &mut SatsA, sat: SatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() { sats.parked.push(sat); } else {
        sats.parked.insert(find_index_sat_a(&sats.parked, sat.current_tp).unwrap(), sat);
    }
    vec![]
}

fn insert_into_satisfactions(sats: &mut SatsA, sat: SatA) -> Vec<Range<usize>> {
    //park or insert
    if sats.beta_satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        //println!(" Case 1");
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.push(sat);
        return res
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.beta_satisfactions_sat_a, sat.current_tp);
    let (pred_overlap, succ_overlap) = match (opt_pred, opt_succ) {
        (Some(pred_ind), Some(succ_ind)) => {
            let highest = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;

            let lowest = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (pred_overlap, succ_overlap)
        }
        (None, Some(succ_ind)) => {
            let lowest = sats.beta_satisfactions_sat_a.get(succ_ind).unwrap().lowest_out;
            let succ_overlap = sat.highest_out >= lowest || sat.highest_out+1 >= lowest;
            (false, succ_overlap)
        }
        (Some(pred_ind), None) => {
            let highest = sats.beta_satisfactions_sat_a.get(pred_ind).unwrap().highest_out;
            let pred_overlap = highest >= sat.lowest_out || highest+1 == sat.lowest_out;
            (pred_overlap, false)
        }
        (None, None) => (false, false)
    };

    return if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        //println!(" Case 2\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        let index = if opt_succ.is_some() { opt_succ.unwrap() } else { opt_pred.unwrap()+1 };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        //println!(" Case 3\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        //println!(" Case 4\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        //println!(" Case 5\n  {:?}\n  {:?}", sat, sats.beta_satisfactions_sat_a);
        insert_handle_pred_succ(sats, sat.highest_out, opt_pred.unwrap(), opt_succ.unwrap())
    };
}

fn insert_handle_pred_succ(betas: &mut SatsA, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.beta_satisfactions_sat_a.get(succ_index).unwrap().clone();
    let mut new_elem = betas.beta_satisfactions_sat_a.remove(pred_index);

    let mut res = vec![new_elem.highest_out+1..succ.lowest_out];

    // succ_index is shifted one left !remember
    let (remove_stack, _, _) = remove_loop(betas, pred_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out+1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.current_tp  = next_succ.current_tp;
        curr_succ.highest_seq = next_succ.highest_seq;
    }

    if curr_succ.highest_out < highest {
        res.push(curr_succ.highest_out+1..highest+1);
        new_elem.highest_out = highest;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
    };

    new_elem.highest_seq = max(curr_succ.highest_seq, highest);
    new_elem.current_tp  = max(curr_succ.current_tp, new_elem.current_tp);

    if !betas.beta_satisfactions_sat_a.is_empty() {
        if pred_index == betas.beta_satisfactions_sat_a.len() {
            betas.beta_satisfactions_sat_a.push(new_elem);
        } else {
            betas.beta_satisfactions_sat_a.insert(pred_index, new_elem);
        }
    } else {
        betas.beta_satisfactions_sat_a.insert(0, new_elem);
    }

    res
}
// assumption sat.highest_out <= sat.highest_seq
fn insert_handle_pred(betas: &mut SatsA, sat: SatA, index: usize) -> Vec<Range<usize>> {
    let pred = betas.beta_satisfactions_sat_a.get_mut(index).unwrap();
    let mut res = Vec::with_capacity(2);

    if sat.lowest_out < pred.lowest_out {
        res.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
    }

    pred.current_tp = max(pred.current_tp, sat.current_tp);


    if pred.highest_out < sat.highest_out {
        res.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out
    }

    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    res
}

fn insert_handle_succ(betas: &mut SatsA, sat: SatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
    }

    for next_succ in remove_loop(betas, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.current_tp  = next_succ.current_tp;
        succ.highest_out = next_succ.highest_out;
        succ.highest_seq = next_succ.highest_seq;
    }

    if succ.current_tp < sat.current_tp {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.current_tp = sat.current_tp;
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    // lower current tp but higher out
    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);

    betas.beta_satisfactions_sat_a[index] = succ;
    ranges
}

fn remove_loop(betas: &mut SatsA, index: usize, highest_out: usize) -> (Vec<SatA>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions_sat_a.get(index) {
            let overlap = highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out;
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }
    (remove_stack, off_set, update_counter)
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
        Literal(a) => { if a > 0 { Interval(a-1, a) } else { Literal(a) } }
        Interval(a, b) => { Interval(if a > 0 {a-1} else { a }, b) }
    };

    let ind_a_op  = sats.relevant_sats_a_b(new_interval_ind);
    let park_a_op = sats.relevant_sats_parked_a_b(new_interval_ind);
    if ind_a_op.is_none() && park_a_op.is_none() { return vec![]; }

    let mut res = Vec::new();
    if park_a_op.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    if ind_a_op.is_none() { return res; }

    let (lower_ind, upper_ind) = if park_a_op.is_none() {
        ind_a_op.unwrap()
    } else {
        sats.relevant_sats_a_b(new_interval).unwrap_or((1,0))
    };

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind {
        let sat = sats.beta_satisfactions_sat_a.get(index).unwrap();
        if sat.prev_tp == sat.current_tp {
            if let Some((new_lower, new_upper)) = insert_alpha_sats_update_same_tp(sats, new_interval, interval, obs_seq, index) {
                pending_updates.push((index, new_lower, new_upper));
            }
        } else {
            if let Some((new_lower, new_upper)) = insert_alpha_sats_update_different_tp(sats, new_interval, interval, obs_seq, index) {
                pending_updates.push((index, new_lower, new_upper));
            }
        }
    }

    if pending_updates.is_empty() { return res }

    let mut results = perform_alpha_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn insert_alpha_sats_unpark(sats: &mut SatsA, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();

    let (lower, upper) = match new_interval {
        Literal(a) => { (a as usize, a as usize) }
        Interval(a, b) => { (a as usize, b as usize) }
    };

    for index in lower_ind..upper_ind+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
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

fn insert_alpha_sats_update_same_tp(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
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

fn insert_alpha_sats_update_different_tp(sats: &mut SatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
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
            match obs_seq.associated_interval_ts_exact(beta_ts + interval.get_raw_start(), beta_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            match obs_seq.associated_interval_ts_exact(up_ts + interval.get_raw_start(), low_ts + interval.get_raw_end()) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        _ => { None }
    }
}

fn perform_alpha_updates(sats: &mut SatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let (remove_stack, new_off_set, new_update_counter) = remove_loop(sats, adjusted_beta_index + 1, new_highest);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        let new_beta = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if remove_stack.is_empty() { update_counter += 1; }

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}





pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequenceA, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        let new_interval_op = beta_alpha.satisfactions.get(tp);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if !sats.beta_satisfactions_sat_a.is_empty() || !sats.parked.is_empty() {
                //println!("TIME ==> Before SATS   {:?}", sats.beta_satisfactions_sat_a);
                let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
                //println!("TIME ==> After SATS   {:?}", sats.beta_satisfactions_sat_a);
            }
        }
    }
    result
}

fn update_time_sats(sats: &mut SatsA, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    if let Some(new_interval) = new_interval_op {
        let relevant_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
        let range_opt = sats.relevant_sats_a_b(relevant_interval);
        let parked_opt = sats.relevant_sats_parked_a_b(relevant_interval);

        if range_opt.is_none() && parked_opt.is_none() { return vec![] }

        //unpark and insert
        let mut res = Vec::new();
        if parked_opt.is_some() && sats.parked.len() > 0 {
            let (lower_ind, upper_ind) = parked_opt.unwrap();
            for sat in time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
                res.append(&mut insert_into_satisfactions(sats, sat));
            }
        }

        let (lower_ind, upper_ind) = if parked_opt.is_none() { range_opt.unwrap() } else {
            sats.relevant_sats_a_b(new_interval).unwrap_or((1,0))
        };

        let mut pending_updates_raw = Vec::with_capacity((lower_ind..upper_ind).len());
        for index in lower_ind..upper_ind+1 {
            if let Some((new_lower, new_upper)) = time_update_sats(sats, interval, obs_seq, index) {
                pending_updates_raw.push((index, new_lower, new_upper));
            }
        }

        if pending_updates_raw.is_empty() { return res }
        //println!("TIME ==> Before PENDING {:?}", pending_updates_raw);

        let (pending_updates, mut decompression_results) = compressed_updates(pending_updates_raw, sats);

        if pending_updates.is_empty() { return decompression_results }
        //println!("TIME ==> PENDING {:?}", pending_updates);

        let mut results = perform_time_updates(sats, pending_updates);
        results.append(&mut decompression_results);
        results.append(&mut res);
        results
    } else { vec![] }
}

fn compressed_updates(pending_updates_raw: Vec<(usize, usize, usize)>, betas: &mut SatsA) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.beta_satisfactions_sat_a.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest_out+1..sat.lowest_out);
                    first.current_tp  = sat.current_tp;
                    first.highest_out = sat.highest_out;
                    first.highest_seq = sat.highest_seq;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest_out+1..succ.lowest_out);
                succ.prev_tp    = first.prev_tp;
                succ.lowest_out = first.lowest_out;
                succ.lowest_seq = first.lowest_seq;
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

fn time_update_sats(sats: &mut SatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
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
                sat.highest_seq = max(upper, sat.highest_seq);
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

fn remove_loop_time(betas: &mut SatsA, index: usize, highest_out: usize, highest_seq: usize) -> (Vec<SatA>, usize, usize) {
    let mut remove_stack = Vec::new();
    let mut update_counter = 0usize;
    let mut off_set = 0usize;
    let mut highest_seq = highest_seq;
    loop {
        if let Some(next_succ) = betas.beta_satisfactions_sat_a.get(index) {
            let overlap = (highest_seq >= next_succ.lowest_seq || highest_seq+1 >= next_succ.lowest_seq)
                && (highest_out >= next_succ.lowest_out || highest_out+1 == next_succ.lowest_out);
            let higher = highest_out > next_succ.highest_out;
            if !overlap {
                break
            } else if overlap && !higher {
                highest_seq = next_succ.highest_seq;
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
                break
            } else {
                highest_seq = next_succ.highest_seq;
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(index));
                update_counter += 1;
                off_set += 1;
            }
        } else {
            break
        }
    }

    (remove_stack, off_set, update_counter)
}

fn perform_time_updates(sats: &mut SatsA, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0isize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest  = range.start;
        let new_highest = range.end;
        let adjusted_beta_index_raw = beta_index as isize - off_set;
        let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

        let highest_seq = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap().clone().highest_seq;
        let (remove_stack, new_off_set, new_update_counter) = remove_loop_time(sats, adjusted_beta_index+1, new_highest, highest_seq);
        off_set += new_off_set as isize;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        // might be out of bounds after modifying the vector add check
        let new_beta = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index).unwrap();
        //println!("Remove stack {:?}", remove_stack);

        //println!("  New beta {:?}", new_beta);
        //println!("   new lowest {:?}   new upper {:?}", new_lowest, new_highest);

        for next_succ in remove_stack {
            //println!("      loop");
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            //println!("    new lowest");
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if new_beta.highest_out < new_highest && new_highest <= new_beta.highest_seq {
            //println!("    new highest");
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }

    //println!("results {:?}", results);
    results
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