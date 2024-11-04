use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::constants::dprintln;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence, Sats, SearchableSats};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::Sat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

// insert beta
// beta, time point,
pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    dprintln(format!("Beta Insert {:?}   @{tp}", valuation));
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, vec![0..0])
        }
    }

    if beta_alpha.subscribers.get(&valuation).is_some() {
        dprintln(format!("  Before {}\n", beta_alpha.subscribers.get(&valuation).unwrap()));
    } else {
        dprintln(format!("  No Before"));
    }
    dprintln(format!("  PSeq: {:?}", beta_alpha.satisfactions.satisfactions));
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(beta_alpha, tp);
    dprintln(format!("  Relevant Seq {:?}", relevant_seq));
    dprintln(format!("  Obs_seq {:?}", obs_seq.observations));

    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    dprintln(format!("  Sat: {:?}", sat));

    let x = insert_into_sats(beta_alpha, valuation.clone(), sat);
    dprintln(format!("{:?} -> {:?}\n", x.0, x.1));
    dprintln(format!("{}", beta_alpha.subscribers.get(&valuation).unwrap()));
    x
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Sat0 {
    //println!("Func: insert_beta_compute_sat");
    //println!("   Obs_seq: {:?}\n   Interval {:?}", obs_seq.observations, interval);
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            //println!("      Interval");
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    let lower_bound_ts = beta_ts + interval.get_raw_start();
                    let upper_bound_ts = beta_ts + interval.get_raw_end();
                    //println!("      Case Literal [{:?},{:?}]", lower_bound_ts, upper_bound_ts);
                    match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            //println!("        1");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        }
                        InfinityIntervalsReturn::Interval(_a, b) => {
                            //println!("        2");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        }
                        _ => {
                            //println!("        3");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp)
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                    let fst_upper_bound_ts = low_ts + interval.get_raw_end();
                    //println!("      Case Interval [{:?},{:?}]", snd_lower_bound_ts, fst_upper_bound_ts);
                    match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            //println!("        1");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        }
                        InfinityIntervalsReturn::Interval(_a, b) => {
                            //println!("        2");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, min(seq_up as usize, b))
                        }
                        _ => {
                            //println!("        3");
                            init_sat_0(tp, seq_low as usize, tp, seq_up as usize, tp)
                        }
                    }
                }
                _ => {
                    init_sat_0(tp, tp, tp, seq_up as usize, tp)
                }
            }
        }
        Literal(_) => {
            //println!("      Literal");
            init_sat_0(tp, tp, tp, tp, tp)
        }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, sat: Sat0) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        sats.timepoints.insert(sat.tp);
        sats.min_tp = min_tp(sats.min_tp, sat.tp);
        sats.max_tp = max_tp(sats.max_tp, sat.tp);
        (valuation, insert_into_satisfactions(sats, sat))
    } else {
        let res = sat.lowest_out..sat.highest_out+1;
        let tps = BTreeSet::from([sat.tp]);
        let new_sats = Sats {
            timepoints: tps,
            parked: vec![],
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            beta_satisfactions_sat_0: vec![sat],
            beta_satisfactions_sat_a: vec![],
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut Sats, sat: Sat0) -> Vec<Range<usize>> {
    if sats.beta_satisfactions_sat_0.is_empty() {
        dprintln("Insert 1".to_string());
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions_sat_0.push(sat);
        return vec![res]
    }

    let (opt_pred, opt_succ) = find_neighbours_sat_0(&sats.beta_satisfactions_sat_0, sat.tp);

    let has_pred = opt_pred.is_some();
    let pred_overlap = if has_pred {
        let highest = sats.beta_satisfactions_sat_0.get(opt_pred.unwrap()).unwrap().highest_out;
        highest >= sat.lowest_out || highest+1 == sat.lowest_out
    } else { false };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = sats.beta_satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().lowest_out;
        sat.highest_out >= lowest || sat.highest_out+1 >= lowest
    } else { false };

    if !pred_overlap && !succ_overlap {
        dprintln("Insert 2".to_string());
        // trivial insert no overlap
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions_sat_0.insert(index, sat);
        vec![res]
    } else if pred_overlap && !succ_overlap {
        dprintln("Insert 3".to_string());
        let res = insert_handle_pred(sats, sat, opt_pred.unwrap(), true, false);
        vec![res]
    } else if !pred_overlap && succ_overlap {
        dprintln("Insert 4".to_string());
        insert_handle_succ(sats, sat, opt_succ.unwrap())
    } else {
        dprintln("Insert 5".to_string());
        let mut res = insert_handle_succ(sats, sat, opt_succ.unwrap());
        //println!(" Res {:?}", res);
        // get elem at opt_succ and pass those values to pred
        if let Some(pred) = sats.beta_satisfactions_sat_0.get(opt_pred.unwrap()) {
            let mut tmp_res = res.clone();
            for r in tmp_res.iter_mut() {
                if r.start <= pred.highest_out {
                    r.start = pred.highest_out+1;
                }
            }
            res = tmp_res;
        }

        let sat = sats.beta_satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().clone();
        insert_handle_pred(sats, sat, opt_pred.unwrap(), false, true);
        res
    }

}

fn insert_handle_pred(betas: &mut Sats, sat: Sat0, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.beta_satisfactions_sat_0.get_mut(index) {
        overlap = pred.tp >= sat.tp || pred.tp+1 == sat.tp || pred.highest_out >= sat.lowest_out || pred.highest_out+1 == sat.lowest_out;
        pred.tp = max(sat.tp, pred.tp);
        if output {
            range = pred.highest_out+1..sat.highest_out+1;
        }

        betas.min_tp = min_tp(betas.min_tp, pred.tp);
        betas.max_tp = max_tp(betas.max_tp, pred.tp);

        pred.highest_out = max(pred.highest_out, sat.highest_out);
        pred.lowest_out = min(pred.lowest_out, sat.lowest_out);

        pred.lowest_seq = min(pred.lowest_seq, sat.lowest_seq);
        pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    }

    if overlap && index+1 < betas.beta_satisfactions_sat_0.len() && is_succ {
        betas.beta_satisfactions_sat_0.remove(index+1);
    }

    range
}

fn insert_handle_succ(betas: &mut Sats, sat: Sat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.beta_satisfactions_sat_0.len();
    let mut succ = betas.beta_satisfactions_sat_0.get(index).unwrap().clone();
    //println!("Succ {:?}", succ);
    if sat.highest_out > succ.highest_out {
        //println!("  Case 1");
        let has_next = index <= beta_length-1;
        let initial_range = sat.lowest_out..succ.lowest_out;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        //println!("Insert Sat  {:?}\n", sat);
        if has_next {
            //println!("   has next");
            let i = index+1;
            //println!("Before {:?}", betas.beta_satisfactions_sat_0);
            loop {
                if let Some(next_succ) = betas.beta_satisfactions_sat_0.get(i) {
                    let overlap = sat.highest_out >= next_succ.lowest_out || sat.highest_out+1 == next_succ.lowest_out;
                    let higher = sat.highest_out > next_succ.highest_out;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.beta_satisfactions_sat_0.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.beta_satisfactions_sat_0.remove(i));
                    }
                } else {
                    break
                }
            }

            //println!("After {:?}", betas.beta_satisfactions_sat_0);
            //println!("Remove stack {:?}", remove_stack);
            let mut right_bound = succ.highest_out.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                //println!("Elem {:?}", elem);
                //println!("Succ before {:?}", succ);
                let gap_range = succ.highest_out+1..elem.lowest_out;
                ranges.push(gap_range);

                succ.tp = elem.tp;
                succ.highest_out = elem.highest_out;
                right_bound = elem.highest_out;
                succ.lowest_out = min(succ.lowest_out, elem.lowest_out);
                succ.lowest_seq = min(succ.lowest_seq, elem.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, elem.highest_seq);
                //println!("Succ after {:?}", succ);
            }

            if sat.lowest_out < succ.lowest_out {
                //println!("Sat  {:?}", sat);
                //println!("Succ {:?}", succ);
                succ.lowest_out = sat.lowest_out;
                succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
                //println!("ggggggggggggggggggg");
            }

            //println!("{:?} <= {:?}", right_bound, sat.highest_out);
            if right_bound <= sat.highest_out {
                //println!("last case");
                //println!("Sat  {:?}", sat);
                //println!("Succ {:?}", succ);
                let end_range = right_bound+1..sat.highest_out+1;
                ranges.push(end_range);
                succ.highest_out = max(succ.highest_out, sat.highest_out);
                succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
                //println!("After Succ {:?}\n", succ);
            }
        } else {
            //println!("   hasn't next");
            // add end range
            succ.lowest_out = sat.tp;
            let end_range = succ.highest_out+1..sat.highest_out+1;
            succ.highest_out = sat.highest_out;
            ranges.push(end_range);
            succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
            succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
        }
    } else {
        /*println!("  Case 2");
        println!("    Sat  {:?}", sat);
        println!("    Succ {:?}", succ);*/
        // initial range
        ranges.push(sat.tp..succ.lowest_out);
        succ.lowest_out = min(succ.lowest_out, sat.lowest_out);
        succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
        succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.beta_satisfactions_sat_0[index] = succ;
    ranges
}



// insert alpha
pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_interval_op = beta_alpha.satisfactions.insert(tp);
    if new_interval_op.is_none() {
        return vec![]
    }

    let new_interval = new_interval_op.unwrap();
    let mut result = Vec::with_capacity(4);
    dprintln(format!("  {:?}", beta_alpha.satisfactions.satisfactions));
    dprintln(format!("  Interval {:?}", new_interval));
    dprintln(format!("  Obsseq: {:?}", obs_seq.observations));
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        // find relevant entries
        if sats.beta_satisfactions_sat_0.len() > 0 {
            if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                dprintln(format!(" Before {}", sats));
                // perform the update
                let res = insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
                dprintln(format!(" After {}", sats));
            }
        }
    }
    //println!("  Result: {:?}\n", result);
    result
}

fn insert_alpha_sats_update(sats: &mut Sats, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    //println!(" Before {:?}", sats.beta_satisfactions_sat_0);
    if sats.beta_satisfactions_sat_0.len() == 1 {
        //println!("  Simple case");
        return insert_alpha_sats_update_simple(sats, new_interval, interval, obs_seq)
    }

    //println!("   Inside interval: {:?}", new_interval);
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    //println!("  Updates: {:?}", pending_updates);

    if pending_updates.is_empty() {
        return vec![]
    }

    //println!("  Updates: {:?}", pending_updates);

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        let beta = sats.beta_satisfactions_sat_0.get(adjusted_beta_index).unwrap().clone();
        //println!("  Beta: {:?}", beta);
        let mut new_beta = beta.clone();

        //println!("  New highest {:?}", new_highest);

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index+1) {
            // todo
            let overlap = (new_beta.highest_seq >= succ.lowest_seq || new_beta.highest_seq+1 >= succ.lowest_seq) && (new_highest >= succ.lowest_out || new_highest+1 == succ.lowest_out);
            if !overlap {
                //println!("    No overlap");
                // case 1 no overlap output data adjust new_highest
                results.push(new_beta.highest_out+1..new_highest+1);
                new_beta.highest_out = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                //println!("    Overlap");
                //over_extends = new_highest > succ.highest;
                results.push(new_beta.highest_out+1..succ.lowest_out);
                succ.lowest_out = beta.lowest_out;
                succ.lowest_seq = min(succ.lowest_seq, beta.lowest_seq);
                remove = true;
                off_set += 1;
                update_counter += 2;
            }
        } else {
            //println!("    Other");
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
            beta_update = true;
            update_counter += 1;
        }

        if beta_update {
            sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
            sats.beta_satisfactions_sat_0[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            sats.beta_satisfactions_sat_0.remove(adjusted_beta_index);
            remove = false;
        }
    }
    //println!(" After {:?}", sats.beta_satisfactions_sat_0);

    results
}

fn insert_alpha_sats_update_simple(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(0) {
        //println!("     Sat: {:?}", sat);
        //println!("     Interval: {:?}", new_interval);
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };
        //println!("     upper: {:?}", upper);

        //println!("     {:?} < {:?} => {:?}", sat.highest_seq, upper, sat.highest_seq < upper);
        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower;
        //println!("     {:?} >= {:?} || {:?} == {:?}  ==> {:?}", sat.lowest_seq, lower, sat.lowest_seq+1, lower, connects);
        if sat.highest_seq < upper && connects {
            sat.highest_seq = upper;
            if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        res.push(sat.highest_out + 1..sat.highest_seq + 1);
                        sat.highest_out = sat.highest_seq;
                    } else {
                        res.push(sat.highest_out + 1..new_up + 1);
                        sat.highest_out = new_up;
                    }
                }
            }
        }
    }

    //println!(" After {:?}", sats.beta_satisfactions_sat_0);
    return res
}

fn insert_alpha_sats_update_multiple(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(index) {
        //println!("  Sat {:?}", sat);
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        //println!("  low {:?}   upper {:?}", lower, upper);
        let connects = sat.tp >= lower || sat.tp+1 == lower;
        //println!("  high_seq {:?} < upper {:?} ==> {:?}", sat.tp, upper, sat.highest_seq < upper);
        //println!("  connects {:?} ==> tp {:?} >= lower {:?} || tp+1 {:?} == low {:?}", connects, sat.tp, lower, sat.tp+1, lower);
        if sat.highest_seq < upper && connects {
            sat.highest_seq = upper;
            if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_up > sat.highest_out {
                    let up = if new_up > sat.highest_seq { sat.highest_seq } else { new_up };
                    res = Some(up);
                }
            }
        }
    }

    //println!(" After {:?}", sats.beta_satisfactions_sat_0);
    res
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    //println!("\nFunc: insert_alpha_compute_sat");
    //println!("   Obs_seq: {:?}", obs_seq.observations);
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some(b) }
                InfinityIntervalsReturn::Interval(_a, b) => { Some(b) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            //println!("      Case Interval [{:?},{:?}]", snd_lower_bound_ts, fst_upper_bound_ts);
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some(b) }
                InfinityIntervalsReturn::Interval(_a, b) => { Some(b) }
                _ => { None }
            }
        }
        _ => { None }
    }
}


pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequence, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.beta_satisfactions_sat_0.len() > 0 {
                dprintln(format!(" PSEQ    {:?}", beta_alpha.satisfactions.satisfactions));
                dprintln(format!(" Obsseq: {:?}", obs_seq.observations));
                dprintln(format!(" Before {:?} -> Sats: {}", valuation, sats));
                //println!("Time {:?}", valuation);
                let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
               // println!(" After {:?} -> Sats: {}", valuation, sats);
            }
        }
    }
    //println!("  Result {:?}\n", result);
    result
}

fn update_time_sats(sats: &mut Sats, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>) -> Vec<Range<usize>> {
    //println!(" Before sats {:?}", sats.beta_satisfactions_sat_0);
    //println!(" Obs seq     {:?}", obs_seq.observations);
    let new_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
    let range_opt = sats.relevant_sats_0_b(new_interval);
    if range_opt.is_none() {
        //println!(" Early break");
        return vec![]
    }

    //println!("  seq {:?}", new_interval);

    if sats.beta_satisfactions_sat_0.len() == 1 {
        return if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(0) {
            //println!("  Time Single update");
            time_update_single(sat, interval, obs_seq)
        } else {
            //println!(" After {:?}", sats.beta_satisfactions_sat_0);
            vec![]
        }
    }

    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = time_update_multiple(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
        }
    }

    //println!(" Updates {:?}", pending_updates);

    if pending_updates.is_empty() {
        //println!(" After {:?}", sats.beta_satisfactions_sat_0);
        return vec![]
    }

    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;
    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        let beta = sats.beta_satisfactions_sat_0.get(adjusted_beta_index).unwrap().clone();
        //println!("  Beta: {:?}", beta);
        let mut new_beta = beta.clone();

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index + 1) {
            // todo
            let overlap = (new_beta.highest_seq >= succ.lowest_seq || new_beta.highest_seq+1 >= succ.lowest_seq) && (new_highest >= succ.lowest_out || new_highest + 1 == succ.lowest_out);
            if !overlap {
                //println!("    Time No overlap");
                // check relevance
                if new_highest <= new_beta.highest_seq {
                    results.push(new_beta.highest_out + 1..new_highest + 1);
                    new_beta.highest_out = new_highest;
                    beta_update = true;
                    update_counter += 1;
                } else {
                    // new_highest > new_beta.highest_seq
                    //println!(" new {:?}  out {:?}", new_beta.highest_seq, new_beta.highest_out);
                    if new_beta.highest_seq > new_beta.highest_out {
                        results.push(new_beta.highest_out + 1..new_beta.highest_seq + 1);
                        new_beta.highest_out = new_beta.highest_seq;
                        beta_update = true;
                    }
                    update_counter += 1;
                }
            } else {
                //println!("    Time Overlap");
                results.push(new_beta.highest_out + 1..succ.lowest_out);
                succ.lowest_out = beta.lowest_out;
                succ.lowest_seq = min(succ.lowest_seq, beta.lowest_seq);
                remove = true;
                off_set += 1;
                update_counter += 2;
            }
        } else {
            //println!("    Time Other");
            if new_highest <= new_beta.highest_seq {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                // new_highest > new_beta.highest_seq
                if new_beta.highest_seq > new_beta.highest_out {
                    results.push(new_beta.highest_out + 1..new_beta.highest_seq + 1);
                    new_beta.highest_out = new_beta.highest_seq;
                    beta_update = true;
                }
                update_counter += 1;
            }
        }

        if beta_update {
            sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
            sats.beta_satisfactions_sat_0[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            sats.beta_satisfactions_sat_0.remove(adjusted_beta_index);
            remove = false;
        }
    }
    //println!(" After {:?}", sats.beta_satisfactions_sat_0);

    results
}

fn time_update_single(sat: &mut Sat0, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    //println!("\n{:?}", sat);
    if sat.highest_seq > sat.highest_out {
        if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
            if new_up > sat.highest_out {
                //println!("       new up {new_up}");
                if new_up > sat.highest_seq {
                    result.push(sat.highest_out+1..sat.highest_seq+1);
                    sat.highest_out = sat.highest_seq;
                } else {
                    result.push(sat.highest_out+1..new_up+1);
                    sat.highest_out = new_up;
                }
            }
        }
    }
    //println!("{:?}\n", sat);
    //println!(" After {:?}", sat);
    result
}

fn time_update_multiple(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<usize> {
    //println!(" multiple");
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(index) {
        let upper = match new_interval {
            Literal(a) => {a as usize}
            Interval(_a, b) => {b as usize}
        };

        if sat.tp <= upper {
            if let Some(new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) {
                if new_up > sat.highest_out {
                    res = Some(new_up);
                }
            }
        }
    }
    res
}

/*pub fn clean_up(beta_alpha: &mut BetaAlphaSequence, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    //maybe at ts based clean_up
    beta_alpha.subscribers.retain(|_, subs| {
        subs.beta_satisfactions_sat_0.retain(|sat| {
            let final_length = if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(sat.tp) {
                let highest = beta_ts + beta_alpha.interval.get_raw_end();
                if let InfinityIntervalsReturn::Literal(one_up_ts) = obs_seq.associated_interval_tp(frontier_tp) {
                    highest < one_up_ts
                } else { false }
            } else {false};


            !(final_length && sat.tp == sat.lowest_out)
        });
        !subs.beta_satisfactions_sat_0.is_empty()
    });

    beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty()
}*/

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
    beta_alpha.subscribers.retain(|_, betas| {
        let mut remove = false;
        if let Some(beta) = betas.beta_satisfactions_sat_0.get(0) {
            if beta.tp <= frontier_tp {
                if let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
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

        if remove {
            //println!("Removed");
            let _ = betas.beta_satisfactions_sat_0.remove(0);
        }

        betas.beta_satisfactions_sat_0.is_empty()
    });

    beta_alpha.subscribers.is_empty()
}