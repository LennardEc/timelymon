use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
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
    //println!("Beta @{:?}  {:?}", tp, valuation);
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, vec![0..0])
        }
    }
    //println!("  Before {:?}", beta_alpha.subscribers.get(&valuation));

    //println!("  PSeq: {:?}", beta_alpha.satisfactions.satisfactions);
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(beta_alpha, tp);
    //println!("  Relevant Seq {:?}", relevant_seq);

    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    //println!("  Sat: {:?}", sat);

    // insert into sats
    let x = insert_into_sats(beta_alpha, valuation, sat);
    //println!("  {:?} -> {:?}\n", x.0, x.1);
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
        //println!("Insert 1");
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
        //println!("Insert 2");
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
        //println!("Insert 3");
        let res = insert_handle_pred(sats, sat, opt_pred.unwrap(), true, false);
        vec![res]
    } else if !pred_overlap && succ_overlap {
        //println!("Insert 4");
        insert_handle_succ(sats, sat, opt_succ.unwrap())
    } else {
        //println!("Insert 5");
        let mut res = insert_handle_succ(sats, sat, opt_succ.unwrap());
        //println!(" Res {:?}", res);
        // get elem at opt_succ and pass those values to pred

        // todo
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
    if sat.highest_out > succ.highest_out {
        //println!("  Case 1");
        let has_next = index <= beta_length-1;
        let initial_range = sat.lowest_out..succ.lowest_out;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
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

            succ.lowest_out = sat.lowest_out;
            let mut right_bound = succ.highest_out.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                let gap_range = succ.highest_out+1..elem.lowest_out;
                ranges.push(gap_range);

                succ.tp = elem.tp;
                succ.highest_out = elem.highest_out;
                right_bound = elem.highest_out;
                succ.lowest_seq = min(succ.lowest_seq, elem.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, elem.highest_seq);
            }

            if right_bound <= sat.highest_out {
                let end_range = right_bound+1..sat.highest_out+1;
                ranges.push(end_range);
                succ.highest_out = max(succ.highest_out, sat.highest_out);
                succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
            }
        } else {
            // add end range
            succ.lowest_out = sat.tp;
            let end_range = succ.highest_out+1..sat.highest_out+1;
            succ.highest_out = sat.highest_out;
            ranges.push(end_range);
            succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
            succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
        }
    } else {
        //println!("  Case 2");
        //println!("    Sat  {:?}", sat);
        //println!("    Succ {:?}", succ);
        // initial range
        ranges.push(sat.tp..succ.lowest_out);
        // todo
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
    //println!("PARSEQ {:?}", beta_alpha.satisfactions.satisfactions);
    //println!("  New Interval {:?}", new_interval);
    //println!("  Interval {:?}", new_interval);
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        // find relevant entries
        if sats.beta_satisfactions_sat_0.len() > 0 {
            //println!(" Alpha {:?}", valuation);
            if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                // perform the update
                let res = insert_alpha_sats_update(sats, lower, upper, new_interval, beta_alpha.interval, obs_seq);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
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
        //println!("PARSEQ {:?}", beta_alpha.satisfactions.satisfactions);
        //println!("OBSSEQ {:?}", obs_seq.observations);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            if sats.beta_satisfactions_sat_0.len() > 0 {
                //println!("Time {:?}", valuation);
                let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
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

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
    //maybe at ts based clean_up
    beta_alpha.subscribers.retain(|_, subs| {
        subs.beta_satisfactions_sat_0.retain(|sat| {
            if !(sat.highest_seq < frontier_tp) {
                false
            } else {
                true
            }
        });
        !subs.beta_satisfactions_sat_0.is_empty()
    });
    beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty()

    /*if let InfinityIntervalsReturn::Literal(frontier_ts) = obs_seq.associated_interval_tp(frontier_tp) {
        let mut continue_retain = true;
        let mut is_out_dated = false;
        for (_, subs) in beta_alpha.subscribers.iter_mut() {
            println!("Before {:?}\n", subs.beta_satisfactions_sat);
            subs.beta_satisfactions_sat.retain(|sat| {
                if continue_retain {
                    if let InfinityIntervalsReturn::Literal(sat_ts) = obs_seq.associated_interval_tp(sat.tp) {
                        is_out_dated = sat_ts + beta_alpha.interval.get_raw_end() < frontier_ts;
                        //println!("is out dated {:?}", is_out_dated)
                    }

                    if is_out_dated {
                        //println!("Removed {:?}\n", sat);
                        is_out_dated = false;
                        false
                    } else {
                        continue_retain = false;
                        true
                    }
                } else {
                    true
                }
            });
        }
    }*/
}

#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{init_overlap_free_partial_past};
    use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_neighbours_sat_0, init_sat_0};
    use crate::operators::data_structures::overlap_free_partial_sequences::past::variant_0_b::{insert_alpha_variant, insert_beta_variant, update_time_variant};
    use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
    use crate::operators::past_temporal::past_operators::relevant_range_0_b;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::TS;
    use crate::types::Valuation;

    #[test]
    fn update_time() {
        let data = vec![0,1,2,3,4];
        let expected_state = vec![init_sat_0(0, 0, 0, 4, 4)];
        let expected_output = vec![1usize,2usize,3usize,4usize];
        let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 0usize, &mut obs_seq);
            for d in perm.clone() {
                let i = *d as usize;
                let _ = insert_alpha_variant(&mut betas, i, &mut obs_seq);
            }

            let mut output = Vec::new();
            for d in perm {
                let i = *d as usize;
                let ts = i;
                let tp = i;
                println!(" Insert {i}");
                let _ = obs_seq.insert(i, i);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                if let Some(relevant_range) = relevant_range_0_b(lower, upper, &mut obs_seq, tp) {
                    let res = update_time_variant(&mut betas, &mut obs_seq, relevant_range, tp);
                    flatten_inner(res, &mut output);
                }
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn update_alpha_single() {
        let data = vec![0,1,2,3,4];
        let expected_state = vec![init_sat_0(0, 0, 0, 4, 4)];
        let expected_output = vec![1usize,2usize,3usize,4usize];
        let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 0usize, &mut obs_seq);

            let mut output = Vec::new();
            for d in perm {
                let i = *d as usize;
                println!(" Insert {i}");
                let _ = obs_seq.insert(i, i);
                let res = insert_alpha_variant(&mut betas, i, &mut obs_seq);
                flatten_inner(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn update_alpha_multiple() {
        let data = vec![1,2,3,4,5];
        let expected_state = vec![init_sat_0(5, 1, 1, 5, 5)];
        let expected_output = vec![2usize,4usize];
        let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(1));

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 1usize, &mut obs_seq);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 3usize, &mut obs_seq);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 5usize, &mut obs_seq);

            let mut output = Vec::new();
            for d in perm {
                let i = *d as usize;
                println!(" Insert {i}");
                let _ = obs_seq.insert(i, i);
                let res = insert_alpha_variant(&mut betas, i, &mut obs_seq);
                flatten_inner(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn update_alpha_multiple_no_time() {
        let data = vec![1,2,3,4,5];
        let expected_state = vec![init_sat_0(1, 1, 1, 5, 1), init_sat_0(3, 3, 3, 5, 3), init_sat_0(5, 5, 5, 5, 5)];
        let expected_output : Vec<usize> = vec![];
        let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(1));

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 1usize, &mut obs_seq);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 3usize, &mut obs_seq);
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 5usize, &mut obs_seq);

            let mut output = Vec::new();
            for d in perm {
                let i = *d as usize;
                println!(" Insert {i}");
                let res = insert_alpha_variant(&mut betas, i, &mut obs_seq);
                flatten_inner(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn find_neighbor() {
        let x = vec![
            init_sat_0(1, 1, 1, 1, 1),
            init_sat_0(3, 3, 3, 3, 3),
            init_sat_0(5, 5, 5, 5, 5),
        ];

        assert_eq!((None, Some(0)), find_neighbours_sat_0(&x, 0));
        assert_eq!((Some(0), Some(1)), find_neighbours_sat_0(&x, 2));
        assert_eq!((Some(2), None), find_neighbours_sat_0(&x, 6));

        let x = vec![
            init_sat_0(5, 5, 0, 5, 5),
            init_sat_0(6, 6, 6, 6, 6),
        ];

        assert_eq!((None, Some(0)), find_neighbours_sat_0(&x, 1));

        let x = vec![
            init_sat_0(5, 5, 0, 5, 5),
            init_sat_0(16, 6, 6, 26, 26),
        ];

        assert_eq!((Some(0), Some(1)), find_neighbours_sat_0(&x, 12));
    }

    #[test]
    fn insert_with_complete_information() {
        let data = vec![1,3,5,5];
        let expected_state = vec![init_sat_0(5, 1, 1, 8, 8)];
        let expected_output = vec![1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..9 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}

            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                //println!("State before insert: {:?}", betas.);
                //println!("Attempted update:    {:?}", d);
                //println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                //println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_without_complete_information() {
        let data = vec![1,3,5,5];
        let expected_state = vec![init_sat_0(1, 1, 1, 1, 1), init_sat_0(3, 3, 3, 3, 3), init_sat_0(5, 5, 5, 5, 5)];
        let expected_output = vec![1usize,3usize,5usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_with_incomplete_information() {
        let data = vec![1,3,5,5];
        let expected_state = vec![init_sat_0(5, 1, 1, 5, 5)];
        let expected_output = vec![1usize,2usize,3usize,4usize,5usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..5 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}

            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                //println!("State before insert: {:?}", betas.);
                //println!("Attempted update:    {:?}", d);
                //println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                //println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_pred_and_succ() {
        let data = vec![1,5];
        let expected_state = vec![init_sat_0(5, 1, 1, 8, 8)];
        let expected_output = vec![1usize,2usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..9 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 3usize, &mut obs_seq);

            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_pred_and_succ_bordering() {
        let data = vec![1,3,5];
        let expected_state = vec![init_sat_0(5, 1, 1, 6, 6)];
        let expected_output = vec![1usize,2usize,3usize,4usize,5usize,6usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(1));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..7 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}

            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_0);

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

    fn flatten_inner(input: Vec<(Valuation, Vec<Range<usize>>)>, res: &mut Vec<usize>) {
        for (_, range) in input {
            for r in range {
                for i in r {
                    res.push(i);
                }
            }
        }
    }
}