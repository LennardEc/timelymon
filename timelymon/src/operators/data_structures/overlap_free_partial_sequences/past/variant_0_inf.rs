use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence, Sats, SearchableSats};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_neighbours_sat_0, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::Sat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

// insert beta
// beta, time point,
pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    //println!("Func: Insert Beta Variant with {:?}", tp);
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
    let sat = match relevant_seq {
        Interval(seq_low, seq_up) => {
            init_sat_0(tp, seq_low as usize, seq_low as usize, seq_up as usize, seq_up as usize)
        }
        Literal(a) => {
            init_sat_0(tp, tp, a as usize, tp, a as usize)
        }
    };
    //println!("  Sat: {:?}", sat);

    // insert into sats
    let x = insert_into_sats(beta_alpha, valuation, sat);
    //println!("  {:?} -> {:?}\n", x.0, x.1);
    x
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
        //println!("Empty case");
        let res = sat.lowest_out..sat.highest_out+1;
        sats.beta_satisfactions_sat_0.push(sat);
        vec![res]
    } else {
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
            let res = insert_handle_succ(sats, sat, opt_succ.unwrap());
            // get elem at opt_succ and pass those values to pred
            let sat = sats.beta_satisfactions_sat_0.get(opt_succ.unwrap()).unwrap().clone();
            insert_handle_pred(sats, sat, opt_pred.unwrap(), false, true);
            res
        }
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
pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_interval_op = beta_alpha.satisfactions.insert(tp);
    if new_interval_op.is_none() {
        return vec![]
    }

    let new_interval = new_interval_op.unwrap();
    let mut result = Vec::with_capacity(4);
    //println!("  {:?}", beta_alpha.satisfactions.satisfactions);
    //println!("  Interval {:?}", new_interval);
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        // find relevant entries
        if sats.beta_satisfactions_sat_0.len() > 0 {
            if let Some((lower, upper)) = sats.relevant_sats_0_b(new_interval) {
                // perform the update
                let res = insert_alpha_sats_update(sats, lower, upper, new_interval);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
            }
        }
    }
    //println!("  Result: {:?}\n", result);
    result
}

fn insert_alpha_sats_update(sats: &mut Sats, lower_ind: usize, upper_ind: usize, new_interval: Intervals) -> Vec<Range<usize>> {
    //println!("  Before {:?}", sats.beta_satisfactions_sat_0);
    if sats.beta_satisfactions_sat_0.len() == 1 {
        //println!("    Simple case");
        return insert_alpha_sats_update_simple(sats, new_interval)
    }

    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending_updates.push((index, new_upper));
        }
    }

    //println!("   Updates {:?}", pending_updates);

    if pending_updates.is_empty() {
        return vec![]
    }

    //println!("   Updates {:?}", pending_updates);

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
        //println!("Beta: {:?}", beta);
        let mut new_beta = beta.clone();

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_0.get_mut(adjusted_beta_index+1) {
            let overlap = new_highest >= succ.lowest_out || new_highest+1 == succ.lowest_out;
            if !overlap {
                //println!("    No overlap");
                // case 1 no overlap output data adjust new_highest
                results.push(new_beta.highest_out+1..new_highest+1);
                new_beta.highest_out = new_highest;
                beta_update = true;
                update_counter += 1;
            } else {
                //println!("    Overlap");
                //println!("Succ {:?}", succ);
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
        }
    }

    //println!("  After {:?}", sats.beta_satisfactions_sat_0);
    results
}

fn insert_alpha_sats_update_simple(sats: &mut Sats, new_interval: Intervals) -> Vec<Range<usize>> {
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
            if upper > sat.highest_out {
                if upper > sat.highest_seq {
                    res.push(sat.highest_out + 1..sat.highest_seq + 1);
                    sat.highest_out = sat.highest_seq;
                } else {
                    res.push(sat.highest_out + 1..upper + 1);
                    sat.highest_out = upper;
                }
            }
        }
    }

    //println!("  After {:?}", sats.beta_satisfactions_sat_0);
    return res
}

fn insert_alpha_sats_update_multiple(sats: &mut Sats, new_interval: Intervals, index: usize) -> Option<usize> {
    let mut res = None;
    if let Some(sat) = sats.beta_satisfactions_sat_0.get_mut(index) {
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower;
        if sat.highest_seq < upper && connects {
            sat.highest_seq = upper;
            if upper > sat.highest_out {
                let up = if upper > sat.highest_seq { sat.highest_seq } else { upper };
                res = Some(up);
            }
        }
    }
    //println!("  After {:?}", sats.beta_satisfactions_sat_0);
    res
}

pub fn update_time_variant(_beta_alpha: &mut BetaAlphaSequence, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {vec![]}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequence, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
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
}