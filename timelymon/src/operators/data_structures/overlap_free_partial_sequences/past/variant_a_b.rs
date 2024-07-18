use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::ops::Range;
use num_format::Locale::tr;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence, Sats, SearchableSats};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_neighbours_sat, init_sat_0, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::Sat;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

// insert beta
// beta, time point,
pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    //println!("Func: Insert Beta Variant with {:?}", tp);
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, vec![0..0])
        }
    }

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

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Sat {
    //println!("\nFunc: insert_beta_compute_sat");
    //println!("   Obs_seq: {:?}", obs_seq.observations);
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
                            init_sat_a(tp, seq_low as usize, b, seq_up as usize, min(seq_up as usize, b), true)
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            init_sat_a(tp, seq_low as usize, a, seq_up as usize, min(seq_up as usize, b), true)
                        }
                        _ => {
                            init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                    let fst_upper_bound_ts = low_ts + interval.get_raw_end();
                    //println!("      Case Interval [{:?},{:?}]", snd_lower_bound_ts, fst_upper_bound_ts);
                    match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            init_sat_a(tp, seq_low as usize, b, seq_up as usize, min(seq_up as usize, b), true)
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            init_sat_a(tp, seq_low as usize, a, seq_up as usize, min(seq_up as usize, b), true)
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
            //println!("      Literal");
            init_sat_a(tp, tp, tp, tp, tp, false)
        }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, sat: Sat) -> (Valuation, Vec<Range<usize>>) {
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
            beta_satisfactions_sat: vec![sat],
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, vec![res])
    }
}

fn insert_into_satisfactions(sats: &mut Sats, sat: Sat) -> Vec<Range<usize>> {
    if sats.beta_satisfactions_sat.is_empty() {
        if sat.init {
            let res = sat.lowest_out..sat.highest_out + 1;
            sats.beta_satisfactions_sat.push(sat);
            vec![res]
        } else {
            sats.parked.push(sat)
        }
    } else {
        let (opt_pred, opt_succ) = find_neighbours_sat(&sats.beta_satisfactions_sat, sat.tp);

        let has_pred = opt_pred.is_some();
        let pred_overlap = if has_pred {
            let highest = sats.beta_satisfactions_sat.get(opt_pred.unwrap()).unwrap().highest_out;
            highest >= sat.lowest_out || highest+1 == sat.lowest_out
        } else { false };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let lowest = sats.beta_satisfactions_sat.get(opt_succ.unwrap()).unwrap().lowest_out;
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
            sats.beta_satisfactions_sat.insert(index, sat);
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
            let sat = sats.beta_satisfactions_sat.get(opt_succ.unwrap()).unwrap().clone();
            insert_handle_pred(sats, sat, opt_pred.unwrap(), false, true);
            res
        }
    }
}

fn insert_handle_pred(betas: &mut Sats, sat: Sat, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.beta_satisfactions_sat.get_mut(index) {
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

    if overlap && index+1 < betas.beta_satisfactions_sat.len() && is_succ {
        betas.beta_satisfactions_sat.remove(index+1);
    }

    range
}

fn insert_handle_succ(betas: &mut Sats, sat: Sat, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.beta_satisfactions_sat.len();
    let mut succ = betas.beta_satisfactions_sat.get(index).unwrap().clone();
    if sat.highest_out > succ.highest_out {
        //println!("  Case 1");
        let has_next = index <= beta_length-1;
        let initial_range = sat.lowest_out..succ.lowest_out;
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.beta_satisfactions_sat.get(i) {
                    let overlap = sat.highest_out >= next_succ.lowest_out || sat.highest_out+1 == next_succ.lowest_out;
                    let higher = sat.highest_out > next_succ.highest_out;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.beta_satisfactions_sat.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.beta_satisfactions_sat.remove(i));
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
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
        succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
    }

    betas.min_tp = min_tp(betas.min_tp, succ.tp);
    betas.max_tp = max_tp(betas.max_tp, succ.tp);
    betas.beta_satisfactions_sat[index] = succ;
    ranges
}