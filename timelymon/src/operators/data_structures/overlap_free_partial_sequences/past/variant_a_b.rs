use std::cmp::{max, min};
use std::collections::BTreeSet;
use std::fmt::format;
use std::ops::Range;
use num_format::Locale::{fa, lo};
use crate::constants::dprintln;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence, Sats, SearchableSats};
use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{SatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::{Interval, Literal};

// insert beta
// beta, time point,
pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    dprintln(format!("Beta Insert {:?}   @{tp}", valuation));
    dprintln(format!("Func: Insert Beta Variant with {:?}", tp));
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, vec![])
        }
    }

    if beta_alpha.subscribers.get(&valuation).is_some() {
        dprintln(format!("  Before {}", beta_alpha.subscribers.get(&valuation).unwrap()));
    }
    dprintln(format!("  PSeq: {:?}", beta_alpha.satisfactions.satisfactions));
    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(beta_alpha, tp);
    dprintln(format!("  Relevant Seq {:?}", relevant_seq));
    dprintln(format!("  Obs_seq {:?}", obs_seq.observations));
    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    dprintln(format!("  Sat: {:?}", sat));
    //validate_sat(sat.clone(), "\ninsert beta");

    // insert into sats
    let x = insert_into_sats(beta_alpha, valuation.clone(), sat);
    dprintln(format!("{:?} -> {:?}\n", x.0, x.1));
    dprintln(format!("{}", beta_alpha.subscribers.get(&valuation).unwrap()));
    x
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> SatA {
    //println!("  Func: insert_beta_compute_sat");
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
                            //println!("        1 -> {:?}", b);
                            if b <= seq_up as usize {
                                init_sat_a(tp, seq_low as usize, b, seq_up as usize, b, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                            }
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            /*println!("        2");
                            println!("          low {}\n          up {}", seq_low, seq_up);
                            println!("          a {}\n          b {}", a, b);*/
                            let seq_up = seq_up as usize;
                            if a <= seq_up && b <= seq_up {
                                //println!("        2.1");
                                init_sat_a(tp, seq_low as usize, a, seq_up, b, true)
                            } else if a <= seq_up && b > seq_up {
                                //println!("        2.2");
                                init_sat_a(tp, seq_low as usize, a, seq_up, seq_up, true)
                            } else {
                                //println!("        2.3");
                                init_sat_a(tp, seq_low as usize, tp, seq_up, tp, false)
                            }
                        }
                        _ => {
                            //println!("        3");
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
                            //println!("        1 -> {:?}", b);
                            if b <= seq_up as usize {
                                init_sat_a(tp, seq_low as usize, b, seq_up as usize, b, true)
                            } else {
                                init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                            }
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            //println!("        2");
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
                            //println!("        3");
                            init_sat_a(tp, seq_low as usize, tp, seq_up as usize, tp, false)
                        }
                    }
                }
                _ => {
                    //println!("        Default");
                    init_sat_a(tp, tp, tp, seq_up as usize, tp, false)
                }
            }
        }
        Literal(_) => {
            //println!("        Literal");
            init_sat_a(tp, tp, tp, tp, tp, false)
        }
    }
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, sat: SatA) -> (Valuation, Vec<Range<usize>>) {
    dprintln(format!("-----------------------BETA INSERT SAT {:?}", sat));
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        // insert or park into existing sats
        if sat.init {
            dprintln("       Case 1".to_string());
            sats.timepoints.insert(sat.current_tp);
            sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
            sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
            (valuation, insert_into_satisfactions(sats, sat))
        } else {
            dprintln("       Case 2".to_string());
            sats.timepoints.insert(sat.current_tp);
            sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
            sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
            insert_into_park(sats, sat);
            (valuation, vec![])
        }
    } else {
        //create new sats and either park or insert new sat
        if sat.init {
            dprintln("      Case 3".to_string());
            let res = sat.lowest_out..sat.highest_out + 1;
            let tps = BTreeSet::from([sat.current_tp]);
            let new_sats = Sats {
                timepoints: tps,
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                beta_satisfactions_sat_0: vec![],
                beta_satisfactions_sat_a: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            (valuation, vec![res])
        } else {
            dprintln("      Case 4".to_string());
            let tps = BTreeSet::from([sat.current_tp]);
            let new_sats = Sats {
                timepoints: tps,
                beta_satisfactions_sat_0: vec![],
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

fn insert_into_park(sats: &mut Sats, sat: SatA) {
    if sats.parked.is_empty() {
        sats.parked.push(sat);
    } else {
        let index = find_index_sat_a(&sats.parked, sat.current_tp).unwrap();
        sats.parked.insert(index, sat);
    }
}

fn insert_into_satisfactions(sats: &mut Sats, sat: SatA) -> Vec<Range<usize>> {
    //park or insert
    if sats.beta_satisfactions_sat_a.is_empty() {
        // case 1 trivial insert
        dprintln("            Empty".to_string());
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.beta_satisfactions_sat_a.push(sat);
        return res
    }

    if sats.beta_satisfactions_sat_a.len() == 1 {
        dprintln("            Single insert".to_string());
        let curr = sats.beta_satisfactions_sat_a.get_mut(0).unwrap();
        let is_larger = curr.current_tp < sat.prev_tp;
        let prev_connects = curr.highest_out >= sat.lowest_out || curr.highest_out+1 == sat.lowest_out;

        let is_smaller = curr.prev_tp > sat.current_tp;
        let succ_connects = sat.highest_out >= curr.lowest_out || sat.highest_out+1 >= curr.lowest_out;

        let mut res = Vec::new();

        dprintln(format!("                  Sat  {:?}", sat));
        dprintln(format!("                  Curr {:?}", curr));
        if is_larger {
            dprintln("  Case 1".to_string());
            return if prev_connects {
                dprintln("  Case 1.1".to_string());
                res.push(curr.highest_out+1..sat.highest_out+1);
                curr.prev_tp     = min(curr.prev_tp, sat.prev_tp);
                curr.current_tp  = max(curr.current_tp, sat.current_tp);
                curr.lowest_seq  = min(curr.lowest_seq, sat.lowest_seq);
                curr.highest_seq = max(curr.highest_seq, sat.highest_seq);
                curr.lowest_out  = min(curr.lowest_out, sat.lowest_out);
                curr.highest_out = max(curr.highest_out, sat.highest_out);
                dprintln(format!("       Curr {:?}", curr));
                dprintln(format!("       res {:?}", res));
                res
            } else {
                dprintln("  Case 1.2".to_string());
                res.push(sat.lowest_out..sat.highest_out+1);
                sats.beta_satisfactions_sat_a.push(sat);
                dprintln(format!("       res {:?}", res));
                res
            };
        }

        if is_smaller {
            dprintln("  Case 2".to_string());
            return if succ_connects {
                dprintln("  Case 2.1".to_string());

        //Sat  SatA { prev_tp: 22, current_tp: 22, lowest_seq: 22, lowest_out: 28, highest_seq: 29, highest_out: 29, init: true }
        //Curr SatA { prev_tp: 23, current_tp: 23, lowest_seq: 23, lowest_out: 28, highest_seq: 29, highest_out: 28, init: true }
                res.push(sat.lowest_out..curr.lowest_out);
                if sat.highest_out > curr.highest_out {
                    res.push(curr.highest_out+1..sat.highest_out+1);
                }
                curr.prev_tp     = min(curr.prev_tp, sat.prev_tp);
                curr.current_tp  = max(curr.current_tp, sat.current_tp);
                curr.lowest_seq  = min(curr.lowest_seq, sat.lowest_seq);
                curr.highest_seq = max(curr.highest_seq, sat.highest_seq);
                curr.lowest_out  = min(curr.lowest_out, sat.lowest_out);
                curr.highest_out = max(curr.highest_out, sat.highest_out);
                dprintln(format!("       Curr {:?}", curr));
                dprintln(format!("       res {:?}", res));
                res
            } else {
                dprintln("  Case 2.2".to_string());
                //Sat  SatA { prev_tp: 36, current_tp: 36, lowest_seq: 36, lowest_out: 44, highest_seq: 49, highest_out: 47, init: true }
                //Curr SatA { prev_tp: 39, current_tp: 39, lowest_seq: 39, lowest_out: 49, highest_seq: 49, highest_out: 49, init: true }
                res.push(sat.lowest_out..sat.highest_out+1);
                sats.beta_satisfactions_sat_a.insert(0, sat);
                dprintln(format!("       res {:?}", res));
                res
            };
        }

        return res
    }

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

    if in_between_pred {
        dprintln("      is between pred".to_string());
        return insert_handle_pred_simple(sats, sat, opt_pred.unwrap(), true, false)
    }

    if in_between_succ {
        dprintln("      is between succ".to_string());
        return insert_handle_succ(sats, sat,opt_succ.unwrap())
    }

    return if !pred_overlap && !succ_overlap {
        dprintln("            Trival".to_string());
        // trivial insert no overlap
        let index = if opt_succ.is_some() {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap()+1
        };
        //println!("             Index {index}");
        dprintln(format!("               sat {:?}", sat));
        let res = vec![sat.lowest_out..sat.highest_out+1];
        dprintln(format!("               res {:?}", res));
        sats.beta_satisfactions_sat_a.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        dprintln("            Pred".to_string());
        return insert_handle_pred_simple(sats, sat, opt_pred.unwrap(), true, false)
    } else if !pred_overlap && succ_overlap {
        dprintln("            Succ".to_string());
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        dprintln("            Both".to_string());
        let mut res = insert_handle_succ(sats, sat, opt_succ.unwrap());
        // get elem at opt_succ and pass those values to pred

        let curr_elem = sats.beta_satisfactions_sat_a.get(opt_succ.unwrap()).unwrap();
        let pred_elem = sats.beta_satisfactions_sat_a.get(opt_pred.unwrap()).unwrap();
        let over_reaches_pred = pred_elem.lowest_out > curr_elem.lowest_out;

        if over_reaches_pred {
            dprintln("             pred complex".to_string());
            println!("             pred complex");
            println!("\n   curr {:?}", curr_elem);
            println!("   pred {:?}", pred_elem);
            println!("   res  {:?}\n", res);
            return res
        } else {
            dprintln("             pred simple".to_string());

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


fn insert_handle_pred_simple(betas: &mut Sats, sat: SatA, index: usize, output: bool, is_succ: bool) -> Vec<Range<usize>> {
    let mut res = vec![];
    let mut overlap = false;
    if let Some(pred) = betas.beta_satisfactions_sat_a.get_mut(index) {
        dprintln(format!("   Sat {:?}", sat));
        dprintln(format!("   pred {:?}", pred));
        overlap = pred.current_tp >= sat.current_tp
            || pred.current_tp+1 == sat.current_tp
            || pred.highest_out >= sat.lowest_out
            || pred.highest_out+1 == sat.lowest_out;

        if output {
            //println!("         Out");
            //println!("         Pred: {:?}\n          Sat:  {:?}", pred, sat);
            res.push(pred.highest_out+1..sat.highest_out+1);
        }

        if sat.lowest_out < pred.lowest_out {
            res.push(sat.lowest_out..pred.lowest_out);
        }

        pred.prev_tp = min(sat.prev_tp, pred.prev_tp);
        pred.current_tp = max(sat.current_tp, pred.current_tp);

        pred.lowest_seq = min(pred.lowest_seq, sat.lowest_seq);
        pred.highest_seq = max(pred.highest_seq, sat.highest_seq);

        pred.lowest_out = min(pred.lowest_out, sat.lowest_out);
        pred.highest_out = max(pred.highest_out, sat.highest_out);
        dprintln(format!("   After pred {:?}", pred));
    }

    if overlap && index+1 < betas.beta_satisfactions_sat_a.len() && is_succ {
        betas.beta_satisfactions_sat_a.remove(index+1);
    }
    dprintln(format!("   res {:?}", res));
    res
}


// assumption element at index exists
fn insert_handle_pred_complex(betas: &mut Sats, sat: SatA, index: usize, output: bool, is_succ: bool) -> Vec<Range<usize>> {
    // todo remove all preds that are reached by sat.lowest_out
    let mut res = vec![];
    let mut overlap = false;
    let mut pred = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();
        dprintln(format!("   Sat {:?}", sat));
        dprintln(format!("   pred {:?}", pred));

        if pred.lowest_out > sat.lowest_out && index > 0 {
            let loop_ind = index-1;
            let mut remove_stack = Vec::new();
            loop {
                if let Some(pred_pred) = betas.beta_satisfactions_sat_a.get(loop_ind).clone() {
                    if sat.lowest_out <= pred_pred.highest_out && (pred_pred.highest_seq >= sat.lowest_seq || pred_pred.highest_seq == sat.lowest_seq) {
                        remove_stack.push(betas.beta_satisfactions_sat_a.remove(loop_ind))
                    } else {
                        break
                    }
                }
            }

            overlap = pred.current_tp >= sat.current_tp
                || pred.current_tp+1 == sat.current_tp
                || pred.highest_out >= sat.lowest_out
                || pred.highest_out+1 == sat.lowest_out;

            if remove_stack.is_empty() {
                pred.prev_tp = min(sat.prev_tp, pred.prev_tp);
                pred.current_tp = max(sat.current_tp, pred.current_tp);

                pred.lowest_seq = min(pred.lowest_seq, sat.lowest_seq);
                pred.highest_seq = max(pred.highest_seq, sat.highest_seq);

                pred.lowest_out = min(pred.lowest_out, sat.lowest_out);
                pred.highest_out = max(pred.highest_out, sat.highest_out);
            } else {
                let mut base_elem = remove_stack[0].clone();
                for elem in remove_stack.iter().skip(1) {
                    res.push(base_elem.highest_out+1..elem.lowest_out);
                    base_elem.prev_tp = min(base_elem.prev_tp, elem.prev_tp);
                    base_elem.current_tp = max(base_elem.current_tp, elem.current_tp);
                    base_elem.lowest_seq = min(base_elem.lowest_seq, elem.lowest_seq);
                    base_elem.highest_seq = max(base_elem.highest_seq, elem.highest_seq);
                    base_elem.lowest_out = min(base_elem.lowest_out, elem.lowest_out);
                    base_elem.highest_out = max(base_elem.highest_out, elem.highest_out);
                }

                res.push(base_elem.highest_out+1..sat.lowest_out);

                pred.prev_tp = min(pred.prev_tp, sat.prev_tp);
                pred.current_tp = max(pred.current_tp, sat.current_tp);
                pred.lowest_seq = min(pred.lowest_seq, sat.lowest_seq);
                pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
                pred.lowest_out = min(pred.lowest_out, sat.lowest_out);
                pred.highest_out = max(pred.highest_out, sat.highest_out);

                pred.prev_tp = min(pred.prev_tp, base_elem.prev_tp);
                pred.current_tp = max(pred.current_tp, base_elem.current_tp);
                pred.lowest_seq = min(pred.lowest_seq, base_elem.lowest_seq);
                pred.highest_seq = max(pred.highest_seq, base_elem.highest_seq);
                pred.lowest_out = min(pred.lowest_out, base_elem.lowest_out);
                pred.highest_out = max(pred.highest_out, base_elem.highest_out);
            }

    }

    if overlap && index+1 < betas.beta_satisfactions_sat_a.len() && is_succ {
        betas.beta_satisfactions_sat_a.remove(index+1);
    }
    dprintln(format!("   res {:?}", res));
    res
}

//assumption betas has element at index and is non-empty
fn insert_handle_succ(betas: &mut Sats, sat: SatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.beta_satisfactions_sat_a.len();
    let mut succ = betas.beta_satisfactions_sat_a.get(index).unwrap().clone();

    dprintln(format!("  Sat  {:?}", sat));
    dprintln(format!("  Succ {:?}", succ));

    if sat.highest_out > succ.highest_out {
        dprintln("     Case 1".to_string());
        let has_next = index <= beta_length-1;
        ranges.push(sat.lowest_out..succ.lowest_out);
        let mut remove_stack = Vec::new();

        if has_next {
            dprintln("     Case 1.1".to_string());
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
                dprintln("     Case 1.2".to_string());
                ranges.push(succ.highest_out+1..elem.lowest_out);
                succ.prev_tp = min(succ.prev_tp, elem.prev_tp);
                succ.current_tp = max(succ.current_tp, elem.current_tp);
                succ.highest_out = max(succ.highest_out, elem.highest_out);
                right_bound = succ.highest_out;
                succ.lowest_seq = min(succ.lowest_seq, elem.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, elem.highest_seq);
            }

            if right_bound <= sat.highest_out {
                dprintln("     Case 1.1.1".to_string());
                let end_range = right_bound+1..sat.highest_out+1;
                ranges.push(end_range);
                succ.prev_tp     = min(succ.prev_tp, sat.prev_tp);
                succ.current_tp  = max(succ.current_tp, sat.current_tp);
                succ.highest_out = max(succ.highest_out, sat.highest_out);
                succ.lowest_seq  = min(succ.lowest_seq, sat.lowest_seq);
                succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
            }
        } else {
            dprintln("     Case 1.2.1".to_string());
            // extends a single succ to the left and right
            ranges.push(succ.highest_out+1..sat.highest_out+1);
            succ.prev_tp     = min(succ.prev_tp,sat.prev_tp);
            succ.current_tp  = max(succ.current_tp, sat.current_tp);
            succ.lowest_seq  = min(succ.lowest_seq, sat.lowest_seq);
            succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
            succ.lowest_out  = min(succ.lowest_out, sat.lowest_out);
            succ.highest_out = max(succ.highest_out, sat.highest_out);
        }
    } else {
        dprintln("     Case 2".to_string());
        //Sat  SatA { prev_tp: 35, current_tp: 35, lowest_seq: 35, lowest_out: 37, highest_seq: 49, highest_out: 44, init: true }
        //Succ SatA { prev_tp: 39, current_tp: 46, lowest_seq: 39, lowest_out: 44, highest_seq: 49, highest_out: 49, init: true }

        // =>  SatA { prev_tp: 35, current_tp: 46, lowest_seq: 35, lowest_out: 37, highest_seq: 49, highest_out: 49, init: true }
        // extends a single succ to the left
        dprintln(format!("     low {} .. succ.low {}", sat.lowest_out, succ.lowest_out));
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.prev_tp     = min(succ.prev_tp, sat.prev_tp);
        succ.current_tp  = max(succ.current_tp, sat.current_tp);
        succ.lowest_out  = min(succ.lowest_out, sat.lowest_out);
        succ.lowest_seq  = min(succ.lowest_seq, sat.lowest_seq);
        succ.highest_seq = max(succ.highest_seq, sat.highest_seq);
        succ.highest_out = max(succ.highest_out, sat.highest_out);
        dprintln(format!("        After Succ {:?}", succ));
    }

    betas.beta_satisfactions_sat_a[index] = succ;
    ranges
}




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
        //println!("   {:?}", valuation);
        // find relevant entries
        if !sats.beta_satisfactions_sat_a.is_empty() || !sats.parked.is_empty() {
            dprintln(format!(" Before {}", sats));
            //println!("   {:?}", valuation);
            // perform the update
            let res = insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq);
            if !res.is_empty() {
                result.push((valuation.clone(), res));
            }
            dprintln(format!(" After {}", sats));
        }
    }
    result
}

fn insert_alpha_sats_update(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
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
        dprintln("   Early exit".to_string());
        return vec![];
    }

    if ind_a_op.is_some() && sats.beta_satisfactions_sat_a.len() == 1 && sats.parked.is_empty() {
        dprintln("   Simple case".to_string());
        return insert_alpha_sats_update_simple(sats, new_interval, interval, obs_seq);
    }

    if park_a_op.is_some() && sats.beta_satisfactions_sat_a.is_empty() && sats.parked.len() > 0 {
        dprintln("   Unpark".to_string());
        dprintln(format!("     Before alpha update: {}", sats));
        let mut res = Vec::new();
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
        dprintln(format!("     After alpha update: {}", sats));
        return res;
    }

    let mut res = Vec::new();
    if park_a_op.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            dprintln(format!("  Unparked Sat {:?}", sat));
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    if ind_a_op.is_none() {
        dprintln(format!("     After alpha update: {:?}", sats));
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

    dprintln(format!("  Updates {:?}", pending_updates));
    //dprintln(format!("  State:  {}", sats));

    if pending_updates.is_empty() {
        dprintln(format!("     After alpha update: {}", sats));
        return res
    }

    dprintln(format!("  Updates {:?}", pending_updates));

    // if equal to time prodecure divert to a function and add the pred check

    let mut results = perform_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn perform_updates(sats: &mut Sats, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    dprintln(format!("Perform updates"));
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0isize;
    let mut remove = false;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;
        dprintln(format!("Beta index {:?}", beta_index));
        dprintln(format!("Index      {:?}", adjusted_beta_index));

        // might be out of bounds after modifying the vector add check
        let mut new_beta = sats.beta_satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();
        dprintln(format!("Beta: {:?}", new_beta));
        //validate_sat(new_beta.clone(), "\ninsert_alpha_sats_update before");

        // first merge with successors and if touches_pred merge with pred as last step

        let touches_pred = if adjusted_beta_index > 0 {
            if let Some(pred) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index-1) {
                pred.highest_out >= new_lowest || pred.highest_out+1 >= new_lowest
            } else { false }
        } else { false };

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index+1) {
            //validate_sat(succ.clone(), "\ninsert_alpha_sats_update succ before");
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
                dprintln("    Overlap".to_string());
                //over_extends = new_highest > succ.highest;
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
            //validate_sat(succ.clone(), "insert_alpha_sats_update succ after");
        } else {
            dprintln("    Other".to_string());
            dprintln(format!("     Before Beta: {:?}", new_beta));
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

            dprintln(format!("     After Beta: {:?}", new_beta));

            beta_update = true;
            update_counter += 1;
        }


        if touches_pred {
            dprintln(format!("Newest low {:?} high {:?}  update {:?} remove {:?}", new_lowest, new_highest,  beta_update, remove));
            dprintln(format!("Before {:?}", sats.beta_satisfactions_sat_a));
            if beta_update {
                sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
                sats.beta_satisfactions_sat_a[adjusted_beta_index] = new_beta;
            }

            if remove {
                sats.beta_satisfactions_sat_a.remove(adjusted_beta_index);
                remove = false;
            }

            let mut succ = sats.beta_satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();

            // merge (adjusted_beta_index-1) and (adjusted_beta_index[the succ after removing])
            let mut remove_stack = Vec::new();
            let mut ind = adjusted_beta_index-1;
            let mut local_off_set = 0;
            loop {
                if let Some(pred) = sats.beta_satisfactions_sat_a.get(ind) {
                    let touches = pred.highest_out >= new_lowest || pred.highest_out+1 >= new_lowest;
                    let overreaches = new_lowest < pred.lowest_out;
                    if touches && overreaches {
                        // continue
                        remove_stack.push(sats.beta_satisfactions_sat_a.remove(ind));
                        local_off_set += 1;
                    } else if touches {
                        // consider that one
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
                dprintln(format!("  lowest pred {:?}", lowest_pred));
                if lowest_pred.lowest_out > new_lowest {
                    dprintln(format!("   case 1"));
                    results.push(new_lowest..lowest_pred.lowest_out);
                    succ.lowest_out = new_lowest;
                } else {
                    if lowest_pred.highest_out+1 == succ.lowest_out {
                        dprintln(format!("   case 2"));
                        results.push(new_lowest..new_lowest+1);
                    } else {
                        dprintln(format!("   case 3"));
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

            dprintln(format!("After {:?}", sats.beta_satisfactions_sat_a));
            dprintln(format!(" Results {:?}", results));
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
    dprintln(format!("  After {}: ", sats));
    results
}


fn insert_alpha_sats_unpark(sats: &mut Sats, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    //println!("        Range {lower}..{upper}");
    //println!("        New interval {:?}", new_interval);
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            //validate_sat(sat.clone(), "insert_alpha_sats_unpark before");
            //println!("        Before Sat {:?}", sat);
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };
            //println!("        Outside {lower}  {upper}");
            //println!("   sat.lowest_seq {:?} >= lower {lower} || sat.lowest_seq+1 {} == lower {lower}) && sat.highest_seq {} < upper {upper} ", sat.lowest_seq, sat.lowest_seq+1, sat.highest_seq);
            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq < upper {
                //println!("        Inside {lower}  {upper}");
                //sat.lowest_seq = lower;
                sat.highest_seq = upper;
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    //println!("           New {new_low}  {new_up}");
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        //println!("             Equal");
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        //println!("             Unequal");
                        if new_low <= sat.highest_seq {
                            if new_low > sat.lowest_out {
                                sat.lowest_out = new_low;
                                sat.highest_out = new_low;
                                sat.init = true;
                            }
                        }

                        if new_up <= sat.highest_seq {
                            //println!("          new up <= highest seq {} {}", new_up, sat.highest_seq);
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
            //validate_sat(sat.clone(), "insert_alpha_sats_unpark after");
            //println!("        After Sat {:?}", sat);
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

fn insert_alpha_sats_update_simple(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(0) {
        //validate_sat(sat.clone(), "insert_alpha_sats_update_simple before");
        dprintln(format!("     Before Sat: {:?}", sat));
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
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                dprintln(format!("     new: {:?}", (new_low, new_up)));
                dprintln(format!("       new {:?} > high_out {:?}", new_up, sat.highest_out));
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        dprintln(format!("       Case 1 new {:?}  high_out {} high_seq {}", new_up, sat.highest_out, sat.highest_seq));
                        res.push(sat.highest_out + 1..sat.highest_seq + 1);
                        sat.highest_out = sat.highest_seq;
                    } else {
                        dprintln(format!("       Case 2 new {:?}  high_out {}", new_up, sat.highest_out));
                        res.push(sat.highest_out + 1..new_up + 1);
                        sat.highest_out = new_up;
                    }
                }

                if new_low < sat.lowest_out {
                    dprintln(format!("       Case 3 new {:?}  high_out {}", new_low, sat.highest_out));
                    res.push(new_low..sat.lowest_out);
                    sat.lowest_out = new_low;
                }
            }
        }

        //validate_sat(sat.clone(), "insert_alpha_sats_update_simple after");
        //println!("     {:?}", sat);
        dprintln(format!("     After Sat: {:?}", sat));
    }
    return res
}

fn insert_alpha_sats_update_multiple(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        //println!("insert alpha {:?}", sat);
        //validate_sat(sat.clone(), "\ninsert_alpha_sats_update_multiple before");
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        //println!(" {:?}", new_interval);
        //println!(" {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));

        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower || (sat.highest_seq >= lower && sat.highest_seq < upper);;

        //println!("  Connects {:?}", connects);
        //println!("  highest_seq {:?} < upper {:?}", sat.highest_seq, upper);
        //println!("  lowest_out  {:?} > lower {:?}", sat.lowest_out, lower);
        //println!("  high_seq {:?} < upper {:?} => {:?}", sat.highest_seq, upper, sat.highest_seq < upper);

        if (sat.highest_seq < upper || sat.lowest_out > lower) && connects {
            //println!("  Inside");
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.highest_seq = upper;
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        //sat.highest_out = sat.highest_seq;
                        upper_op = Some(sat.highest_seq);
                    } else {
                        //sat.highest_out = new_up;
                        upper_op = Some(new_up);
                    }
                }

                if new_low < sat.lowest_out {
                    //sat.lowest_out = new_low;
                    lower_op = Some(new_low);
                }
            }
        }
        //validate_sat(sat.clone(), "insert_alpha_sats_update_multiple after");
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_sats_update_multiple_2(sats: &mut Sats, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let mut lower_op = None;
    let mut upper_op = None;
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        //validate_sat(sat.clone(), "\ninsert_alpha_sats_update_multiple_2 before");
        let (lower, upper) = match new_interval {
            Literal(a) => {(a as usize, a as usize)}
            Interval(a, b) => {(a as usize, b as usize)}
        };

        dprintln(format!("    Sat {:?}", sat));
        dprintln(format!("    New Interval {:?}", (lower, upper)));
        dprintln(format!("    {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)));

        let connects = sat.lowest_seq >= lower || sat.lowest_seq+1 == lower || (sat.highest_seq >= lower && sat.highest_seq < upper);
        dprintln(format!("  connects {connects} => seq {} < upper {} || out {} > low {}", sat.highest_seq, upper, sat.lowest_out, lower));
        if (sat.highest_seq < upper || sat.lowest_out > lower) && connects {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                sat.highest_seq = upper;
                if new_up > sat.highest_out {
                    if new_up > sat.highest_seq {
                        //sat.highest_out = sat.highest_seq;
                        upper_op = Some(sat.highest_seq);
                    } else {
                        //sat.highest_out = new_up;
                        upper_op = Some(new_up);
                    }
                }

                if new_low < sat.lowest_out {
                    //sat.lowest_out = new_low;
                    lower_op = Some(new_low);
                }
            }

            if let Some((new_low, _new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
                if new_low < sat.lowest_out {
                    //sat.lowest_out = new_low;
                    lower_op = Some(new_low);
                }
            }
        }
        //validate_sat(sat.clone(), "insert_alpha_sats_update_multiple_2 after");
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(up)) => Some((up, up)),
        (Some(low), None) => Some((low, low)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<(usize, usize)> {
    //println!("Func: insert_alpha_compute_sat");
    //println!("   Obs_seq: {:?}", obs_seq.observations);
    //println!("   {:?}", interval);
    //println!("   tp {:?}", tp);
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();
            //println!("      Literal Interval [{:?},{:?})", lower_bound_ts, upper_bound_ts);
            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();
            //println!("      Case Interval [{:?},{:?}]", snd_lower_bound_ts, fst_upper_bound_ts);
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                InfinityIntervalsReturn::Literal(b) => { Some((b,b)) }
                InfinityIntervalsReturn::Interval(a, b) => { Some((a,b)) }
                _ => { None }
            }
        }
        _ => { None }
    }
}



pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequence, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    //println!("\nTime update Variant {:?}", tp);
    let mut result = Vec::new();
    if beta_alpha.satisfactions.satisfactions.len() > 0 {
        let new_interval_op = beta_alpha.satisfactions.get(tp);
        for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
            dprintln(format!(" PSEQ    {:?}", beta_alpha.satisfactions.satisfactions));
            dprintln(format!(" Obsseq: {:?}", obs_seq.observations));
            dprintln(format!(" Before {:?} -> Sats: {}", valuation, sats));
            if !sats.beta_satisfactions_sat_a.is_empty() || !sats.parked.is_empty(){
                let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
                if !res.is_empty() {
                    result.push((valuation.clone(), res));
                }
            }
            //println!(" After {:?} -> Sats: {}", valuation, sats);
        }
    }
    //println!("{:?}\n", result);
    result
}

fn update_time_sats(sats: &mut Sats, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    /*
        1. sats empty and parked empty
            return empty vec
        2. sats empty and parked not empty
            insert all parked
        3. sats non empty but parked empty
            3.1 all sats curr==prev
                trivial update
            3.2 not all curr==prev
                non trivial update
        4. sats non empty and parked non empty
            insert all parked; perform curr==prev and curr!=prev updates
    */

    dprintln("  Update Time Sats".to_string());
    //println!("    Range {:?}", relevant_range);

    if new_interval_op.is_none() {
        dprintln("   Early exit".to_string());
        return vec![]
    }

    //let end = if relevant_range.end > 0 { relevant_range.end-1} else { relevant_range.end };
    //let start = if relevant_range.start > tp { tp } else {relevant_range.start};
    let relevant_interval = Interval(relevant_range.start as u64, relevant_range.end as u64);
    let new_interval = new_interval_op.unwrap();
    let range_opt = sats.relevant_sats_a_b(relevant_interval);
    let parked_opt = sats.relevant_sats_parked_a_b(relevant_interval);
    //println!("   range opt {:?}", range_opt);
    //println!("   parke opt {:?}", parked_opt);
    if range_opt.is_none() && parked_opt.is_none() {
        dprintln("   Base case".to_string());
        return vec![]
    }

    if sats.beta_satisfactions_sat_a.is_empty() && parked_opt.is_some() && sats.parked.len() > 0 {
        dprintln("   Unpark".to_string());
        let mut res = Vec::new();
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        //println!("   Parked op {:?}..{:?}", lower_ind, upper_ind);
        //println!("    new interval {:?}", new_interval);
        for sat in insert_time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            //println!("    sat {:?}", sat);
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
        dprintln(format!("   Res {:?}", res));
        return res
    }

    if sats.beta_satisfactions_sat_a.len() == 1 && sats.parked.is_empty() {
        dprintln("   Simple update".to_string());
        return time_update(sats, interval, obs_seq, 0 )
    }

    dprintln("   unpark and insert".to_string());
    //unpark and insert
    let mut res = Vec::new();
    if parked_opt.is_some() && sats.parked.len() > 0 {
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        for sat in time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            //validate_sat(sat.clone(), "\nunpark and insert");
            dprintln("   Insert into".to_string());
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
        //println!("    Index {:?}", index);
        if let Some((new_lower, new_upper)) = time_update_vals(sats, interval, obs_seq, index) {
            pending_updates.push((index, new_lower, new_upper));
        }
    }

    dprintln(format!("  Before Pending updates {:?}", pending_updates));
    if pending_updates.is_empty() {
        return res
    }

    dprintln(format!("  After Pending updates {:?}", pending_updates));
    dprintln(format!("   Sats {:?}", sats.beta_satisfactions_sat_a));

    /*let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    results.append(&mut res);
    let mut off_set = 0isize;
    let mut remove = false;
    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = (beta_index as isize - off_set) as usize;

        // might be out of bounds after modifying the vector add check
        let beta = sats.beta_satisfactions_sat_a.get(adjusted_beta_index).unwrap().clone();
        dprintln(format!("Beta: {:?}", beta));
        let mut new_beta = beta.clone();

        // todo need to check left connect...
        let touches_pred = if adjusted_beta_index > 0 {
            if let Some(pred) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index-1) {
                pred.highest_out >= new_lowest
            } else { false }
        } else { false };

        if touches_pred {
            println!("################");
        }

        //let mut over_extends = false;
        let mut beta_update = false;
        if let Some(succ) = sats.beta_satisfactions_sat_a.get_mut(adjusted_beta_index + 1) {
            let overlap = new_highest >= succ.lowest_out || new_highest + 1 == succ.lowest_out;
            if !overlap {
                dprintln(format!("    Time No overlap"));
                println!("  New lowest {:?}", new_lowest);
                dprintln(format!("beta {:?}", new_beta));
                if new_lowest < new_beta.lowest_out {
                    results.push(new_lowest..new_beta.lowest_out);
                    dprintln(format!(" case 1 {:?}", new_lowest..new_beta.lowest_out));
                    new_beta.lowest_out = new_lowest;
                }
                // case 1 no overlap output data adjust new_highest
                if new_highest > new_beta.highest_out {
                    results.push(new_beta.highest_out+1..new_highest+1);
                    dprintln(format!(" case 2 {:?}", new_beta.highest_out+1..new_highest+1));
                    new_beta.highest_out = new_highest;
                }
                //new_beta.current_tp = succ.current_tp;
                beta_update = true;
                update_counter += 1;
            } else {
                dprintln("    Time Overlap".to_string());
                dprintln(format!("beta {:?}", new_beta));
                dprintln(format!("succ {:?}", succ));

                results.push(new_beta.highest_out + 1..succ.lowest_out);

                //over_extends = new_highest > succ.highest;
                if new_lowest < new_beta.lowest_out {
                    results.push(new_lowest..new_beta.lowest_out);
                    succ.lowest_out = new_lowest;
                }

                succ.lowest_out = min(succ.lowest_out, beta.lowest_out);
                succ.lowest_seq = min(succ.lowest_seq, beta.lowest_seq);
                succ.prev_tp = min(succ.prev_tp, beta.prev_tp);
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
            dprintln("    Time Other".to_string());
            dprintln(format!("     Before Beta: {:?}", new_beta));
            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }

            if new_highest > new_beta.highest_out {
                if new_highest <= new_beta.highest_seq {
                    results.push(new_beta.highest_out+1..new_highest+1);
                    new_beta.highest_out = new_highest;
                } else {
                    results.push(new_beta.highest_out+1..new_beta.highest_seq+1);
                    new_beta.highest_out = new_beta.highest_seq;
                }

            }
            dprintln(format!("     After Beta: {:?}", new_beta));

            beta_update = true;
            update_counter += 1;
        }

        if beta_update {
            sats.max_tp = max_tp(sats.max_tp, max(new_beta.highest_out, new_highest));
            sats.beta_satisfactions_sat_a[adjusted_beta_index] = new_beta.clone();
        }

        if remove {
            sats.beta_satisfactions_sat_a.remove(adjusted_beta_index);
            remove = false;
        }
    }

    results*/
    let mut results = perform_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn time_update(sats: &mut Sats, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        //validate_sat(sat.clone(), "\ntime_update before");
        //println!("    Before Sat: {:?}", sat);
        if sat.prev_tp == sat.current_tp {
            //println!("       1");
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                //println!("         New low {new_low}     New up {new_up}");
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
            //println!("    After Sat: {:?}", sat);
        } else {
            //println!("       2");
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
                    //println!("       3");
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
                (_, _) => {/*println!("       4");*/}
            }
        }
        //validate_sat(sat.clone(), "time_update after");
    }
    result
}

fn time_update_vals(sats: &mut Sats, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    //println!("  Time update vals");
    if let Some(sat) = sats.beta_satisfactions_sat_a.get_mut(index) {
        //println!("   Sat {:?}", sat);
        if sat.prev_tp == sat.current_tp {
            //println!("     Case 1");
            let mut l = None;
            let mut r = None;
            //println!("       {:?}", insert_alpha_compute_sat(obs_seq, interval, sat.current_tp));
            //println!("        {} > {}", sat.highest_seq, sat.highest_out);
            //if sat.highest_seq > sat.highest_out {
            if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                if new_low < sat.lowest_out {
                    l = Some(new_low);
                }

                if new_up > sat.highest_out {
                    r = Some(new_up);
                }
            }
            //}

            return match (l, r) {
                (Some(x), Some(y)) => Some((x,y)),
                (Some(x), None) | (None, Some(x)) => Some((x,x)),
                (_,_) => None
            }
        } else {
            //println!("     Case 2");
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

fn insert_time_sats_unpark(sats: &mut Sats, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    //println!("    Insert alpha sats unpark");
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    //println!("     Range {lower}..{}", upper+1);
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            //validate_sat(sat.clone(), "\ninsert_time_sats_unpark before");
            //println!("     Sat: {:?}", sat);
            //println!("     Interval: {:?}", new_interval);
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };

            //println!("     Lower {lower}   upper {upper}");

            //println!("     {:?} >= {:?} || {:?} == {:?}  ==> {:?}", sat.lowest_seq, lower, sat.lowest_seq+1, lower);
            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq <= upper {
                //println!("     Obsseq {:?}", obs_seq.observations);
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    sat.highest_seq = upper;
                    //println!("      new_low {new_low}\n      new_up {new_up}");
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        //println!("        Equal");
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        //println!("        Unequal");
                        if new_low <= sat.highest_seq {
                            //println!("          new low <= highest seq {} {}", new_low, sat.highest_seq);
                            if new_low > sat.lowest_out {
                                //println!("           new low > lowest out {} {}", new_low, sat.lowest_out);
                                sat.lowest_out = new_low;
                                sat.highest_out = new_low;
                                sat.init = true;
                            }
                        }

                        if new_up <= sat.highest_seq {
                            //println!("          new up <= highest seq {} {}", new_up, sat.highest_seq);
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
            //println!("     Sat: {:?}", sat);
            //validate_sat(sat.clone(), "insert_time_sats_unpark after");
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
        if current_range.end >= range.start - 1 {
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

fn time_sats_unpark(sats: &mut Sats, lower: usize, upper: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<SatA> {
    let mut pending_updates = Vec::new();
    let mut to_remove : Vec<usize> = Vec::new();
    //println!("        Range {lower}..{upper}");
    //println!("        New interval {:?}", new_interval);
    for index in lower..upper+1 {
        if let Some(sat) = sats.parked.get_mut(index) {
            //validate_sat(sat.clone(), "insert_alpha_sats_unpark before");
            //println!("   \nBefore Sat {:?}", sat);
            let (lower, upper) = match new_interval {
                Literal(a) => { (a as usize, a as usize) }
                Interval(a, b) => { (a as usize, b as usize) }
            };
            //println!("   Outside {lower}  {upper}");
            if (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq <= upper {
                //println!("        Inside {lower}  {upper}");
                //sat.lowest_seq = lower;
                sat.highest_seq = upper;
                if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
                    //println!("           New {new_low}  {new_up}");
                    if sat.highest_seq < new_low {
                        break
                    }

                    if new_low == new_up {
                        //println!("             Equal");
                        if new_up <= sat.highest_seq {
                            sat.lowest_out = new_low;
                            sat.highest_out = new_up;
                            sat.init = true;
                        }
                    } else {
                        //println!("             Unequal");
                        if new_low <= sat.highest_seq {
                            if new_low > sat.lowest_out {
                                sat.lowest_out = new_low;
                                sat.highest_out = new_low;
                                sat.init = true;
                            }
                        }

                        if new_up <= sat.highest_seq {
                            //println!("          new up <= highest seq {} {}", new_up, sat.highest_seq);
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
            //validate_sat(sat.clone(), "insert_alpha_sats_unpark after");
            //println!("        After Sat {:?}\n", sat);
        }
    }

    //println!("\n");

    let mut offset = 0;
    for index in to_remove {
        let new_sat = sats.parked.remove(index-offset);
        pending_updates.push(new_sat);
        offset += 1;
    }

    pending_updates
}

fn validate_sat(s: SatA, msg: &str) {
    if s.lowest_out > s.highest_seq || s.lowest_out > s.highest_out || s.highest_out > s.highest_seq || s.highest_out > s.highest_seq {
        println!("{msg} -> {:?}", s);
    }
}

#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
    use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{init_overlap_free_partial_past, OverlapFreePartialSequencesPast};
    use crate::operators::data_structures::overlap_free_partial_sequences::past::shared_functionalities::{init_sat_a};
    use crate::operators::data_structures::overlap_free_partial_sequences::past::variant_a_b::{insert_beta_variant};
    use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::TS;
    use crate::types::Valuation;

    #[test]
    fn insert_with_complete_information() {
        let data = vec![1,3,5,5];
        let mut a = init_sat_a(5, 1, 2, 8, 8, true);
        a.prev_tp = 1;
        let expected_state = vec![a];
        let expected_output = vec![2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(1), TS::FINITE(4));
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
            println!("RES {:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_without_complete_information() {
        let data = vec![1,3,5,5];
        let expected_state = vec![init_sat_a(1, 1, 1, 1, 1, false), init_sat_a(3, 3, 3, 3, 3, false), init_sat_a(5, 5, 5, 5, 5, false)];
        let expected_output : Vec<usize> = vec![];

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
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().parked);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().parked);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_with_incomplete_information() {
        let data = vec![1,3,5,5];
        let expected_state = vec![init_sat_a(1, 1, 3, 4,4, true)];
        let expected_output = vec![3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(2), TS::FINITE(4));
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
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().parked);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_pred_and_succ() {
        let data = vec![1,5];
        let mut a = init_sat_a(5, 1, 2, 8, 8, true);
        a.prev_tp = 1;
        let expected_state = vec![a];
        let expected_output = vec![2usize,3usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(1), TS::FINITE(4));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..9 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}
            let _ = insert_beta_variant(&mut betas, vec![Int(0)], 3usize, &mut obs_seq);

            let mut output = Vec::new();
            for d in perm {
                println!("Beta {:?}", d);
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                println!("res {:?}", res.1);
                println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn insert_pred_and_succ_bordering() {
        let data = vec![1,3,5];
        let expected_state = vec![
            init_sat_a(1,1, 2, 6, 2, true),
            init_sat_a(3,3, 4, 6, 4, true),
            init_sat_a(5,5, 6, 6, 6,true)
        ];
        let expected_output = vec![2usize,4usize,6usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(1), TS::FINITE(1));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);
            for i in 0..7 { betas.satisfactions.insert(i); obs_seq.insert(i,i)}

            let mut output = Vec::new();
            for d in perm {
                let res = insert_beta_variant(&mut betas, vec![Int(0)], *d as usize, &mut obs_seq);
                flatten(res.1, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn time_update() {
        let data : Vec<usize> = vec![1,2,3];
        let expected_state = vec![init_sat_a(0,0, 1, 3, 3, true)];
        let expected_output : Vec<usize> = vec![1,2,3];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let interval = TimeInterval::new(TS::FINITE(1), TS::FINITE(3));
            let mut obs_seq = ObservationSequence::init();
            let mut betas = init_overlap_free_partial_past(interval);

            betas.insert_beta(vec![Int(0)], 0, &mut obs_seq);
            obs_seq.insert(0, 0);
            let mut output = Vec::new();

            //println!("Start Loop");
            for d in perm.clone() {
                let res = betas.insert_alpha(*d, &mut obs_seq);
                for r in res {
                    flatten(r.1, &mut output);
                }

                obs_seq.insert(*d, *d);

                let ts = *d;
                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                if let Some(range) = relevant_range_a_b(lower, upper, &mut obs_seq, *d) {
                    //println!(" tp {ts} ts {ts}\n Range: {:?}\n Obs: {:?}", range, obs_seq.observations);
                    let res = betas.insert_time(&mut obs_seq, range, ts);
                    for r in res {
                        flatten(r.1, &mut output);
                    }
                }

                //println!("\nIter\n");
            }

            // issues: init not flagged
            //         lowest_out to low

            assert_eq!(process_res(&mut output), expected_output);
            println!("{:?}", betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);
            assert_eq!(expected_state, betas.subscribers.get(&vec![Int(0)]).unwrap().beta_satisfactions_sat_a);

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

    fn relevant_range_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
        //println!("------Tp {tp}   Lower {:?}    Upper {:?}", lower, upper);
        let mut range = Some(0..tp);
        if lower.is_some() && upper.is_some() {
            //println!("   Both {:?}", obs_seq.observations);
            match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                Literal(a) => {
                    //println!("     a {a}");
                    //println!("     {:?}..{:?}  {:?}", a, a+1, tp);
                    range = Some(build_range(a..a+1, tp))
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("     a {a} b {b}");
                    range = Some(build_range(a..b+1, tp))
                }
                _ => {}
            }
        } else if lower.is_some() {
            // println!("   lower is some {:?}", obs_seq.observations);
            match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                Literal(a) => {
                    //println!("     a {a}");
                    range = Some(build_range(0..a+1, tp))
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("     a {a} b {b}");
                    range = Some(build_range(a..b+1, tp))
                }
                _ => {}
            }
        };
        //println!("------Range {:?}", range);
        range
    }

    fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
        if tp < range.end {
            //println!("        0");
            tp..range.end
        } else if tp > range.end {
            //println!("        1");
            range.start..tp
        } else {
            //println!("        2");
            range
        }
    }
}