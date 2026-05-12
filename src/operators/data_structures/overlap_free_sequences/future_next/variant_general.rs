use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::future_next::shared_functionalities::find_neighbours;
use crate::operators::data_structures::overlap_free_sequences::types::{NextSat};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::future_temporal::future_shared_functionalities::mem_until;
use crate::timeunits::TimeInterval;

pub fn next_general_insert(
    betas: &mut NextSatisfactionsGeneral,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    }
    if let Some(init) = compute_satisfaction(tp, time_interval, obs_seq) {
        if init {
            insert_into_sats(betas, tp)
        } else {
            insert_into_park(betas, tp)
        }
    } else {
        vec![]
    }
}

fn compute_satisfaction(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<bool> {
    let predecessor = tp - 1;
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(exact_tp_ts) => {
            match obs_seq.associated_interval_tp(predecessor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    if mem_until(exact_tp_ts, exact_succ_ts, interval) {
                        Some(true)
                    } else {
                        None
                    }
                }
                InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                    let low_in = mem_until(exact_tp_ts, low_inexact, interval);
                    let low_up = mem_until(exact_tp_ts, up_inexact, interval);
                    if low_in && low_up {
                        Some(true)
                    } else {
                        Some(false)
                    }
                }
                InfinityIntervalsReturn::Empty => Some(false),
            }
        }
        InfinityIntervalsReturn::Interval(lower_ts, upper_ts) => {
            match obs_seq.associated_interval_tp(predecessor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    let low = mem_until(lower_ts, exact_succ_ts, interval);
                    let up = mem_until(upper_ts, exact_succ_ts, interval);

                    let lower_is_higher = !interval.is_infinite()
                        && lower_ts > exact_succ_ts + interval.get_raw_end();
                    let higher_is_higher = exact_succ_ts + interval.get_start() > upper_ts;
                    if lower_is_higher || higher_is_higher {
                        None
                    } else {
                        if low && up {
                            Some(true)
                        } else {
                            Some(false)
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(_low_inexact, _up_inexact) => Some(false),
                InfinityIntervalsReturn::Empty => Some(false),
            }
        }
        InfinityIntervalsReturn::Empty => Some(false),
    }
}

fn insert_into_park(betas: &mut NextSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
    if betas.parked.is_empty() {
        betas.parked.push(tp)
    } else {
        betas.parked.push(tp);
        betas.parked.sort()
    }
    vec![]
}

fn insert_into_sats(betas: &mut NextSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
    let lowest = tp - 1;
    if betas.satisfactions.is_empty() {
        betas.satisfactions.push(NextSat::new((tp, lowest)));
        return vec![lowest..tp];
    }

    let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions, tp);
    let pred_overlap = if opt_pred.is_some() {
        let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().tp;
        highest == lowest
    } else {
        false
    };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = betas.satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
        tp == lowest
    } else {
        false
    };

    if !pred_overlap && !succ_overlap {
        // trivial insert no overlap
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap() + 1
        };
        betas
            .satisfactions
            .insert(index, NextSat::new((tp, lowest)));
        vec![lowest..tp]
    } else if pred_overlap && !succ_overlap {
        let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
        let range = pred.tp..tp;
        pred.lowest = tp;
        vec![range]
    } else if !pred_overlap && succ_overlap {
        let succ = betas.satisfactions.get_mut(opt_succ.unwrap()).unwrap();
        succ.lowest = lowest;
        vec![lowest..tp]
    } else {
        let succ = betas.satisfactions.remove(opt_succ.unwrap());
        let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
        pred.tp = succ.tp;
        vec![lowest..tp]
    }
}

pub fn next_general_update(
    betas: &mut NextSatisfactionsGeneral,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let mut result = Vec::new();
    for unparked_tp in unpark_sats(betas, time_interval, obs_seq, relevant_tp) {
        result.append(&mut insert_into_sats(betas, unparked_tp))
    }
    result
}

fn unpark_sats(
    betas: &mut NextSatisfactionsGeneral,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<usize> {
    let mut remove_indices = Vec::new();
    for tp in relevant_tp.start..relevant_tp.end + 1 {
        if let Ok(index) = betas.parked.binary_search(&tp) {
            if let Some(tp) = betas.parked.get(index) {
                if let Some(init) = compute_satisfaction(*tp, time_interval, obs_seq) {
                    if init {
                        remove_indices.push((index, true));
                    }
                } else {
                    remove_indices.push((index, false))
                }
            }
        }
    }

    let mut off_set = 0;
    let mut results = Vec::new();
    for (index, keep) in remove_indices {
        let tp = betas.parked.remove(index - off_set);
        if keep {
            results.push(tp)
        }
        off_set += 1usize;
    }

    results
}

pub fn clean_up(betas: &mut NextSatisfactionsGeneral, frontier_tp: usize) -> CleanUp {
    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;

    loop {
        if let Some(prev) = betas.satisfactions.get(0) {
            if prev.lowest <= frontier_tp {
                opt_up = Some(running_index);
            } else {
                break;
            }
        } else {
            break;
        }
        if running_index < betas.satisfactions.len() {
            running_index += 1
        } else {
            break;
        }
    }

    if let Some(up) = opt_up {
        if up + 1 == betas.satisfactions.len() {
            if betas.parked.is_empty() {
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.clear();
                CleanUp::Keep
            }
        } else {
            let _ = betas.satisfactions.drain(0..=up);
            CleanUp::Keep
        }
    } else {
        CleanUp::Keep
    }
}
