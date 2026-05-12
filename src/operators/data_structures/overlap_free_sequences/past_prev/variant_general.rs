use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::past_prev::shared_functionalities::find_neighbours_a_b;
use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::past_temporal::past_shared_functionalities::mem_since;
use crate::timeunits::TimeInterval;
use std::ops::Range;

pub fn prev_general_insert(
    betas: &mut PrevSatisfactionsGeneral,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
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
    let successor = tp + 1;
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(exact_tp_ts) => {
            match obs_seq.associated_interval_tp(successor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    if mem_since(exact_tp_ts, exact_succ_ts, interval) {
                        Some(true)
                    } else {
                        None
                    }
                }
                InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                    let low_in = mem_since(exact_tp_ts, low_inexact, interval);
                    let low_up = mem_since(exact_tp_ts, up_inexact, interval);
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
            match obs_seq.associated_interval_tp(successor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    let low = mem_since(lower_ts, exact_succ_ts, interval);
                    let up = mem_since(upper_ts, exact_succ_ts, interval);
                    let upper_is_lower = !interval.is_infinite()
                        && upper_ts + interval.get_raw_end() < exact_succ_ts;
                    let lower_is_upper = lower_ts + interval.get_start() > exact_succ_ts;
                    if upper_is_lower || lower_is_upper {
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

fn insert_into_park(betas: &mut PrevSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
    betas.parked.push(tp);
    betas.parked.sort();
    vec![]
}

fn insert_into_sats(betas: &mut PrevSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
    let highest = tp + 1;
    if betas.satisfactions.is_empty() {
        betas.satisfactions.push(PrevSatA::new((tp, highest)));
        return vec![highest..highest + 1];
    }

    let (opt_pred, opt_succ) = find_neighbours_a_b(&betas.satisfactions, tp);
    let pred_overlap = if opt_pred.is_some() {
        let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().highest;
        highest == tp
    } else {
        false
    };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let succ_tp = betas.satisfactions.get(opt_succ.unwrap()).unwrap().tp;
        highest == succ_tp
    } else {
        false
    };

    if !pred_overlap && !succ_overlap {
        let index = if has_succ {
            opt_succ.unwrap()
        } else {
            opt_pred.unwrap() + 1
        };
        betas
            .satisfactions
            .insert(index, PrevSatA::new((tp, highest)));
        vec![highest..highest + 1]
    } else if pred_overlap && !succ_overlap {
        let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
        let range = pred.highest + 1..highest + 1;
        pred.highest = highest;
        vec![range]
    } else if !pred_overlap && succ_overlap {
        let succ = betas.satisfactions.get_mut(opt_succ.unwrap()).unwrap();
        succ.tp = tp;
        vec![highest..highest + 1]
    } else {
        let succ = betas.satisfactions.remove(opt_succ.unwrap());
        let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
        pred.highest = succ.highest;
        vec![highest..highest + 1]
    }
}

pub fn prev_general_update(
    betas: &mut PrevSatisfactionsGeneral,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    unpark_sats(betas, time_interval, obs_seq, relevant_tp)
        .into_iter()
        .map(|unparked| insert_into_sats(betas, unparked))
        .flatten()
        .collect()
}

fn unpark_sats(
    betas: &mut PrevSatisfactionsGeneral,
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

pub fn clean_up(
    betas: &mut PrevSatisfactionsGeneral,
    frontier_tp: usize,
    state: &mut TemporalStateCleanerSpecial,
) -> CleanUp {
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(prev) = betas.satisfactions.get(running_index) {
            if prev.tp < frontier_tp {
                up_opt = Some(running_index);
            } else {
                break;
            }
        } else {
            break;
        }
        if running_index < betas.satisfactions.len() {
            running_index += 1;
        } else {
            break;
        }
    }

    if let Some(up) = up_opt {
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions.drain(..=up);
            state.register_modified();
            Keep
        }
    } else {
        state.register_nothing();
        Keep
    }
}
