use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::CleanUpReport;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
use crate::operators::data_structures::runs::parked::{one_by_one, Probe};
use crate::operators::data_structures::runs::record::neighbours;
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
    match probe(tp, time_interval, obs_seq) {
        Probe::Placed(()) => insert_into_sats(&mut betas.satisfactions, tp),
        Probe::Waiting => {
            betas.parked.park(Run::point(tp), ());
            vec![]
        }
        Probe::Dead => vec![],
    }
}

/// The beta at `tp` against the timestamps known now: PREVIOUS holds at the
/// next time point when the gap from this time point's timestamp to the
/// next one's lies in the window. Placed when it certainly does, dead when it
/// certainly does not (both timestamps known, or one of them bounded by its
/// known neighbours on a side that rules the window out), waiting otherwise.
pub(crate) fn probe(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Probe<()> {
    let successor = tp + 1;
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(exact_tp_ts) => {
            match obs_seq.associated_interval_tp(successor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    if mem_since(exact_tp_ts, exact_succ_ts, interval) {
                        Probe::Placed(())
                    } else {
                        Probe::Dead
                    }
                }
                InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                    let low_in = mem_since(exact_tp_ts, low_inexact, interval);
                    let low_up = mem_since(exact_tp_ts, up_inexact, interval);
                    if low_in && low_up {
                        Probe::Placed(())
                    } else {
                        Probe::Waiting
                    }
                }
                InfinityIntervalsReturn::Empty => Probe::Waiting,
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
                        Probe::Dead
                    } else if low && up {
                        Probe::Placed(())
                    } else {
                        Probe::Waiting
                    }
                }
                InfinityIntervalsReturn::Interval(_low_inexact, _up_inexact) => Probe::Waiting,
                InfinityIntervalsReturn::Empty => Probe::Waiting,
            }
        }
        InfinityIntervalsReturn::Empty => Probe::Waiting,
    }
}

fn insert_into_sats(satisfactions: &mut Vec<PrevSatA>, tp: usize) -> Vec<Range<usize>> {
    let highest = tp + 1;
    if satisfactions.is_empty() {
        satisfactions.push(PrevSatA::new((tp, highest)));
        return vec![highest..highest + 1];
    }

    let (opt_pred, opt_succ) = neighbours(satisfactions, tp);
    let pred_overlap = if opt_pred.is_some() {
        let highest = satisfactions.get(opt_pred.unwrap()).unwrap().highest;
        highest == tp
    } else {
        false
    };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let succ_tp = satisfactions.get(opt_succ.unwrap()).unwrap().tp;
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
        satisfactions.insert(index, PrevSatA::new((tp, highest)));
        vec![highest..highest + 1]
    } else if pred_overlap && !succ_overlap {
        let pred = satisfactions.get_mut(opt_pred.unwrap()).unwrap();
        let range = pred.highest + 1..highest + 1;
        pred.highest = highest;
        vec![range]
    } else if !pred_overlap && succ_overlap {
        let succ = satisfactions.get_mut(opt_succ.unwrap()).unwrap();
        succ.tp = tp;
        vec![highest..highest + 1]
    } else {
        let succ = satisfactions.remove(opt_succ.unwrap());
        let pred = satisfactions.get_mut(opt_pred.unwrap()).unwrap();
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
    // the parked points from the range's start up to its end, both included
    let Some(members) = betas.parked.within(relevant_tp.start, relevant_tp.end) else {
        return vec![];
    };
    let satisfactions = &mut betas.satisfactions;
    betas
        .parked
        .release(members, one_by_one(|tp, _| probe(tp, time_interval, obs_seq)))
        .into_iter()
        .flat_map(|(placed, ())| insert_into_sats(satisfactions, placed.betas.lo))
        .collect()
}

/// Drops the runs whose beta lies below `frontier_tp` and the parked points
/// that are dead. The key is finished once neither a run nor a parked point
/// is left: a waiting point keeps it, or the verdict that point emits once
/// its timestamps arrive would be lost.
pub fn clean_up(
    betas: &mut PrevSatisfactionsGeneral,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    state: &mut impl CleanUpReport,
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

    let interval = betas.interval;
    betas.parked.drop_dead(one_by_one(|tp, _| probe(tp, interval, obs_seq)));
    let runs_left = match up_opt {
        Some(up) => up + 1 < betas.satisfactions.len(),
        None => !betas.satisfactions.is_empty(),
    };
    if !runs_left && betas.parked.is_empty() {
        state.register_remove();
        CleanUp::CleanUp
    } else if let Some(up) = up_opt {
        let _ = betas.satisfactions.drain(..=up);
        state.register_modified();
        Keep
    } else {
        state.register_nothing();
        Keep
    }
}
