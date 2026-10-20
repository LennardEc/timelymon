use std::ops::Range;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
use crate::operators::data_structures::runs::parked::{one_by_one, Probe};
use crate::operators::data_structures::runs::record::neighbours;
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
    match probe(tp, time_interval, obs_seq) {
        Probe::Placed(()) => insert_into_sats(&mut betas.satisfactions, tp),
        Probe::Waiting => {
            betas.parked.park(Run::point(tp), ());
            vec![]
        }
        Probe::Dead => vec![],
    }
}

/// The beta at `tp` (above 0) against the timestamps known now: NEXT holds
/// at the time point before when the gap from that time point's timestamp to
/// this one's lies in the window. Placed when it certainly does, dead when it
/// certainly does not (both timestamps known, or this one bounded by its
/// known neighbours on a side that rules the window out), waiting otherwise.
pub(crate) fn probe(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Probe<()> {
    let predecessor = tp - 1;
    match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(exact_tp_ts) => {
            match obs_seq.associated_interval_tp(predecessor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    if mem_until(exact_tp_ts, exact_succ_ts, interval) {
                        Probe::Placed(())
                    } else {
                        Probe::Dead
                    }
                }
                InfinityIntervalsReturn::Interval(low_inexact, up_inexact) => {
                    let low_in = mem_until(exact_tp_ts, low_inexact, interval);
                    let low_up = mem_until(exact_tp_ts, up_inexact, interval);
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
            match obs_seq.associated_interval_tp(predecessor) {
                InfinityIntervalsReturn::Literal(exact_succ_ts) => {
                    let low = mem_until(lower_ts, exact_succ_ts, interval);
                    let up = mem_until(upper_ts, exact_succ_ts, interval);

                    let lower_is_higher = !interval.is_infinite()
                        && lower_ts > exact_succ_ts + interval.get_raw_end();
                    let higher_is_higher = exact_succ_ts + interval.get_start() > upper_ts;
                    if lower_is_higher || higher_is_higher {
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

fn insert_into_sats(satisfactions: &mut Vec<NextSat>, tp: usize) -> Vec<Range<usize>> {
    let lowest = tp - 1;
    if satisfactions.is_empty() {
        satisfactions.push(NextSat::new((tp, lowest)));
        return vec![lowest..tp];
    }

    let (opt_pred, opt_succ) = neighbours(satisfactions, tp);
    let pred_overlap = if opt_pred.is_some() {
        let highest = satisfactions.get(opt_pred.unwrap()).unwrap().tp;
        highest == lowest
    } else {
        false
    };

    let has_succ = opt_succ.is_some();
    let succ_overlap = if has_succ {
        let lowest = satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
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
        satisfactions.insert(index, NextSat::new((tp, lowest)));
        vec![lowest..tp]
    } else if pred_overlap && !succ_overlap {
        let pred = &mut satisfactions[opt_pred.unwrap()];
        let range = pred.tp..tp;
        pred.tp = tp;
        vec![range]
    } else if !pred_overlap && succ_overlap {
        let succ = &mut satisfactions[opt_succ.unwrap()];
        succ.lowest = lowest;
        vec![lowest..tp]
    } else {
        let succ = satisfactions.remove(opt_succ.unwrap());
        let pred = &mut satisfactions[opt_pred.unwrap()];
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
    // the parked points from the range's start up to its end, both included
    let Some(members) = betas.parked.within(relevant_tp.start, relevant_tp.end) else {
        return Vec::new();
    };
    let mut result = Vec::new();
    for (unparked, ()) in betas.parked.release(members, one_by_one(|tp, _| probe(tp, time_interval, obs_seq))) {
        result.append(&mut insert_into_sats(&mut betas.satisfactions, unparked.betas.lo))
    }
    result
}

/// Drops the runs whose first output lies at or below `frontier_tp` and the
/// parked points that are dead. The key is finished once neither a run nor a
/// parked point is left; a waiting point keeps it.
pub fn clean_up(
    betas: &mut NextSatisfactionsGeneral,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
) -> CleanUp {
    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;

    loop {
        if let Some(prev) = betas.satisfactions.get(running_index) {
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

    let interval = betas.interval;
    betas.parked.drop_dead(one_by_one(|tp, _| probe(tp, interval, obs_seq)));
    if let Some(up) = opt_up {
        let _ = betas.satisfactions.drain(0..=up);
    }
    if betas.satisfactions.is_empty() && betas.parked.is_empty() {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}
