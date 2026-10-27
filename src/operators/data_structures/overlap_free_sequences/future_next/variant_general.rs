use std::ops::Range;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::neighbour_position::NeighbourPosition;
use crate::operators::data_structures::runs::parked::{Parked, Probe};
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
    if tp == 0 || NextSatisfactionsGeneral::holds(&betas.satisfactions, tp) {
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

/// NEXT holds at the time point before its beta: a run of positions keeps
/// its last beta (`tp`) and its first position (`lowest`), one below its
/// first beta.
impl NeighbourPosition for NextSatisfactionsGeneral {
    type Run = NextSat;
    const NEIGHBOUR: isize = -1;

    fn interval(&self) -> TimeInterval {
        self.interval
    }

    fn runs_mut(&mut self) -> &mut Vec<NextSat> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> &mut Parked {
        &mut self.parked
    }

    fn probe(tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Probe<()> {
        probe(tp, interval, obs)
    }

    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        next_general_insert(self, tp, self.interval, obs)
    }

    /// A run holds the betas above its first position, up to its last beta.
    fn betas(run: &NextSat) -> Run {
        Run::new(run.lowest + 1, run.tp)
    }

    /// The run below meets the beta when its last beta is the beta's
    /// position, one below the beta.
    fn meets_pred(run: &NextSat, tp: usize) -> bool {
        run.tp == tp - 1
    }

    /// The run above meets the beta when its positions start at the beta.
    fn meets_succ(run: &NextSat, tp: usize) -> bool {
        run.lowest == tp
    }

    /// The run's positions rise to the beta, its new last beta.
    fn raise_pred(run: &mut NextSat, tp: usize) -> Vec<Range<usize>> {
        let range = run.tp..tp;
        run.tp = tp;
        vec![range]
    }

    /// The beta must lie below the next run's first position, or the beta
    /// meets that run too.
    fn raises_up_to(next: Option<&NextSat>) -> Option<usize> {
        match next {
            Some(next) => next.lowest.checked_sub(1),
            None => Some(usize::MAX),
        }
    }
}

fn insert_into_sats(satisfactions: &mut Vec<NextSat>, tp: usize) -> Vec<Range<usize>> {
    let lowest = tp - 1;
    let m = NextSatisfactionsGeneral::meets(satisfactions, tp, None);
    match (m.pred, m.succ) {
        (None, None) => {
            satisfactions.insert(m.own_index(), NextSat::new((tp, lowest)));
            vec![lowest..tp]
        }
        (Some(p), None) => NextSatisfactionsGeneral::raise_pred(&mut satisfactions[p], tp),
        (None, Some(s)) => {
            satisfactions[s].lowest = lowest;
            vec![lowest..tp]
        }
        (Some(p), Some(s)) => {
            let succ = satisfactions.remove(s);
            satisfactions[p].tp = succ.tp;
            vec![lowest..tp]
        }
    }
}

/// The parked betas from the range's start up to its end, both included, are
/// released an alike run at a time, and the placed ones go in as the ranges
/// they form, ascending (`NeighbourPosition::release_within`).
pub fn next_general_update(
    betas: &mut NextSatisfactionsGeneral,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    betas.release_within(time_interval, obs_seq, relevant_tp)
}

/// Drops the runs whose betas all lie at or below `frontier_tp`, the last
/// settled time point, and the parked points that are dead, probed an alike
/// run at a time (`NeighbourPosition::drop_dead`). A run that holds a beta
/// above it stays, as a repeat of that beta can still arrive and must find it.
/// The key is finished once neither a run nor a parked point is left; a
/// waiting point keeps it.
pub fn clean_up(
    betas: &mut NextSatisfactionsGeneral,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
) -> CleanUp {
    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;

    loop {
        if let Some(prev) = betas.satisfactions.get(running_index) {
            if prev.tp <= frontier_tp {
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

    betas.drop_dead(obs_seq);
    if let Some(up) = opt_up {
        let _ = betas.satisfactions.drain(0..=up);
    }
    if betas.satisfactions.is_empty() && betas.parked.is_empty() {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}
