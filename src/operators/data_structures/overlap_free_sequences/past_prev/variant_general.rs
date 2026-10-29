use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::CleanUpReport;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::neighbour_position::NeighbourPosition;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
use crate::operators::data_structures::runs::parked::{Parked, Probe};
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
    if PrevSatisfactionsGeneral::holds(&betas.satisfactions, tp) {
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

/// PREVIOUS holds at the time point after its beta: a run of positions
/// keeps its first beta (`tp`) and its last position (`highest`), one above
/// its last beta.
impl NeighbourPosition for PrevSatisfactionsGeneral {
    type Run = PrevSatA;
    const NEIGHBOUR: isize = 1;

    fn interval(&self) -> TimeInterval {
        self.interval
    }

    fn runs_mut(&mut self) -> &mut Vec<PrevSatA> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> &mut Parked {
        &mut self.parked
    }

    fn probe(tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Probe<()> {
        probe(tp, interval, obs)
    }

    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, self.interval, obs)
    }

    /// A run holds the betas from its first one up to the one below its last
    /// position.
    fn betas(run: &PrevSatA) -> Run {
        Run::new(run.tp, run.highest - 1)
    }

    /// The run below meets the beta when it ends at the beta.
    fn meets_pred(run: &PrevSatA, tp: usize) -> bool {
        run.highest == tp
    }

    /// The run above meets the beta when it starts at the beta's position,
    /// one above the beta.
    fn meets_succ(run: &PrevSatA, tp: usize) -> bool {
        run.tp == tp + 1
    }

    /// The run's positions rise to the beta's position, one above the beta.
    fn raise_pred(run: &mut PrevSatA, tp: usize) -> Vec<Range<usize>> {
        let highest = tp + 1;
        let range = run.highest + 1..highest + 1;
        run.highest = highest;
        vec![range]
    }

    /// The beta's position must lie below the next run's first beta, or the
    /// beta meets that run too, and the range it emits, which ends one above
    /// its position, must end inside the domain.
    fn raises_up_to(next: Option<&PrevSatA>) -> Option<usize> {
        let top = usize::MAX - 2;
        match next {
            Some(next) => next.tp.checked_sub(2).map(|end| end.min(top)),
            None => Some(top),
        }
    }
}

fn insert_into_sats(satisfactions: &mut Vec<PrevSatA>, tp: usize) -> Vec<Range<usize>> {
    let highest = tp + 1;
    let m = PrevSatisfactionsGeneral::meets(satisfactions, tp, None);
    match (m.pred, m.succ) {
        (None, None) => {
            satisfactions.insert(m.own_index(), PrevSatA::new((tp, highest)));
            vec![highest..highest + 1]
        }
        (Some(p), None) => PrevSatisfactionsGeneral::raise_pred(&mut satisfactions[p], tp),
        (None, Some(s)) => {
            satisfactions[s].tp = tp;
            vec![highest..highest + 1]
        }
        (Some(p), Some(s)) => {
            let succ = satisfactions.remove(s);
            satisfactions[p].highest = succ.highest;
            vec![highest..highest + 1]
        }
    }
}

/// The parked betas from the range's start up to its end, both included, are
/// released an alike run at a time, and the placed ones go in as the ranges
/// they form, ascending (`NeighbourPosition::release_within`).
pub fn prev_general_update(
    betas: &mut PrevSatisfactionsGeneral,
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
/// The key is finished once neither a run nor a parked point is left: a
/// waiting point keeps it, or the verdict that point emits once its
/// timestamps arrive would be lost. A clean-up that drops a run or a dead
/// parked point reports the key modified.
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
            if prev.highest - 1 <= frontier_tp {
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

    let dropped_dead = betas.drop_dead(obs_seq);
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
    } else if dropped_dead {
        state.register_modified();
        Keep
    } else {
        state.register_nothing();
        Keep
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timeunits::TS;

    #[derive(Default)]
    struct Reports(Vec<&'static str>);

    impl CleanUpReport for Reports {
        fn register_remove(&mut self) {
            self.0.push("remove");
        }
        fn register_modified(&mut self) {
            self.0.push("modified");
        }
        fn register_nothing(&mut self) {
            self.0.push("nothing");
        }
        fn insert_range(&mut self, _: usize, _: usize, _: usize) {}
    }

    /// PREVIOUS [0,1], every time point timestamped by its number up to 5:
    /// the beta at 2 holds at 3; the beta at 5 waits for the timestamp of 6,
    /// and with 20 there it is dead. A clean-up below the run that only drops
    /// that dead point reports the key modified, and one with nothing to drop
    /// reports nothing.
    #[test]
    fn a_clean_up_that_drops_only_a_dead_point_reports_a_change() {
        let interval = TimeInterval::new(0, TS::new(1));
        let mut obs = ObservationSequence::init();
        for tp in 0..=5 {
            obs.insert(tp, tp);
        }
        let mut betas = PrevSatisfactionsGeneral::new(interval);
        assert_eq!(prev_general_insert(&mut betas, 2, interval, &mut obs), vec![3..4]);
        assert!(prev_general_insert(&mut betas, 5, interval, &mut obs).is_empty());
        assert_eq!(betas.parked.len(), 1);
        let mut reports = Reports::default();
        assert_eq!(clean_up(&mut betas, 1, &mut obs, &mut reports), Keep);
        obs.insert(6, 20);
        assert_eq!(clean_up(&mut betas, 1, &mut obs, &mut reports), Keep);
        assert!(betas.parked.is_empty());
        assert_eq!(clean_up(&mut betas, 1, &mut obs, &mut reports), Keep);
        assert_eq!(reports.0, vec!["nothing", "modified", "nothing"]);
    }
}
