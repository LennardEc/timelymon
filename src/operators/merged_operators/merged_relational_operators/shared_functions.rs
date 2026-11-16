use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::relational::rel_due::{RelDue, Visit};
use crate::progress::settled::{SettledCut, SettledView};
use crate::types::Valuation;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{
    find_join_index, join_full, join_left, join_right, overlap, JoinPlacing, OverlapType,
};
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::timeunits::TimeInterval;
use crate::types::{transmission_range_to_interval, Intervals, TransmissionRange};
use std::cmp::max;

/// Joins the probe `ranges` with stored satisfaction intervals (sorted and
/// disjoint). A probe range is skipped when it lies outside what the
/// intervals cover, and the bounds come from the intervals alone: a beta
/// watermark such as min_tp can sit above the stored coverage (clean-up
/// resets it to a surviving beta, and a window a later timestamp places
/// does not lower it) and would skip a probe the intervals answer.
pub fn temporal_inner_join(
    satisfactions: &mut Vec<Intervals>,
    ranges: &Vec<TransmissionRange>,
) -> Vec<TransmissionRange> {
    let (Some(first), Some(last)) = (satisfactions.first(), satisfactions.last()) else {
        return vec![];
    };
    let (tp_min, tp_max) = (first.minimum_of(), last.maximum_of());
    let mut results: Vec<TransmissionRange> = Vec::new();
    for range in ranges.into_iter() {
        if range.start() > tp_max || range.end() < tp_min {
            continue;
        }
        let interval = transmission_range_to_interval(range);
        match find_join_index(&satisfactions, interval) {
            JoinPlacing::Identical => {
                results.push(range.clone());
            }
            JoinPlacing::Overlap(overlap_type) => {
                let mut res = match overlap_type {
                    OverlapType::Inside(ind) => {
                        vec![overlap(interval, satisfactions[ind])]
                    }
                    OverlapType::LeftOverlapping(ind) => join_left(interval, satisfactions, ind),
                    OverlapType::FullOverlapping(ind) => join_full(interval, satisfactions, ind),
                    OverlapType::RightOverlapping(ind) => join_right(interval, satisfactions, ind),
                };
                results.append(&mut res);
            }
            JoinPlacing::Ignore => {}
        }
    }
    results
}

/// Coupled GC cut for the merged join/anti-join: each side's stored
/// satisfaction intervals are probed by the OPPOSITE side's emissions, whose
/// floor is governed by the co-side's interval — so state may only be dropped
/// up to a bound BOTH sides' cleaners declared safe. A side with no safe
/// bound (an infinite window, or no time point settled yet) vetoes cleanup
/// of both sides; for infinite future sides this mirrors eventually_infinite,
/// which runs without GC.
pub fn joint_clean_up_cut(lhs: Option<usize>, rhs: Option<usize>) -> Option<usize> {
    match (lhs, rhs) {
        (Some(lhs_tp), Some(rhs_tp)) => Some(lhs_tp.min(rhs_tp)),
        _ => None,
    }
}

/// Did an update or insert move a sequence's earliest stored point earlier, or
/// give an empty sequence one? Only then does its key's due window move.
pub(crate) fn stored_sooner(old_min: usize, old_n: usize, new_min: usize, new_n: usize) -> bool {
    new_n > 0 && (old_n == 0 || new_min < old_min)
}

/// The joint cut when it advanced since the last clean-up.
pub(crate) fn advanced_cut(last: &mut Option<usize>, cut: Option<usize>) -> Option<usize> {
    let cut = cut?;
    if last.is_some_and(|last| cut <= last) {
        return None;
    }
    *last = Some(cut);
    Some(cut)
}

/// The due window of a key whose sequence stores `first` as its earliest
/// point: the point itself, so the key is looked at once the cut reaches it.
/// The merged operators are not set-aware: they clean to a prefix cut, which
/// RelDue reads as the settled set `SettledView::scalar(cut + 1)`.
pub(crate) fn first_point_window(first: usize) -> DueWindow {
    DueWindow::new(first, first)
}

/// The window a due visit at `cut` refiles a kept key under: its earliest
/// stored point, or the cut for a sequence left empty (RelDue's pacing then
/// makes it wait past the cut, instead of being looked at on every pass).
pub(crate) fn kept_window(first: Option<usize>, cut: usize) -> DueWindow {
    first_point_window(first.unwrap_or(cut))
}

/// The due index of one side of a merged join or anti-join. Empty when the
/// operator never cleans: a side with an infinite window has no safe bound, so
/// the joint cut never exists, and a key filed there would never be visited
/// (ONCE[0,*) sides: the index alone cost the Nokia select formula 17 % of its
/// time and 375 MB).
pub(crate) struct SideDue(Option<RelDue>);

impl SideDue {
    pub(crate) fn new(cleans: bool) -> Self {
        SideDue(cleans.then(RelDue::new))
    }

    /// File a new key whose sequence stores `first` as its earliest point
    /// (`None`: it stores nothing yet).
    pub(crate) fn file(&mut self, key: impl FnOnce() -> Valuation, first: Option<usize>) {
        if let Some(due) = self.0.as_mut() {
            due.file(key(), first.map(first_point_window));
        }
    }

    /// A key's sequence now stores `first`, earlier than its earliest point
    /// before (see stored_sooner).
    pub(crate) fn touch(&mut self, key: &Valuation, first: usize) {
        if let Some(due) = self.0.as_mut() {
            due.touch(key, Some(first_point_window(first)));
        }
    }

    pub(crate) fn clean<V>(
        &mut self,
        view: &SettledView,
        store: &mut HashMap<Valuation, V>,
        visit: impl FnMut(&mut V, &SettledCut) -> (CleanUp, bool, Option<DueWindow>),
    ) {
        if let Some(due) = self.0.as_mut() {
            due.clean(view, store, visit);
        }
    }

    pub(crate) fn clean_with(
        &mut self,
        view: &SettledView,
        visit: impl FnMut(&Valuation, &SettledCut) -> Visit,
    ) {
        if let Some(due) = self.0.as_mut() {
            due.clean_with(view, visit);
        }
    }
}

pub struct SafeCleanUp {
    lhs: OperatorTyp,
    rhs: OperatorTyp,
}

impl SafeCleanUp {
    pub fn init(lhs: OperatorTyp, rhs: OperatorTyp) -> SafeCleanUp {
        SafeCleanUp { lhs, rhs }
    }

    /// Capability bound for the merged connectives: the notificator's
    /// frontier timepoint, pulled back by the MAX future reach of the two
    /// sides via the domain-correct safe_cut_off (tp -> ts -> first-carrier
    /// tp, clamped to the frontier). Returns None — NO downgrade — whenever a
    /// side is an infinite FUTURE operator: a beta at any later timestamp can
    /// still satisfy any earlier position (for a fresh key, from tp 0), so no
    /// mid-stream bound exists and the capability stays pinned until the EOS
    /// flush, exactly like the standalone eventually_infinite operator. The
    /// planner must not route EVENTUALLY[a,*) sides to the merged connectives
    /// for this reason (ONCE[0,*) is fine: the past-only path returns the
    /// plain frontier). Callers must apply the result with a FORWARD-ONLY
    /// guard: the first-carrier lookup can move backwards under partially
    /// resolved timestamp ties.
    pub fn safe_clean_up(
        &mut self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        fn _op_is_future(op: OperatorTyp) -> bool {
            if let OperatorTyp::FutureOp(_) = op {
                true
            } else {
                false
            }
        }
        fn _unwrap_future_interval(op: OperatorTyp) -> TimeInterval {
            if let OperatorTyp::FutureOp(t) = op {
                t
            } else {
                panic!("Only callable on OperatorTyp::FutureOp")
            }
        }

        let lhs_is_future = _op_is_future(self.lhs.clone());
        let rhs_is_future = _op_is_future(self.rhs.clone());

        if lhs_is_future || rhs_is_future {
            let future_reach = if lhs_is_future && rhs_is_future {
                let lhs_interval = _unwrap_future_interval(self.lhs.clone());
                let rhs_interval = _unwrap_future_interval(self.rhs.clone());
                if lhs_interval.is_infinite() || rhs_interval.is_infinite() {
                    return None;
                }
                max(lhs_interval.get_raw_end(), rhs_interval.get_raw_end())
            } else {
                let interval = if lhs_is_future {
                    _unwrap_future_interval(self.lhs.clone())
                } else {
                    _unwrap_future_interval(self.rhs.clone())
                };
                if interval.is_infinite() {
                    return None;
                }
                interval.get_raw_end()
            };

            safe_cut_off(frontier_tp, future_reach, obs_seq)
        } else {
            Some(frontier_tp)
        }
    }
}

#[cfg(test)]
mod safe_clean_up_and_gc_cut_tests {
    use super::*;
    use crate::operators::data_structures::observation_sequence::TimeSeq;
    use crate::timeunits::TS;

    fn obs_identity(n: usize) -> ObservationSequence {
        let mut o = ObservationSequence::init();
        for i in 0..=n {
            o.insert(i, i);
        }
        o
    }

    #[test]
    fn past_past_bound_is_frontier() {
        let mut scu = SafeCleanUp::init(
            OperatorTyp::PastOp(TimeInterval::new(0, TS::FINITE(7))),
            OperatorTyp::BaseOp,
        );
        let mut o = obs_identity(20);
        assert_eq!(scu.safe_clean_up(10, &mut o), Some(10));
    }

    // Mirrors safe_cut_off's steady-state fixture: frontier 10, max reach 7 ->
    // first carrier of ts 3 is tp 3.
    #[test]
    fn finite_future_bound_is_reach_adjusted() {
        let mut scu = SafeCleanUp::init(
            OperatorTyp::BaseOp,
            OperatorTyp::FutureOp(TimeInterval::new(1, TS::FINITE(7))),
        );
        let mut o = obs_identity(20);
        assert_eq!(scu.safe_clean_up(10, &mut o), Some(3));
    }

    // Documented pin: infinite FUTURE sides admit no mid-stream capability
    // bound (a later beta can satisfy any earlier position for a fresh key);
    // the capability stays until the EOS flush, like eventually_infinite.
    #[test]
    fn infinite_future_side_pins_the_capability() {
        let mut scu = SafeCleanUp::init(
            OperatorTyp::PastOp(TimeInterval::new(0, TS::FINITE(7))),
            OperatorTyp::FutureOp(TimeInterval::new(0, TS::INFINITY)),
        );
        let mut o = obs_identity(20);
        assert_eq!(scu.safe_clean_up(10, &mut o), None);
    }

    // R9 core: the coupled GC cut is the MIN of the per-side safe bounds; a
    // missing bound on either side vetoes cleanup of both (previously the
    // lhs_tp < rhs_tp skew branch cleaned NOTHING, so any future-lhs
    // anti-join never GC'd at all).
    #[test]
    fn joint_cut_is_min_and_none_vetoes() {
        assert_eq!(joint_clean_up_cut(Some(12), Some(19)), Some(12));
        assert_eq!(joint_clean_up_cut(Some(19), Some(12)), Some(12));
        assert_eq!(joint_clean_up_cut(None, Some(19)), None);
        assert_eq!(joint_clean_up_cut(Some(19), None), None);
    }

    #[test]
    fn two_future_sides_use_max_reach() {
        let mut scu = SafeCleanUp::init(
            OperatorTyp::FutureOp(TimeInterval::new(0, TS::FINITE(3))),
            OperatorTyp::FutureOp(TimeInterval::new(1, TS::FINITE(7))),
        );
        let mut o = obs_identity(20);
        assert_eq!(scu.safe_clean_up(10, &mut o), Some(3));
    }
}
