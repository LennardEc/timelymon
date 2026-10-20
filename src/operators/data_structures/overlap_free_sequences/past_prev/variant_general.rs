use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::CleanUpReport;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
use crate::operators::data_structures::runs::parked::Probe;
use crate::operators::data_structures::runs::range_insert::{insert_ranges, Alike, AlikeKind, RangeInsert};
use crate::operators::data_structures::runs::record::{neighbours, neighbours_with};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::past_temporal::past_shared_functionalities::mem_since;
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange;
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

/// How the per-point insert puts the beta at `tp` into PREVIOUS's runs, found
/// from the runs right below and right at or above it ([`neighbours`]): the
/// run below meets the beta when it ends at the beta, the run above when it
/// starts at the beta's position, one above the beta.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrevBranch {
    /// It meets neither run: a run of its own goes in at this index.
    Starts(usize),
    /// Only the run below meets it: that run rises by one position.
    RaisesPred(usize),
    /// Only the run above meets it: that run starts at the beta.
    LowersSucc(usize),
    /// Both meet it: the run below swallows the run above.
    Bridges(usize, usize),
}

/// The branch the beta at `tp` takes in `satisfactions`, with the run at the
/// index of `held`, if given, read as `held` (see [`PrevBranch`]).
fn prev_branch(satisfactions: &[PrevSatA], tp: usize, held: Option<(usize, &PrevSatA)>) -> PrevBranch {
    let run = |i: usize| match held {
        Some((at, h)) if at == i => h,
        _ => &satisfactions[i],
    };
    let (pred, succ) = match held {
        Some((at, h)) => neighbours_with(satisfactions, at, h, tp),
        None => neighbours(satisfactions, tp),
    };
    let meets_pred = pred.filter(|&p| run(p).highest == tp);
    let meets_succ = succ.filter(|&s| run(s).tp == tp + 1);
    match (meets_pred, meets_succ) {
        (None, None) => PrevBranch::Starts(succ.unwrap_or_else(|| pred.map_or(0, |p| p + 1))),
        (Some(p), None) => PrevBranch::RaisesPred(p),
        (None, Some(s)) => PrevBranch::LowersSucc(s),
        (Some(p), Some(s)) => PrevBranch::Bridges(p, s),
    }
}

/// The run's positions rise to `highest`: the positions this adds are
/// emitted.
fn raise_pred(run: &mut PrevSatA, highest: usize) -> Vec<Range<usize>> {
    let range = run.highest + 1..highest + 1;
    run.highest = highest;
    vec![range]
}

fn insert_into_sats(satisfactions: &mut Vec<PrevSatA>, tp: usize) -> Vec<Range<usize>> {
    let highest = tp + 1;
    match prev_branch(satisfactions, tp, None) {
        PrevBranch::Starts(index) => {
            satisfactions.insert(index, PrevSatA::new((tp, highest)));
            vec![highest..highest + 1]
        }
        PrevBranch::RaisesPred(p) => raise_pred(&mut satisfactions[p], highest),
        PrevBranch::LowersSucc(s) => {
            satisfactions[s].tp = tp;
            vec![highest..highest + 1]
        }
        PrevBranch::Bridges(p, s) => {
            let succ = satisfactions.remove(s);
            satisfactions[p].highest = succ.highest;
            vec![highest..highest + 1]
        }
    }
}

/// The last of the betas from `first` up to `last` whose time point and
/// successor lie in the timestamp span of `first`, and the probe that all of
/// them answer: each reads the timestamps of its time point and its
/// successor as `first` reads its own, the same ones in a span whose time
/// points all get the same answers, and two that differ by one in a span
/// answered by number. `first` alone when its successor lies in the next
/// span. Not a window piece (`ObservationSequence::window_piece_end`): a
/// beta reads the timestamp of its successor, a neighbouring time point,
/// which for the last beta of a span lies in the next span.
fn alike_probes(first: usize, last: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, Probe<()>) {
    let span = obs_seq.timestamp_span(first, last.saturating_add(1));
    (span.tps.hi.saturating_sub(1).max(first), probe(first, interval, obs_seq))
}

/// PREVIOUS takes a range of betas an alike run at a time: the betas whose
/// successors lie in the timestamp span of the first probe alike
/// (`alike_probes`). Dead ones drop as one run, waiting ones park as one,
/// and placed ones each raise the run below them by one position for as long
/// as that run ends at the beta and the next run's first beta lies above the
/// beta's position. A placed beta that starts a run, joins the run above or
/// repeats a stored beta goes in on its own.
impl RangeInsert for PrevSatisfactionsGeneral {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, self.interval, obs)
    }

    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        let (last, probe) = alike_probes(from, to, self.interval, obs);
        let alike = match probe {
            Probe::Dead => Alike { betas: Run::new(from, last), kind: AlikeKind::Drop },
            Probe::Waiting => Alike { betas: Run::new(from, last), kind: AlikeKind::Park },
            Probe::Placed(()) => {
                let (at, last) = self.extension_from(from, last)?;
                Alike { betas: Run::new(from, last), kind: AlikeKind::Extend { at } }
            }
        };
        (alike.betas.hi > from).then_some(alike)
    }

    fn insert_alike(&mut self, a: Alike, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        match a.kind {
            // the run ends at the first beta: it rises to the last beta's
            // position
            AlikeKind::Extend { at } => raise_pred(&mut self.satisfactions[at], a.betas.hi + 1),
            AlikeKind::Park => {
                self.parked.park(a.betas, ());
                vec![]
            }
            AlikeKind::Drop => vec![],
            AlikeKind::Skip => unreachable!("PREVIOUS skips no beta"),
        }
    }

    /// The first and the last beta probe as the run's kind says. In an
    /// Extend run the first beta raises the run below it, and so does the
    /// last beta on that run as the betas before it left it, ending at the
    /// last beta; no beta between meets the next run.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_alike(&mut self, a: &Alike, obs: &mut ObservationSequence) {
        let Run { lo, hi } = a.betas;
        for tp in [lo, hi] {
            let p = probe(tp, self.interval, obs);
            let fits = matches!(
                (a.kind, &p),
                (AlikeKind::Extend { .. }, Probe::Placed(())) | (AlikeKind::Park, Probe::Waiting) | (AlikeKind::Drop, Probe::Dead)
            );
            assert!(fits, "{a:?}: the beta at {tp} probes {p:?}");
        }
        if let AlikeKind::Extend { at } = a.kind {
            let raises = PrevBranch::RaisesPred(at);
            assert_eq!(prev_branch(&self.satisfactions, lo, None), raises, "{a:?}: the first beta");
            let held = PrevSatA::new((self.satisfactions[at].tp, hi));
            assert_eq!(prev_branch(&self.satisfactions, hi, Some((at, &held))), raises, "{a:?}: the last beta");
            assert!(self.raises_up_to(at).is_some_and(|end| hi <= end), "{a:?}: a beta meets the next run");
        }
    }
}

impl PrevSatisfactionsGeneral {
    /// The run that the placed betas from `from` on raise by one position
    /// each, and the last of them up to `last`: the beta at `from` raises the
    /// run below it (`PrevBranch::RaisesPred`), and so does each next one, up
    /// to `raises_up_to`. `None` when the beta at `from` takes another
    /// branch.
    fn extension_from(&self, from: usize, last: usize) -> Option<(usize, usize)> {
        let PrevBranch::RaisesPred(at) = prev_branch(&self.satisfactions, from, None) else {
            return None;
        };
        let end = last.min(self.raises_up_to(at)?);
        (end >= from).then_some((at, end))
    }

    /// The last beta that raises the run at index `at` by one position once
    /// the run ends at it: the beta's position must lie below the next run's
    /// first beta, or the beta meets that run too, and the range it emits,
    /// which ends one above its position, must end inside the domain.
    fn raises_up_to(&self, at: usize) -> Option<usize> {
        let top = usize::MAX - 2;
        match self.satisfactions.get(at + 1) {
            Some(next) => next.tp.checked_sub(2).map(|end| end.min(top)),
            None => Some(top),
        }
    }
}

/// The parked betas from the range's start up to its end, both included, are
/// released an alike run at a time (`alike_probes`), and the placed ones go
/// in as the ranges they form, ascending.
pub fn prev_general_update(
    betas: &mut PrevSatisfactionsGeneral,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let Some(members) = betas.parked.within(relevant_tp.start, relevant_tp.end) else {
        return vec![];
    };
    let placed: Vec<TransmissionRange> = betas
        .parked
        .release(members, |rest: Run, _: &mut ()| alike_probes(rest.lo, rest.hi, time_interval, obs_seq))
        .into_iter()
        .map(|(placed, ())| placed.betas.into())
        .collect();
    insert_ranges(betas, &placed, obs_seq)
}

/// Drops the runs whose beta lies below `frontier_tp` and the parked points
/// that are dead, probed an alike run at a time (`alike_probes`). The key is
/// finished once neither a run nor a parked point is left: a waiting point
/// keeps it, or the verdict that point emits once its timestamps arrive would
/// be lost.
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
    betas.parked.drop_dead(|rest: Run, _: &mut ()| alike_probes(rest.lo, rest.hi, interval, obs_seq));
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
