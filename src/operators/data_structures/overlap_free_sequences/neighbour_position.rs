//! PREVIOUS and NEXT: a beta holds a single position, that of its neighbour.
//!
//! PREVIOUS holds at the time point after its beta, NEXT at the time point
//! before it, when the gap between the two timestamps lies in the window. A
//! beta reads only the timestamps of its own time point and of that
//! neighbour, so the betas whose time point and neighbour lie in one
//! timestamp span probe alike ([`alike_probes`]). A key keeps its placed
//! betas as runs of positions and its waiting ones in a parked list; both
//! structures take a range of betas through one rule ([`NeighbourInsert`]),
//! release their parked betas on the time path through one rule
//! ([`NeighbourPosition::release_within`]) and drop the dead ones through one
//! rule ([`NeighbourPosition::drop_dead`]).

use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::runs::fold::{meets_found, Branch, Meets};
use crate::operators::data_structures::runs::parked::{Parked, Probe};
use crate::operators::data_structures::runs::range_insert::{alike_run_by_run, insert_ranges, Alike, AlikeKind, RangeInsert};
use crate::operators::data_structures::runs::record::RunKey;
use crate::timeunits::TimeInterval;
use std::ops::Range;

/// A key whose beta holds a single position, that of its neighbour.
pub(crate) trait NeighbourPosition: Sized {
    /// A run of placed betas, keyed by its betas.
    type Run: RunKey + Clone;

    /// Where the neighbour lies from its beta: 1, the successor, or -1, the
    /// predecessor. A beta without a neighbour goes in on its own.
    const NEIGHBOUR: isize;

    fn interval(&self) -> TimeInterval;

    fn runs_mut(&mut self) -> &mut Vec<Self::Run>;

    fn parked_mut(&mut self) -> &mut Parked;

    /// The beta at `tp`, which has a neighbour, against the timestamps known
    /// now.
    fn probe(tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Probe<()>;

    /// The beta at `tp`, as the per-point insert takes it.
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>>;

    /// The betas `run` holds.
    fn betas(run: &Self::Run) -> Run;

    /// The betas of the run of `runs` that holds the beta at `tp` or, failing
    /// that, of the first run above it.
    fn held_from(runs: &[Self::Run], tp: usize) -> Option<Run> {
        let at = runs.partition_point(|run| Self::betas(run).hi < tp);
        runs.get(at).map(Self::betas)
    }

    /// Whether a run of `runs` holds the beta at `tp` already; a repeat of it
    /// then adds no position.
    fn holds(runs: &[Self::Run], tp: usize) -> bool {
        Self::held_from(runs, tp).is_some_and(|betas| betas.lo <= tp)
    }

    /// Whether `run`, right below the beta at `tp`, meets it.
    fn meets_pred(run: &Self::Run, tp: usize) -> bool;

    /// Whether `run`, right at or above the beta at `tp`, meets it.
    fn meets_succ(run: &Self::Run, tp: usize) -> bool;

    /// The run right below the beta at `tp` rises until its positions end at
    /// the beta's position; returns the positions this adds.
    fn raise_pred(run: &mut Self::Run, tp: usize) -> Vec<Range<usize>>;

    /// The last beta that raises the run right below `next` (`None`: the last
    /// run) by one position once that run meets it, so that it meets no
    /// further run and emits inside the domain.
    fn raises_up_to(next: Option<&Self::Run>) -> Option<usize>;

    /// How the beta at `tp` meets the runs of `runs`, the run at the index of
    /// `held`, if given, read as `held`.
    fn meets(runs: &[Self::Run], tp: usize, held: Option<(usize, &Self::Run)>) -> Meets {
        meets_found(runs, tp, held, |run| Self::meets_pred(run, tp), |run| Self::meets_succ(run, tp))
    }

    /// The parked betas from the range's start up to its end, both included,
    /// are released an alike run at a time ([`alike_probes`],
    /// [`Parked::release_ranges`]), and the range insert takes the placed
    /// ones.
    fn release_within(&mut self, interval: TimeInterval, obs: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        let Some(members) = self.parked_mut().within(relevant_tp.start, relevant_tp.end) else {
            return Vec::new();
        };
        let placed = self.parked_mut().release_ranges(members, alike_run_by_run(alike_probes::<Self>, interval, obs));
        insert_ranges(&mut NeighbourInsert(self), &placed, obs)
    }

    /// The dead parked betas drop, probed an alike run at a time
    /// ([`alike_probes`]); whether any did.
    fn drop_dead(&mut self, obs: &mut ObservationSequence) -> bool {
        let interval = self.interval();
        let before = self.parked_mut().len();
        self.parked_mut().drop_dead(alike_run_by_run(alike_probes::<Self>, interval, obs));
        self.parked_mut().len() != before
    }
}

/// The last of the betas from `first` (one with a neighbour) up to `last`
/// that read the timestamps of their time point and their neighbour as
/// `first` reads its own (`ObservationSequence::neighbour_piece_end`), and
/// the probe that all of them answer.
pub(crate) fn alike_probes<S: NeighbourPosition>(
    first: usize,
    last: usize,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
) -> (usize, Probe<()>) {
    (obs.neighbour_piece_end(first, last, S::NEIGHBOUR), S::probe(first, interval, obs))
}

/// The run that the placed betas from `from` on raise by one position each,
/// and the last of them up to `last`: the beta at `from` meets the run below
/// it alone, and so does each next one, up to `raises_up_to`. `None` when
/// the beta at `from` meets the runs otherwise.
fn extension_from<S: NeighbourPosition>(runs: &[S::Run], from: usize, last: usize) -> Option<(usize, usize)> {
    let (at, Branch::Pred) = S::meets(runs, from, None).alone()? else {
        return None;
    };
    let end = last.min(S::raises_up_to(runs.get(at + 1))?);
    (end >= from).then_some((at, end))
}

/// A PREVIOUS or NEXT key as the range-insert driver takes it.
pub(crate) struct NeighbourInsert<'a, S>(pub(crate) &'a mut S);

/// The betas a run holds already are skipped, as the per-point insert adds
/// nothing for them. The others up to the next held one whose time point and
/// neighbour lie in the timestamp span of the first probe alike
/// ([`alike_probes`]). Dead ones drop as one run, waiting ones park as one,
/// and placed ones each raise the run below them by one position for as long
/// as that run meets the beta alone and the beta meets no further run
/// (`raises_up_to`). A beta without a neighbour, and a placed beta that starts
/// a run or joins the run above, go in on their own.
impl<S: NeighbourPosition> RangeInsert for NeighbourInsert<'_, S> {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        S::insert_one(self.0, tp, obs)
    }

    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        let to = match S::held_from(self.0.runs_mut(), from) {
            Some(held) if held.lo <= from => {
                return Some(Alike { betas: Run::new(from, held.hi.min(to)), kind: AlikeKind::Skip });
            }
            Some(held) => to.min(held.lo - 1),
            None => to,
        };
        if from.checked_add_signed(S::NEIGHBOUR).is_none() {
            return None;
        }
        let (last, probe) = alike_probes::<S>(from, to, self.0.interval(), obs);
        let runs: &[S::Run] = self.0.runs_mut();
        Alike::probed(Run::new(from, last), probe, |()| extension_from::<S>(runs, from, last))
    }

    /// The run below the first beta rises by one position per beta, to take
    /// in the last.
    fn insert_alike(&mut self, a: Alike, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        match a.kind {
            AlikeKind::Extend { at } => S::raise_pred(&mut self.0.runs_mut()[at], a.betas.hi),
            AlikeKind::Park => {
                self.0.parked_mut().park(a.betas, ());
                Vec::new()
            }
            // dead and skipped betas leave nothing behind
            AlikeKind::Drop | AlikeKind::Skip => Vec::new(),
        }
    }

    /// A run holds the first and the last beta of a skipped run; otherwise
    /// they probe as the run's kind says. In an Extend run the first beta
    /// meets the run below it alone, and so does the last beta on that run as
    /// the betas before it left it, raised to the beta before the last; no
    /// beta meets the next run.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_alike(&mut self, a: &Alike, obs: &mut ObservationSequence) {
        let Run { lo, hi } = a.betas;
        if a.kind == AlikeKind::Skip {
            let runs: &[S::Run] = self.0.runs_mut();
            assert!(S::holds(runs, lo) && S::holds(runs, hi), "{a:?}: a beta no run holds");
            return;
        }
        let interval = self.0.interval();
        for tp in [lo, hi] {
            let p = S::probe(tp, interval, obs);
            assert!(a.kind.fits(&p), "{a:?}: the beta at {tp} probes {p:?}");
        }
        if let AlikeKind::Extend { at } = a.kind {
            let runs: &[S::Run] = self.0.runs_mut();
            let raises = Some((at, Branch::Pred));
            assert_eq!(S::meets(runs, lo, None).alone(), raises, "{a:?}: the first beta");
            let mut held = runs[at].clone();
            S::raise_pred(&mut held, hi - 1);
            assert_eq!(S::meets(runs, hi, Some((at, &held))).alone(), raises, "{a:?}: the last beta");
            assert!(S::raises_up_to(runs.get(at + 1)).is_some_and(|end| hi <= end), "{a:?}: a beta meets the next run");
        }
    }
}
