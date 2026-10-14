//! Due windows of the UNTIL family: UNTIL, NOT UNTIL and the UNTIL
//! aggregations (see `DueClean`).
//!
//! A key is filed under the window of the state a visit would remove first, but
//! a visit trusts no filed window: it computes the window of every stored item
//! from the item's current state and removes the item only when the settled
//! set (of both data inputs and the time input) covers that window from start
//! to finish. A window holds every time point of every pair (witness j,
//! verdict point i), i <= j, the item can still take part in, and both of its
//! ends are certified: the time point before the start and the one after the
//! finish are dated beyond the item's reach (or are breakers of its chain), so
//! nothing outside the window can touch the item and every timestamp box
//! inside it is frozen. Removing an item earlier would let a late input
//! re-derive what it already emitted (duplicates) or extend it no more
//! (losses). A filed window only schedules the visit, so one that is stale
//! (an item grew since) costs a visit, never a verdict.
//!
//! UNTIL looks forward. With a bounded window [a, b]:
//! - a stored beta record whose earliest witness is l and whose latest witness
//!   (for a = 0 its highest output) is h is changed from below by input down to
//!   the first time point that can carry ts(l) - b (one hop: its outputs reach
//!   no lower), and from above by a late beta that re-derives an output: up to
//!   the last time point that can carry ts(h) + b (two hops: to the highest
//!   output, then to that output's latest witness). The finish is known once a
//!   time point dated past ts(h) + b exists.
//! - a parked beta (nothing emitted yet) has the window of a record whose only
//!   witness it is.
//! - a stored alpha k is read by the pairs through it: from the first time
//!   point that can carry ts(k) - b to the last that can carry ts(k) + b.
//!
//! With an unbounded window [a, *), time closes nothing; only breakers do. A
//! record's chain runs from its start up to its witnesses, all alpha. It is
//! closed below by the hole before the chain (or time point 0) and above by
//! the first hole at or above its latest witness, both settled; an alpha run is
//! closed by the holes around it. Only a settled hole is a breaker, and a hole
//! that was trimmed lies inside a closed run, whose pairs are all settled.
//! With a > 0 the outputs depend on timestamps, so the window also takes in
//! the time points that fix the timestamp boxes of its ends, up to dated ones.
//!
//! A parked beta resolves only through an event that reaches it (or the
//! end-of-stream flush). Once everything its conversion reads is settled, its
//! outcome is final: a visit resolves it before it removes the records it
//! could merge into (the operator's own resolution comes before the removal of
//! what it emits into).
//!
//! A key whose state includes a live island holds everything above it in that
//! key until the island settles (the visit removes from each subscriber what
//! is settled, but a key is filed under its earliest item); an island below a
//! key's state holds nothing back.
//!
//! What a visit removes is what each variant's clean-up rule removed behind the
//! settled prefix, restricted to items whose own window is settled: records,
//! (bounded) parked betas, alphas from below, and a key that then holds
//! nothing.
//!
//! NOT UNTIL:
//! - records and parked betas have the windows of UNTIL's with a bounded
//!   window (the absence evidence breaks no window there: a window only gets
//!   narrower by a breaker, so leaving them out is late, never unsafe). With
//!   an unbounded one a record is closed below by the last presence (stored
//!   alpha) before its earliest witness and above by the first presence at or
//!   above its latest one. A presence is insertion-only and final once
//!   stored, and the window includes it, so it is settled too.
//! - the absence evidence is trimmed from below; a trimmed time point reads as
//!   an alpha. A presence is read by the late betas above it: its window is
//!   that of an alpha. A bounded key without subscribers whose presences are
//!   all settled with their windows goes: a new key, which reads absence
//!   everywhere, answers alike for every beta still to come. An unbounded key
//!   stays, as before.
//! - the operator's dedup record of an emitted interval goes once the interval's
//!   own window is settled (`dedup_window`).

use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
use crate::operators::data_structures::observation_sequence::{inside_tp, InfinityIntervals, ObservationSequence};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture as NegUntilSeq;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::OverlapFreePartialSequencesFuture as UntilSeq;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_clean::{finish_by_ts, start_by_ts, DueClean, DueSeq};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{SettledCut, Valuation};

/// A wake no timestamp reaches (`DueIndex` reserves the two highest values): a
/// key filed under it waits until a change of its state lowers it.
pub(crate) const UNDATED: usize = usize::MAX / 2;

/// The window of a key that holds state no visit removes yet (and must not be
/// dropped as empty): it starts nowhere, so it holds back no history.
pub(crate) fn waiting() -> DueWindow {
    DueWindow::unfinished(usize::MAX, UNDATED)
}

/// The timestamp bounds of time point `tp`: its timestamp when dated, the
/// bounds of its undated stretch otherwise, and no upper bound above the last
/// dated time point. A time point whose history was pruned answers as
/// unknown (lowest 0, no upper bound), which only widens a window.
pub(crate) fn ts_bounds(obs_seq: &ObservationSequence, tp: usize) -> (usize, Option<usize>) {
    let segment = obs_seq.interval_at(tp);
    if !inside_tp(&segment, tp) {
        return (0, None);
    }
    match segment {
        InfinityIntervals::Literal(_, ts) => (ts, Some(ts)),
        InfinityIntervals::Interval(_, _, low, up) => (low, Some(up)),
        InfinityIntervals::InfInterval(_, low) => (low, None),
    }
}

/// The last dated time point at or below `tp`.
pub(crate) fn dated_at_or_below(obs_seq: &ObservationSequence, tp: usize) -> Option<usize> {
    let dated = |tp: usize| matches!(obs_seq.interval_at(tp), InfinityIntervals::Literal(at, _) if at == tp);
    match obs_seq.interval_at(tp) {
        segment if !inside_tp(&segment, tp) => None,
        InfinityIntervals::Literal(_, _) => Some(tp),
        InfinityIntervals::Interval(first, _, _, _) | InfinityIntervals::InfInterval(first, _) => {
            first.checked_sub(1).filter(|before| dated(*before))
        }
    }
}

/// The first time point that can carry a timestamp at least ts(tp) - b, `tp`
/// read at its least timestamp: positions below it are out of the reach of
/// an item at `tp`, and the one before it is dated (or it is 0).
pub(crate) fn reach_start(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> usize {
    let (low, _) = ts_bounds(obs_seq, tp);
    start_by_ts(obs_seq, low.saturating_sub(b))
}

/// The last time point that can carry a timestamp at most ts(tp) + b, `tp`
/// read at its greatest timestamp: the one after it is dated past that
/// bound. Unknown while none is, or `tp` has no upper bound yet.
pub(crate) fn reach_finish(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> Finish {
    match ts_bounds(obs_seq, tp) {
        (_, Some(up)) => finish_by_ts(obs_seq, up + b),
        (low, None) => Finish::Unknown { wake: low + b + 1 },
    }
}

/// The window of a bounded item whose earliest witness (or alpha) is `first`
/// and whose latest one (for a = 0, its highest output) is `last`: one hop
/// down from `first`, two hops up from `last`'s outputs, which lie at or
/// below `last`.
pub(crate) fn bounded_window(
    obs_seq: &mut ObservationSequence,
    first: usize,
    last: usize,
    b: usize,
) -> DueWindow {
    DueWindow { start: reach_start(obs_seq, first, b), finish: reach_finish(obs_seq, last, b) }
}

/// A window of an unbounded interval with a > 0, widened to the time points
/// whose dates fix the timestamp boxes of its ends: an undated end reaches to
/// the undated stretch it lies in, up to the dated time point before the
/// start and the one after the finish (unknown while none is dated). Every
/// timestamp inside the window is then fixed by dates that no input can
/// move.
pub(crate) fn boxed(obs_seq: &mut ObservationSequence, window: DueWindow) -> DueWindow {
    let segment = obs_seq.interval_at(window.start);
    let start = match segment {
        InfinityIntervals::Interval(first, ..) | InfinityIntervals::InfInterval(first, _)
            if inside_tp(&segment, window.start) =>
        {
            first
        }
        _ => window.start,
    };
    let finish = match window.finish {
        Finish::At(f) => {
            let segment = obs_seq.interval_at(f);
            match segment {
                _ if !inside_tp(&segment, f) => Finish::At(f),
                InfinityIntervals::Interval(_, last, _, _) => Finish::At(last),
                InfinityIntervals::InfInterval(_, low) => Finish::Unknown { wake: low + 1 },
                InfinityIntervals::Literal(..) => Finish::At(f),
            }
        }
        unknown => unknown,
    };
    DueWindow { start, finish }
}

/// The alpha run of `seq` holding `tp`, as (first, last).
fn alpha_run(seq: &PartialSequence, tp: usize) -> Option<(usize, usize)> {
    let runs = &seq.satisfactions;
    let i = runs.partition_point(|r| r.minimum_of() <= tp).checked_sub(1)?;
    let (lo, hi) = runs[i].flatten();
    (tp <= hi).then_some((lo, hi))
}

/// UNTIL: the last hole (a time point without an alpha) before `tp`; `None`
/// when the alpha run reaches time point 0.
pub(crate) fn hole_below(seq: &PartialSequence, tp: usize) -> Option<usize> {
    let below = tp.checked_sub(1)?;
    match alpha_run(seq, below) {
        Some((lo, _)) => lo.checked_sub(1),
        None => Some(below),
    }
}

/// UNTIL: the first hole at or above `tp`.
pub(crate) fn hole_at_or_above(seq: &PartialSequence, tp: usize) -> usize {
    alpha_run(seq, tp).map_or(tp, |(_, hi)| hi + 1)
}

/// The absence run of `seq` holding `tp`, as (first, last); `None` as last for
/// the final unbounded run.
fn absence_run(seq: &AntiPartialSequence, tp: usize) -> Option<(usize, Option<usize>)> {
    let runs = &seq.satisfactions;
    let low = |r: &AntiIntervals| match r {
        AntiIntervals::Literal(a) | AntiIntervals::Interval(a, _) | AntiIntervals::InfInterval(a) => *a,
    };
    let i = runs.partition_point(|r| low(r) <= tp).checked_sub(1)?;
    match runs[i] {
        AntiIntervals::Literal(a) => (tp == a).then_some((a, Some(a))),
        AntiIntervals::Interval(a, b) => (tp <= b).then_some((a, Some(b))),
        AntiIntervals::InfInterval(a) => Some((a, None)),
    }
}

/// NOT UNTIL: the last presence (stored or trimmed alpha) before `tp`; `None`
/// when the absence reaches time point 0.
pub(crate) fn presence_below(seq: &AntiPartialSequence, tp: usize) -> Option<usize> {
    let below = tp.checked_sub(1)?;
    match absence_run(seq, below) {
        Some((lo, _)) => lo.checked_sub(1),
        None => Some(below),
    }
}

/// NOT UNTIL: the first presence at or above `tp`; `None` when the absence
/// goes on without bound.
pub(crate) fn presence_at_or_above(seq: &AntiPartialSequence, tp: usize) -> Option<usize> {
    match absence_run(seq, tp) {
        Some((_, hi)) => hi.map(|hi| hi + 1),
        None => Some(tp),
    }
}

/// The stretches of stored presences at or above `low`: the time points
/// between the absence runs.
pub(crate) fn presences(seq: &AntiPartialSequence, low: usize) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut next = low;
    for run in seq.satisfactions.iter() {
        let (a, b) = match *run {
            AntiIntervals::Literal(a) => (a, Some(a)),
            AntiIntervals::Interval(a, b) => (a, Some(b)),
            AntiIntervals::InfInterval(a) => (a, None),
        };
        if a > next {
            out.push((next, a - 1));
        }
        match b {
            Some(b) => next = next.max(b + 1),
            None => break,
        }
    }
    out
}

/// Unbounded windows: the window of an UNTIL record or parked beta whose
/// chain starts at `seq` and whose latest witness is `last`: between the hole
/// before the chain (or time point 0) and the first hole at or above `last`.
/// `boxed` (a > 0) takes in the timestamp boxes of both ends.
pub(crate) fn until_item_window(
    boxed_ends: bool,
    alphas: &PartialSequence,
    seq: usize,
    last: usize,
    obs_seq: &mut ObservationSequence,
) -> DueWindow {
    let window = DueWindow::new(hole_below(alphas, seq).unwrap_or(0), hole_at_or_above(alphas, last));
    if boxed_ends {
        boxed(obs_seq, window)
    } else {
        window
    }
}

/// Unbounded windows: the window of a NOT UNTIL record or parked beta with
/// earliest witness `first` and latest witness `last`: between the last
/// presence before `first` (or time point 0) and the first presence at or
/// above `last`, which is unknown while the absence goes on. `boxed` (a > 0)
/// takes in the timestamp boxes of both ends.
pub(crate) fn neg_until_item_window(
    boxed_ends: bool,
    evidence: &AntiPartialSequence,
    first: usize,
    last: usize,
    obs_seq: &mut ObservationSequence,
) -> DueWindow {
    let start = presence_below(evidence, first).unwrap_or(0);
    let window = match presence_at_or_above(evidence, last) {
        Some(finish) => DueWindow::new(start, finish),
        None => DueWindow::unfinished(start, UNDATED),
    };
    if boxed_ends {
        boxed(obs_seq, window)
    } else {
        window
    }
}

/// The window of a bounded alpha (UNTIL) or presence (NOT UNTIL) stretch
/// `[first, last]`.
pub(crate) fn alpha_window(obs_seq: &mut ObservationSequence, first: usize, last: usize, b: usize) -> DueWindow {
    bounded_window(obs_seq, first, last, b)
}

/// The window of an unbounded UNTIL alpha run `[first, last]`: the holes
/// around it.
pub(crate) fn alpha_run_window(first: usize, last: usize) -> DueWindow {
    DueWindow::new(first.saturating_sub(1), last + 1)
}

/// Bounded windows: the highest time point up to which the evidence stored
/// from `first` on can go under `cut`. Every stored item from `first` up to it
/// is read only by time points in the settled stretch that starts at
/// `first`'s window start: they are dated at least b below the least
/// timestamp above that stretch. `None` when nothing can go.
pub(crate) fn bounded_trim(
    cut: &SettledCut,
    first: usize,
    b: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let from = reach_start(obs_seq, first, b);
    let high = cut.bound_from(from).checked_sub(1).filter(|h| *h >= from)?;
    let (top, _) = ts_bounds(obs_seq, high + 1);
    let reach = top.checked_sub(b).filter(|r| *r > 0)?;
    start_by_ts(obs_seq, reach).checked_sub(1).filter(|x| *x >= first)
}

/// Unbounded UNTIL: the hole up to which the alpha runs can go under `cut`:
/// the runs below it lie between settled holes in the settled stretch from
/// the hole before the first run. `None` when none can.
pub(crate) fn alpha_runs_trim(cut: &SettledCut, alphas: &PartialSequence) -> Option<usize> {
    let first = alphas.satisfactions.first()?.minimum_of();
    let from = first.saturating_sub(1);
    let high = cut.bound_from(from).checked_sub(1).filter(|h| *h >= from)?;
    hole_below(alphas, high + 1).filter(|g| *g >= first)
}

/// Unbounded NOT UNTIL: the presence up to which the absence evidence stored
/// from `low` on can go under `cut`: every absence below it is read only by
/// pairs inside the settled stretch from `low` up to it. With a > 0 the
/// stretch also takes in the timestamp boxes of its ends. `None` when nothing
/// can go.
pub(crate) fn absence_trim(
    cut: &SettledCut,
    evidence: &AntiPartialSequence,
    low: usize,
    is_boxed: bool,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let high = cut.bound_from(low).checked_sub(1).filter(|h| *h >= low)?;
    let p = presence_below(evidence, high + 1).filter(|p| *p >= low)?;
    if is_boxed && !boxed(obs_seq, DueWindow::new(low, p)).settled_in(cut) {
        return None;
    }
    Some(p)
}

/// The earlier-dying of two windows, both covered (`DueWindow::lowered`).
pub(crate) fn lowest(a: Option<DueWindow>, b: Option<DueWindow>) -> Option<DueWindow> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.lowered(b)),
        (a, b) => a.or(b),
    }
}

impl DueSeq for dyn UntilSeq {
    fn clean_up_at(
        &mut self,
        _from: usize,
        _high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        self.clean_settled(cut, obs_seq)
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        self.key_window(obs_seq)
    }
    fn oldest(&mut self) -> Option<usize> {
        self.oldest_tp()
    }
    fn index_slot(&mut self) -> Option<usize> {
        Some(self.agenda_edge())
    }
}

impl DueSeq for dyn NegUntilSeq {
    fn clean_up_at(
        &mut self,
        _from: usize,
        _high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        self.clean_settled(cut, obs_seq)
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        self.key_window(obs_seq)
    }
    fn oldest(&mut self) -> Option<usize> {
        self.oldest_tp()
    }
    /// NOT UNTIL indexes the keys with a pending beta by its earliest one.
    fn index_slot(&mut self) -> Option<usize> {
        self.min_tp()
    }
}

/// A new UNTIL key is filed under its window; an alpha arriving below every
/// stored one lowers the key to the window of the alpha state it starts.
/// Alphas above the earliest move no window start, and a finish that ends
/// early costs only a visit.
pub(crate) fn file_or_lower_alpha(
    due: &mut DueClean,
    key: &Vec<Constant>,
    seq: &dyn UntilSeq,
    is_new: bool,
    first_alpha: Option<usize>,
    arrived: Option<usize>,
    obs_seq: &mut ObservationSequence,
) {
    if is_new {
        due.file(key.clone(), seq.key_window(obs_seq));
    } else if let Some(tp) = arrived.filter(|tp| first_alpha.map_or(true, |first| *tp < first)) {
        if let Some(window) = seq.first_alpha_window(obs_seq) {
            debug_assert!(seq.first_alpha().map_or(false, |first| first <= tp));
            due.lower(key, window);
        }
    }
}

/// A beta of `tuple` arrived for an UNTIL `key`: a new key is filed under its
/// window, an existing one is lowered by the window of the tuple's state
/// alone (development's 6e7794e4): a beta insert changes no other subscriber,
/// and the key's window already covers theirs.
pub(crate) fn file_or_lower_beta(
    due: &mut DueClean,
    key: &Vec<Constant>,
    tuple: &Valuation,
    seq: &dyn UntilSeq,
    is_new: bool,
    obs_seq: &mut ObservationSequence,
) {
    if is_new {
        due.file(key.clone(), seq.key_window(obs_seq));
    } else if let Some(window) = seq.subscriber_window(tuple, obs_seq) {
        due.lower(key, window);
    }
}

/// Timestamp-history prune of the UNTIL family after a pass: bounded windows
/// and [0,*) (an [a,*) window with a > 0 reads a stored beta's timestamp back
/// without bound and keeps its history, as on development).
///
/// The observation sequence can only be cut from below, so this is the
/// fallback of the due windows' interval check: the history goes below the
/// lowest stored window (`DueClean::history_bound`: the window from time
/// point 0 to it is settled and every key's window starts after it, so no
/// stored state reads a date below it, and the dated time point before each
/// window start is kept), less what is still read from above: input at a
/// live time point reads b timestamps back from the first live time point,
/// and so do the release bounds of the operator's settled regions. A live
/// island at the bottom keeps the history above it; dropping a settled
/// stretch above an island would need the sequence to forget a hole, which
/// it cannot. Pruned once the bound moved by half a window (bounded) or a
/// stride of time points, as a prune drops the sequence's caches.
pub(crate) struct UntilHistoryCut {
    window_end: usize,
    pace: usize,
    pruned_to: Option<usize>,
    /// Every time point below it is gone from the history.
    pub(crate) pruned_below: usize,
}

/// Least advance of the pruned history for [0,*), in time points.
const PRUNE_STRIDE: usize = 64;

impl UntilHistoryCut {
    pub(crate) fn new(interval: TimeInterval) -> Option<Self> {
        if interval.is_infinite() && interval.get_start() > 0 {
            return None;
        }
        let bounded = !interval.is_infinite();
        let window_end = if bounded { interval.get_raw_end() } else { 0 };
        Some(Self {
            window_end,
            pace: if bounded { ((window_end + 1) / 2).max(1) } else { 0 },
            pruned_to: None,
            pruned_below: 0,
        })
    }

    /// After a pass with the settled set `cut`: the time point below which the
    /// history may go, when it moved.
    pub(crate) fn bound(
        &mut self,
        due: &DueClean,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        let unread = due.history_bound(cut)? + 1;
        let top = cut.bound_from(0).checked_sub(1)?;
        let (low, _) = ts_bounds(obs_seq, top);
        let read = start_by_ts(obs_seq, low.saturating_sub(self.window_end));
        // The dated time point before both stays (`clean_up_tp` keeps the
        // segment of its bound, and cuts only at a dated one).
        let bound = dated_at_or_below(obs_seq, unread.min(read).checked_sub(1)?).filter(|b| *b > 0)?;
        let (ts, _) = ts_bounds(obs_seq, bound);
        let moved = match self.pruned_to {
            None => true,
            Some(_) if self.pace == 0 => bound >= self.pruned_below + PRUNE_STRIDE,
            Some(p) => ts >= p + self.pace,
        };
        if !moved {
            return None;
        }
        self.pruned_to = Some(ts);
        self.pruned_below = self.pruned_below.max(bound);
        Some(bound)
    }
}

/// The window of a 0-shape subscriber's first record (`window` takes the
/// record's chain start, earliest witness and highest output). Records are
/// sorted, and so are their windows: the first is the earliest.
pub(crate) fn first_window_0(
    s: &FutureSats0,
    mut window: impl FnMut(usize, usize, usize) -> DueWindow,
) -> Option<DueWindow> {
    s.satisfactions.first().map(|r| window(r.seq, r.tp, r.highest_out))
}

/// The earlier of the windows of an a-shape subscriber's first record (chain
/// start, earliest and latest witness) and, when the rule drops parked betas,
/// its first parked beta.
pub(crate) fn first_window_a(
    s: &FutureSatsA,
    parked: bool,
    mut window: impl FnMut(usize, usize, usize) -> DueWindow,
) -> Option<DueWindow> {
    let run = s.satisfactions.first().map(|r| window(r.seq, r.prev_tp, r.current_tp));
    let park = if parked { s.parked.first().map(|p| window(p.seq, p.tp, p.tp)) } else { None };
    lowest(run, park)
}

/// Drop every record of the 0-shape subscribers whose own window is settled
/// (`settled` takes what `first_window_0`'s `window` takes), and the
/// subscribers left with none.
pub(crate) fn retain_unsettled_0(
    subscribers: &mut HashMap<Valuation, FutureSats0>,
    mut settled: impl FnMut(usize, usize, usize) -> bool,
) {
    subscribers.retain(|_, s| {
        let before = s.satisfactions.len();
        s.satisfactions.retain(|r| !settled(r.seq, r.tp, r.highest_out));
        if s.satisfactions.len() != before {
            s.min_tp = s.satisfactions.first().map(|r| r.tp);
        }
        !s.satisfactions.is_empty()
    });
}

/// Drop every record (and, when the rule drops parked betas, every parked
/// beta) of the a-shape subscribers whose own window is settled, and the
/// subscribers left with nothing.
pub(crate) fn retain_unsettled_a(
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    parked: bool,
    mut settled: impl FnMut(usize, usize, usize) -> bool,
) {
    subscribers.retain(|_, s| {
        let before = (s.satisfactions.len(), s.parked.len());
        s.satisfactions.retain(|r| !settled(r.seq, r.prev_tp, r.current_tp));
        if parked {
            s.parked.retain(|p| !settled(p.seq, p.tp, p.tp));
        }
        if (s.satisfactions.len(), s.parked.len()) != before {
            s.min_tp = s.exact_min_tp();
        }
        !s.satisfactions.is_empty() || !s.parked.is_empty()
    });
}

/// The earliest beta any subscriber stores.
pub(crate) fn min_subscriber_tp<S>(subscribers: &HashMap<Valuation, S>, min_tp: impl Fn(&S) -> Option<usize>) -> Option<usize> {
    subscribers.values().filter_map(min_tp).min()
}

/// The window of an interval `[first, last]` that a bounded NOT UNTIL tuple's
/// dedup record holds as emitted: a beta at or above `first` derives a
/// position of it again only within b after `last` (`reach_finish`), and
/// only while `first`'s timestamp box can still move, which the dated time
/// point before the start rules out.
pub(crate) fn dedup_window(obs_seq: &mut ObservationSequence, first: usize, last: usize, b: usize) -> DueWindow {
    let start = boxed(obs_seq, DueWindow::new(first, first)).start;
    DueWindow { start, finish: reach_finish(obs_seq, last, b) }
}

/// The time points whose input a parked UNTIL beta at `tp` (chain start
/// `seq`) converts from: its outputs and the chain down to them (b
/// timestamps back for a bounded window, down to the hole before the chain
/// for an unbounded one) and its own timestamp box. Once they are settled the
/// conversion's outcome is final (`resolve_parked_a_generic`).
pub(crate) fn parked_resolution(
    bound: Option<usize>,
    alphas: &PartialSequence,
    seq: usize,
    tp: usize,
    obs_seq: &mut ObservationSequence,
) -> DueWindow {
    let start = match bound {
        Some(b) => reach_start(obs_seq, tp, b),
        None => hole_below(alphas, seq).unwrap_or(0),
    };
    boxed(obs_seq, DueWindow::new(start.min(tp), tp))
}

#[cfg(test)]
mod until_due_tests {
    use super::{
        bounded_trim, dedup_window, presence_at_or_above, presence_below, reach_finish, reach_start,
        ts_bounds, UntilHistoryCut,
    };
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
        AntiPartialSequence, AntiSatisfactionDs,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
        init_overlap_free_future_neg_until, OverlapFreePartialSequencesFuture as NegUntilSeq,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
        init_overlap_free_partial_future, OverlapFreePartialSequencesFuture as UntilSeq,
    };
    use crate::operators::due_clean::DueClean;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::{SettledCut, TDataTime, Valuation};
    use std::collections::BTreeSet;
    use std::ops::Range;
    use timely::progress::Antichain;

    type Untils = HashMap<Vec<Constant>, Box<dyn UntilSeq>>;
    type NegUntils = HashMap<Vec<Constant>, Box<dyn NegUntilSeq>>;

    /// The settled set of every input (data and time) from its live bounds:
    /// `(lo, usize::MAX)` is the open tail at `lo`, `(t, t)` the single live
    /// time point `t`.
    fn frontier(live: &[(usize, usize)]) -> Antichain<TDataTime> {
        let mut a = Antichain::new();
        for &(lo, hi) in live {
            a.insert(TDataTime::covering(lo, hi));
        }
        a
    }

    fn open(tp: usize) -> (usize, usize) {
        (tp, usize::MAX)
    }

    fn positions(ranges: Vec<Range<usize>>) -> Vec<usize> {
        ranges.into_iter().flatten().collect()
    }

    fn key(k: i64) -> Vec<Constant> {
        vec![Int(k)]
    }

    fn tuple(k: i64) -> Valuation {
        vec![Int(k), Int(0)]
    }

    /// tp: 0  1  2  3  4  5  (6 undated) 7
    /// ts: 10 12 12 12 15 20 (?)         30
    fn obs() -> ObservationSequence {
        let mut obs = ObservationSequence::init();
        for (tp, ts) in [(0, 10), (1, 12), (2, 12), (3, 12), (4, 15), (5, 20), (7, 30)] {
            obs.insert(tp, ts);
        }
        obs
    }

    /// Both ends of a window are certified by dated time points beyond the
    /// item's reach; an end that no dated time point closes yet is unknown.
    #[test]
    fn windows_close_at_dated_time_points() {
        let mut obs = obs();
        assert_eq!(ts_bounds(&obs, 6), (20, Some(30)));
        assert_eq!(ts_bounds(&obs, 9), (30, None));
        // an item at 4 (ts 15) under b = 3 is reached from ts 12 on: from 1
        // on, 0 (ts 10) is dated below that
        assert_eq!(reach_start(&mut obs, 4, 3), 1);
        // the undated 6 may carry 20: it reaches down to 5
        assert_eq!(reach_start(&mut obs, 6, 0), 5);
        assert_eq!(reach_start(&mut obs, 4, 100), 0);
        // reached up to ts 15: 4 is the last, 5 (ts 20) the first dated past it
        assert_eq!(reach_finish(&mut obs, 1, 3), Finish::At(4));
        // up to ts 23: the undated 6 can carry it, 7 is dated past it
        assert_eq!(reach_finish(&mut obs, 5, 3), Finish::At(6));
        // up to ts 33: nothing is dated past it yet
        assert_eq!(reach_finish(&mut obs, 7, 3), Finish::Unknown { wake: 34 });
        // the undated 6 reads at its upper bound 30
        assert_eq!(reach_finish(&mut obs, 6, 3), Finish::Unknown { wake: 34 });
        // above the last dated time point: no upper bound yet
        assert_eq!(reach_finish(&mut obs, 9, 3), Finish::Unknown { wake: 34 });
        // a dedup interval from the undated 6 starts with 6's undated
        // stretch: the dated 5 before it fixes its box from below
        assert_eq!(dedup_window(&mut obs, 6, 6, 3).start, 6);
        // boxes: a dated end stays, an undated one reaches to its stretch's
        // dated neighbour, unknown above the last date
        assert_eq!(super::boxed(&mut obs, DueWindow::new(2, 4)), DueWindow::new(2, 4));
        assert_eq!(super::boxed(&mut obs, DueWindow::new(6, 6)), DueWindow::new(6, 6));
        assert_eq!(super::boxed(&mut obs, DueWindow::new(3, 9)).finish, Finish::Unknown { wake: 31 });
        assert_eq!(dedup_window(&mut obs, 2, 3, 3), DueWindow::new(2, 4));
    }

    /// The evidence below a settled stretch goes up to the last time point
    /// dated b below the least timestamp above the stretch; a live time point
    /// within reach of the first stored item stops it.
    #[test]
    fn bounded_trims_stop_at_the_reach_of_what_is_live() {
        let mut obs = ObservationSequence::init();
        for tp in 0..=40 {
            obs.insert(tp, tp);
        }
        let b = 5;
        // [0, 29] settled: 30 carries ts 30, so every item dated at most 24 is
        // read only inside the stretch
        let cut = SettledCut::from_frontiers(&[frontier(&[open(30)]).borrow()], 0);
        assert_eq!(bounded_trim(&cut, 3, b, &mut obs), Some(24));
        // a live island at 10 lies within reach of 12 (from 7 on), not of 20
        let cut = SettledCut::from_frontiers(&[frontier(&[(10, 10), open(30)]).borrow()], 0);
        assert_eq!(bounded_trim(&cut, 12, b, &mut obs), None);
        assert_eq!(bounded_trim(&cut, 20, b, &mut obs), Some(24));
        // nothing lies far enough below the stretch's end
        assert_eq!(bounded_trim(&cut, 26, b, &mut obs), None);
    }

    /// NOT UNTIL's breakers: a stored alpha, or an evidence time point that a
    /// visit trimmed (it reads as one).
    #[test]
    fn presences_bound_the_absence() {
        let mut seq = AntiPartialSequence::empty();
        seq.insert(10);
        seq.insert(11);
        seq.insert(20);
        assert_eq!(presence_below(&seq, 15), Some(11));
        assert_eq!(presence_below(&seq, 9), None);
        assert_eq!(presence_below(&seq, 11), Some(10));
        assert_eq!(presence_at_or_above(&seq, 12), Some(20));
        assert_eq!(presence_at_or_above(&seq, 10), Some(10));
        assert_eq!(presence_at_or_above(&seq, 21), None);
        seq.clean_up(4);
        assert_eq!(presence_below(&seq, 7), Some(4));
    }

    /// Development's 6e7794e4 in window terms: a beta insert for one tuple
    /// leaves every other subscriber's window as it was, and the key's window
    /// is the earliest of them, so the insert path lowers a key by the
    /// inserted subscriber's window alone. Out of order: later betas first,
    /// then older ones for tuples that already hold one.
    #[test]
    fn a_beta_insert_moves_only_its_subscribers_window() {
        let t = |x: i64| -> Valuation { vec![Int(0), Int(x)] };
        let inserts = vec![(t(1), 7), (t(2), 5), (t(3), 6), (t(1), 8), (t(2), 3), (t(3), 1), (t(1), 2)];
        let tuples: Vec<Valuation> = (1..=3).map(t).collect();
        let lowest = |ws: &[Option<DueWindow>]| ws.iter().fold(None, |acc, w| super::lowest(acc, *w));
        for interval in [TimeInterval::new(0, TS::new(10)), TimeInterval::new(2, TS::new(6))] {
            let mut obs = ObservationSequence::init();
            for tp in 0..=20 {
                obs.insert(tp, tp);
            }
            let mut stats = RangeStats::init(0.1, 0.025);
            let mut until = init_overlap_free_partial_future(interval);
            let mut neg = init_overlap_free_future_neg_until(interval);
            for (tuple, tp) in inserts.iter() {
                let before: Vec<_> = tuples.iter().map(|u| until.subscriber_window(u, &mut obs)).collect();
                let neg_before: Vec<_> = tuples.iter().map(|u| neg.subscriber_window(u, &mut obs)).collect();
                until.insert_beta(tuple, *tp, &mut obs, &mut stats);
                neg.insert_beta(tuple, *tp, &mut obs, &mut stats);
                let after: Vec<_> = tuples.iter().map(|u| until.subscriber_window(u, &mut obs)).collect();
                let neg_after: Vec<_> = tuples.iter().map(|u| neg.subscriber_window(u, &mut obs)).collect();
                for (i, u) in tuples.iter().enumerate() {
                    if u != tuple {
                        assert_eq!(before[i], after[i], "UNTIL: an insert for {:?} at {} moved {:?}", tuple, tp, u);
                        assert_eq!(neg_before[i], neg_after[i], "NOT UNTIL: an insert for {:?} at {} moved {:?}", tuple, tp, u);
                    }
                }
                assert_eq!(until.key_window(&mut obs), lowest(&after), "UNTIL key after {:?} at {}", tuple, tp);
                assert_eq!(neg.key_window(&mut obs), lowest(&neg_after), "NOT UNTIL key after {:?} at {}", tuple, tp);
            }
            assert_eq!(until.subscriber_window(&t(9), &mut obs), None);
            assert_eq!(neg.subscriber_window(&t(9), &mut obs), None);
        }
    }

    /// Feeds time point `tp` (ts = tp) to an UNTIL store and its never-cleaned
    /// reference: `alphas` and `betas` are the keys with an alpha / a beta
    /// there. Returns the verdicts both emitted.
    fn feed_until(
        stores: (&mut Untils, &mut Untils),
        due: &mut DueClean,
        obs: (&mut ObservationSequence, &mut ObservationSequence),
        interval: TimeInterval,
        tp: usize,
        alphas: &[i64],
        betas: &[i64],
    ) -> (Vec<(usize, i64)>, Vec<(usize, i64)>) {
        let (store, never) = stores;
        let (obs, obs_never) = obs;
        let mut stats = RangeStats::init(0.1, 0.025);
        let (mut got, mut want) = (Vec::new(), Vec::new());
        for &k in alphas {
            let is_new = !store.contains_key(&key(k));
            let seq = store.entry(key(k)).or_insert_with(|| init_overlap_free_partial_future(interval));
            let first = seq.first_alpha();
            for (t, ranges) in seq.insert_alpha(vec![Single(tp)], obs, &mut stats) {
                got.extend(positions(ranges).into_iter().map(|p| (p, t[0].clone().as_i64())));
            }
            super::file_or_lower_alpha(due, &key(k), seq.as_ref(), is_new, first, Some(tp), obs);
            let seq = never.entry(key(k)).or_insert_with(|| init_overlap_free_partial_future(interval));
            for (t, ranges) in seq.insert_alpha(vec![Single(tp)], obs_never, &mut stats) {
                want.extend(positions(ranges).into_iter().map(|p| (p, t[0].clone().as_i64())));
            }
        }
        for &k in betas {
            let is_new = !store.contains_key(&key(k));
            let seq = store.entry(key(k)).or_insert_with(|| init_overlap_free_partial_future(interval));
            got.extend(positions(seq.insert_beta(&tuple(k), tp, obs, &mut stats)).into_iter().map(|p| (p, k)));
            super::file_or_lower_beta(due, &key(k), &tuple(k), seq.as_ref(), is_new, obs);
            let seq = never.entry(key(k)).or_insert_with(|| init_overlap_free_partial_future(interval));
            want.extend(positions(seq.insert_beta(&tuple(k), tp, obs_never, &mut stats)).into_iter().map(|p| (p, k)));
        }
        (got, want)
    }

    trait AsI64 {
        fn as_i64(self) -> i64;
    }

    impl AsI64 for Constant {
        fn as_i64(self) -> i64 {
            match self {
                Int(v) => v,
                other => panic!("not an int: {:?}", other),
            }
        }
    }

    /// UNTIL [0,b] and [a,b], time point 0 dated but live in an island until
    /// the end, ts = tp. A new key at every time point (an alpha there, its
    /// beta at the next one), a beta-only key every third, and a key that
    /// lives across the run with its first alpha well above the island. The
    /// keys whose windows lie above the island leave as their windows settle,
    /// so the store stays bounded; the verdicts equal a store that never
    /// cleans, each once, also after the island's own input arrives last.
    #[test]
    fn until_keys_above_a_live_island_leave_at_their_windows() {
        for interval in [TimeInterval::new(0, TS::new(10)), TimeInterval::new(2, TS::new(10))] {
            let b = 10;
            let mut due = DueClean::new(interval);
            let (mut store, mut never): (Untils, Untils) = (HashMap::default(), HashMap::default());
            let (mut obs, mut obs_never) = (ObservationSequence::init(), ObservationSequence::init());
            obs.insert(0, 0);
            obs_never.insert(0, 0);
            let (mut got, mut want) = (Vec::new(), Vec::new());
            let mut most = 0;
            for tp in 1..1_500usize {
                obs.insert(tp, tp);
                obs_never.insert(tp, tp);
                due.register_time(&TDataTime::TimePoint(tp));
                due.dated(tp, &mut store, &mut obs);
                let mut alphas = vec![tp as i64];
                let mut betas = vec![tp as i64 - 1];
                if tp % 3 == 0 {
                    betas.push(-(tp as i64));
                }
                if tp >= 2 * b {
                    alphas.push(-1_000_000);
                    if tp % 7 == 0 {
                        betas.push(-1_000_000);
                    }
                }
                let (g, w) = feed_until((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, tp, &alphas, &betas);
                got.extend(g);
                want.extend(w);
                let f = frontier(&[(0, 0), open(tp + 1)]);
                let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
                assert_eq!(due.len(), store.len());
                most = most.max(store.len());
            }
            // a key lives while b + 1 time points can read it from below and
            // above, plus a pace; the long-lived key stays
            assert!(most <= 4 * b, "{:?}: the store reached {most} keys", interval);
            // the island's own input arrives last: an alpha and a beta at 0
            let (g, w) = feed_until((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, 0, &[1, -3], &[0, 7]);
            got.extend(g);
            want.extend(w);
            got.sort();
            want.sort();
            let distinct: BTreeSet<_> = got.iter().cloned().collect();
            assert_eq!(got.len(), distinct.len(), "{:?}: a verdict twice", interval);
            assert_eq!(got, want, "{:?}", interval);
        }
    }

    /// UNTIL [0,10], ts = tp, alpha run [10, 40] except the island 18, whose
    /// input arrives last. A beta at 30 emits 20..30; a late beta at 25
    /// merges into its run and lowers its start (the window grows with its
    /// item: it now reaches 15, the island included). Every time point but 18
    /// settles far past 40: the run must stay, so that the island's alpha
    /// extends it and its beta emits only what is new.
    #[test]
    fn a_merged_run_waits_for_an_island_its_late_beta_reaches() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut due = DueClean::new(interval);
        let (mut store, mut never): (Untils, Untils) = (HashMap::default(), HashMap::default());
        let (mut obs, mut obs_never) = (ObservationSequence::init(), ObservationSequence::init());
        let (mut got, mut want) = (Vec::new(), Vec::new());
        for tp in 0..=80usize {
            obs.insert(tp, tp);
            obs_never.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
            due.dated(tp, &mut store, &mut obs);
        }
        let alphas: Vec<usize> = (10..=40).filter(|tp| *tp != 18).collect();
        for tp in alphas {
            let (g, w) = feed_until((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, tp, &[5], &[]);
            got.extend(g);
            want.extend(w);
        }
        for tp in [30, 25] {
            let (g, w) = feed_until((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, tp, &[], &[5]);
            got.extend(g);
            want.extend(w);
        }
        let f = frontier(&[(18, 18), open(81)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.contains_key(&key(5)), "the run reaching the island went");
        let (g, w) = feed_until((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, 18, &[5], &[5]);
        got.extend(g);
        want.extend(w);
        got.sort();
        want.sort();
        assert_eq!(got, want);
        assert_eq!(got, (10..=30).map(|p| (p, 5)).collect::<Vec<_>>());
        // the island settles: the key goes
        let f = frontier(&[open(81)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(!store.contains_key(&key(5)));
    }

    /// UNTIL [0,5]: a run whose reach ends past ts 13 is not due while no
    /// time point is dated past it, although every time point is settled
    /// (a watermark settles without dating); a date past it makes it due.
    #[test]
    fn a_window_waits_for_the_date_that_ends_it() {
        let interval = TimeInterval::new(0, TS::new(5));
        let mut due = DueClean::new(interval);
        let mut store: Untils = HashMap::default();
        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.1, 0.025);
        for tp in 0..=10 {
            obs.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
        }
        let mut seq = init_overlap_free_partial_future(interval);
        seq.insert_alpha(vec![Multiple(5, 7)], &mut obs, &mut stats);
        seq.insert_beta(&tuple(1), 8, &mut obs, &mut stats);
        due.file(key(1), seq.key_window(&mut obs));
        store.insert(key(1), seq);
        due.register_time(&TDataTime::TimePoint(20));
        let f = frontier(&[open(21)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.contains_key(&key(1)), "removed with its window's end unknown");
        obs.insert(21, 30);
        due.register_time(&TDataTime::TimePoint(21));
        due.dated(30, &mut store, &mut obs);
        let f = frontier(&[open(22)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(!store.contains_key(&key(1)));
    }

    /// UNTIL [2,6] (and [2,*)): a beta at 3 (ts 10) is parked because its
    /// window's timestamps are unknown; the alphas at 1 and 2 arrive, then
    /// their timestamps, without an event that reaches the key. Once what
    /// its conversion reads is settled, a visit converts it as the
    /// end-of-stream flush would, and the flush returns its verdicts; without
    /// the flush (the aggregation) the visit drops it.
    #[test]
    fn a_parked_beta_is_resolved_once_its_outcome_is_final() {
        for interval in [TimeInterval::new(2, TS::new(6)), TimeInterval::new(2, TS::INFINITY)] {
            for flushes in [true, false] {
                let mut due = DueClean::new(interval);
                let mut store: Untils = HashMap::default();
                let mut obs = ObservationSequence::init();
                let mut stats = RangeStats::init(0.1, 0.025);
                obs.insert(0, 0);
                obs.insert(3, 10);
                let mut seq = init_overlap_free_partial_future(interval);
                if flushes {
                    seq.flushes_parked();
                }
                assert!(seq.insert_beta(&tuple(7), 3, &mut obs, &mut stats).is_empty());
                let res = seq.insert_alpha(vec![Multiple(1, 2)], &mut obs, &mut stats);
                assert!(res.iter().all(|(_, v)| v.is_empty()));
                obs.insert(1, 5);
                obs.insert(2, 6);
                obs.insert(4, 20);
                for tp in 0..=4 {
                    due.register_time(&TDataTime::TimePoint(tp));
                }
                due.file(key(7), seq.key_window(&mut obs));
                store.insert(key(7), seq);
                // the hole above the alphas settles too
                let f = frontier(&[open(5)]);
                let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
                let flushed = store
                    .get_mut(&key(7))
                    .map(|seq| seq.flush_parked(&mut obs, &mut stats))
                    .unwrap_or_default();
                if flushes {
                    assert_eq!(flushed, vec![(tuple(7), vec![1..3])], "{:?}", interval);
                } else {
                    assert!(flushed.into_iter().all(|(_, v)| v.is_empty()), "{:?}", interval);
                }
            }
        }
    }

    /// UNTIL [0,*): a run is closed by the settled holes around its chain. A
    /// live island inside the chain keeps it; once the island settles without
    /// an alpha (a hole), the run and the alphas below the hole go.
    #[test]
    fn unbounded_runs_go_between_settled_holes() {
        let interval = TimeInterval::new(0, TS::INFINITY);
        let mut due = DueClean::new(interval);
        let mut store: Untils = HashMap::default();
        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.1, 0.025);
        for tp in 0..=60 {
            obs.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
        }
        let mut seq = init_overlap_free_partial_future(interval);
        seq.insert_alpha(vec![Multiple(10, 14), Multiple(16, 19)], &mut obs, &mut stats);
        assert_eq!(positions(seq.insert_beta(&tuple(1), 20, &mut obs, &mut stats)), vec![16, 17, 18, 19, 20]);
        due.file(key(1), seq.key_window(&mut obs));
        store.insert(key(1), seq);
        // 15 is live: an alpha there would join the runs
        let f = frontier(&[(15, 15), open(61)]);
        for _ in 0..3 {
            let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        }
        let seq = store.get(&key(1)).unwrap();
        assert_eq!(seq.oldest_tp(), Some(10), "state went while the island could still join it");
        // 15 settles as a hole: the run at 16..20 is closed by 15 and 21, and
        // the alphas at 10..14 lie between 9 and 15
        let f = frontier(&[open(61)]);
        for _ in 0..3 {
            let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        }
        assert!(!store.contains_key(&key(1)));
    }

    /// Feeds time point `tp` (ts = tp) to a NOT UNTIL store and its
    /// never-cleaned reference, then sweeps both under `swept` (the alpha
    /// input's settled set). Returns the verdicts both emitted.
    fn feed_neg(
        stores: (&mut NegUntils, &mut NegUntils),
        due: &mut DueClean,
        obs: (&mut ObservationSequence, &mut ObservationSequence),
        interval: TimeInterval,
        tp: usize,
        alphas: &[i64],
        betas: &[i64],
        swept: &SettledCut,
    ) -> (BTreeSet<(usize, i64)>, BTreeSet<(usize, i64)>) {
        let (store, never) = stores;
        let (obs, obs_never) = obs;
        let mut stats = RangeStats::init(0.1, 0.025);
        let (mut got, mut want) = (BTreeSet::new(), BTreeSet::new());
        for &k in alphas {
            let is_new = !store.contains_key(&key(k));
            let seq = store.entry(key(k)).or_insert_with(|| init_overlap_free_future_neg_until(interval));
            seq.insert_alpha(tp, obs);
            if is_new {
                due.file(key(k), seq.key_window(obs));
            } else if let Some(window) = seq.alpha_window(tp, obs) {
                due.lower(&key(k), window);
            }
            never.entry(key(k)).or_insert_with(|| init_overlap_free_future_neg_until(interval)).insert_alpha(tp, obs_never);
        }
        for &k in betas {
            let is_new = !store.contains_key(&key(k));
            let seq = store.entry(key(k)).or_insert_with(|| init_overlap_free_future_neg_until(interval));
            got.extend(positions(seq.insert_beta(&tuple(k), tp, obs, &mut stats)).into_iter().map(|p| (p, k)));
            if is_new {
                due.file(key(k), seq.key_window(obs));
            } else if let Some(window) = seq.subscriber_window(&tuple(k), obs) {
                due.lower(&key(k), window);
            }
            let seq = never.entry(key(k)).or_insert_with(|| init_overlap_free_future_neg_until(interval));
            want.extend(positions(seq.insert_beta(&tuple(k), tp, obs_never, &mut stats)).into_iter().map(|p| (p, k)));
        }
        for (k, seq) in store.iter_mut() {
            for (_, ranges) in seq.compute_sats(swept, obs, &mut stats) {
                got.extend(positions(ranges).into_iter().map(|p| (p, k[0].clone().as_i64())));
            }
        }
        for (k, seq) in never.iter_mut() {
            for (_, ranges) in seq.compute_sats(swept, obs_never, &mut stats) {
                want.extend(positions(ranges).into_iter().map(|p| (p, k[0].clone().as_i64())));
            }
        }
        (got, want)
    }

    /// NOT UNTIL [0,b] and [a,b], ts = tp, time point 0 (or 5) dated but live
    /// until the end. A new key at every time point (an alpha there, its beta
    /// at the next one) and a beta-only key every third. Every key's evidence
    /// reads absence from time point 0 until a visit trims it, but a key that
    /// holds no beta and only settled presences answers like a new key: the
    /// keys above the island leave, and the store stays bounded. Verdicts
    /// equal a store that never cleans, also after the island's input.
    #[test]
    fn neg_until_keys_above_a_live_island_leave() {
        for interval in [TimeInterval::new(0, TS::new(10)), TimeInterval::new(2, TS::new(10))] {
            for island in [0usize, 5] {
                let b = 10;
                let mut due = DueClean::new(interval).swept();
                let (mut store, mut never): (NegUntils, NegUntils) = (HashMap::default(), HashMap::default());
                let (mut obs, mut obs_never) = (ObservationSequence::init(), ObservationSequence::init());
                let (mut got, mut want) = (BTreeSet::new(), BTreeSet::new());
                let mut most = 0;
                for tp in 0..800usize {
                    obs.insert(tp, tp);
                    obs_never.insert(tp, tp);
                    due.register_time(&TDataTime::TimePoint(tp));
                    due.dated(tp, &mut store, &mut obs);
                    let swept = SettledCut::from_frontiers(&[frontier(&[(island, island), open(tp + 1)]).borrow()], 0);
                    if tp == island {
                        continue;
                    }
                    let mut betas = vec![tp as i64 - 1];
                    if tp % 3 == 0 {
                        betas.push(-(tp as i64));
                    }
                    let (g, w) = feed_neg((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, tp, &[tp as i64], &betas, &swept);
                    got.extend(g);
                    want.extend(w);
                    let f = frontier(&[(island, island), open(tp + 1)]);
                    let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
                    assert_eq!(due.len(), store.len());
                    most = most.max(store.len());
                }
                assert!(most <= 6 * b, "{:?} island {island}: the store reached {most} keys", interval);
                let swept = SettledCut::from_frontiers(&[frontier(&[open(800)]).borrow()], 0);
                let (g, w) = feed_neg((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, island, &[1], &[0, 4, -9], &swept);
                got.extend(g);
                want.extend(w);
                assert_eq!(got, want, "{:?} island {island}", interval);
            }
        }
    }

    /// NOT UNTIL [0,10], ts = tp: a key holding only a presence at 50 stays
    /// while a time point within its reach is live (55): a late beta there
    /// must read it, where a new key would read absence down to 45.
    #[test]
    fn a_presence_keeps_its_key_while_a_beta_above_can_read_it() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut due = DueClean::new(interval).swept();
        let (mut store, mut never): (NegUntils, NegUntils) = (HashMap::default(), HashMap::default());
        let (mut obs, mut obs_never) = (ObservationSequence::init(), ObservationSequence::init());
        for tp in 0..=100usize {
            obs.insert(tp, tp);
            obs_never.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
        }
        let swept = SettledCut::from_frontiers(&[frontier(&[(55, 55), open(101)]).borrow()], 0);
        let _ = feed_neg((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, 50, &[3], &[], &swept);
        let f = frontier(&[(55, 55), open(101)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.contains_key(&key(3)), "a presence a live beta can read went");
        let swept = SettledCut::from_frontiers(&[frontier(&[open(101)]).borrow()], 0);
        let (got, want) = feed_neg((&mut store, &mut never), &mut due, (&mut obs, &mut obs_never), interval, 55, &[], &[3], &swept);
        assert_eq!(got, want);
        assert_eq!(got, (51..=55).map(|p| (p, 3)).collect::<BTreeSet<_>>());
    }

    /// The history goes no lower than what a live island at the bottom can
    /// still read; once the island settles it goes up to b below the end of
    /// the settled stretch, paced by half a window.
    #[test]
    fn the_history_stays_above_a_live_island() {
        let interval = TimeInterval::new(0, TS::new(10));
        let due = DueClean::new(interval);
        let mut history = UntilHistoryCut::new(interval).unwrap();
        let mut obs = ObservationSequence::init();
        for tp in 0..=200 {
            obs.insert(tp, tp);
        }
        let cut = SettledCut::from_frontiers(&[frontier(&[(3, 3), open(201)]).borrow()], 0);
        assert_eq!(history.bound(&due, &cut, &mut obs), None);
        let cut = SettledCut::from_frontiers(&[frontier(&[open(201)]).borrow()], 0);
        assert_eq!(history.bound(&due, &cut, &mut obs), Some(189));
        // not moved by half a window yet
        let cut = SettledCut::from_frontiers(&[frontier(&[open(203)]).borrow()], 0);
        assert_eq!(history.bound(&due, &cut, &mut obs), None);
        assert!(UntilHistoryCut::new(TimeInterval::new(2, TS::INFINITY)).is_none());
    }
}
