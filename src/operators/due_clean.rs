//! Clean-up of the SINCE, UNTIL, ONCE and EVENTUALLY operators and their
//! negated and aggregating forms through due windows (see `DueIndex`): the
//! parts the families share. A family implements `DueSeq` for its sequences
//! and files every key under the due window of the state a visit would remove
//! first: the time points that can still read or change it.
//!
//! Every key is filed when it is created and looked at only when the settled
//! set covers its window from start to finish, never by the settled prefix:
//! state whose whole window lies above a live island is cleaned while the
//! island stays.
//!
//! An item may go once its window `[S, F]` is settled on every input and on
//! the time input, and both ends are certified: `S - 1` is a DATED time point
//! whose timestamp is out of the item's reach (or `S = 0`), and so is
//! `F + 1`. Timestamps are non-decreasing in time points, so every time point
//! outside the window is out of reach, and the dated ends fix the timestamp
//! of every undated time point inside it (an input that breaks monotonicity
//! voids both certificates; the source warns about it). A window that leaves
//! out a time point that can still touch the item lets a visit remove it too
//! early: its verdicts come twice (an emitted range is the dedup memory of
//! its outputs) or are lost. With b the end of the temporal window, lo/hi the
//! bounds of a time point's timestamp:
//! - A past record (ONCE, SINCE, NOT SINCE and the aggregations) with
//!   witnesses from l to h, whose lowest output is l_out (l when a = 0):
//!   `[start_by_ts(lo(l_out) - b), finish_by_ts(hi(h) + b)]`. The start is
//!   two hops down, to its lowest output and from there to that output's
//!   lowest witness: a late beta in an island there derives the record's
//!   outputs again.
//! - A future record (EVENTUALLY, UNTIL, NOT UNTIL) with witnesses from l to
//!   h and highest output h_out: `[start_by_ts(lo(l) - b),
//!   finish_by_ts(hi(h_out) + b)]`, two hops up; from the HIGHEST witness,
//!   not the earliest the record is stored under.
//! - An alpha point k (a SINCE run element, a NOT SINCE presence) is read by
//!   late betas from below: past `[start_by_ts(lo(k) - b),
//!   finish_by_ts(hi(k - 1) + b)]`, future `[start_by_ts(lo(k + 1) - b),
//!   finish_by_ts(hi(k) + b)]`.
//! - A parked beta at j has emitted nothing: `[j, finish_by_ts(hi(j) + b)]`.
//! - A pending output at i (an aggregate's release, an asked join's
//!   question): past `[start_by_ts(lo(i) - b), finish_by_tp(i)]`, future
//!   `[start_by_tp(i), finish_by_ts(hi(i) + b)]`: the end at i itself needs
//!   i's timestamp fixed by dates. Both sinks decide when such an output is
//!   final by one rule (`framework::FinalRule`); a family asked by a sink
//!   counts as settled only what the sink no longer owes, where no question
//!   can still come or wait (`TemporalOp::visit`).
//! - Breakers only shrink a window, and only SETTLED ones: an alpha hole of
//!   the key for SINCE and UNTIL, an alpha presence for NOT SINCE and NOT
//!   UNTIL. A trimmed position is not a hole. A window narrower than these
//!   (capped at a previous presence, a parked record dropped earlier) carries
//!   its own argument in the family's code.
//! - A past record is also dead when its outputs from l_out to F lie in the
//!   operator's own output-settled set (outside every owed hull): sufficient,
//!   not necessary, and only for the acyclic owed set; in a LETPAST cycle
//!   the inputs' settled set decides.
//! - A bounded window counts in timestamps. Its end is known once a time
//!   point is dated past its reach; until then the key waits for that date
//!   (`dated`). A visit paces the key: its next window reaches at least half
//!   a window, in timestamps, past the visit (one timestamp for a swept
//!   operator).
//! - An unbounded window expires nothing with time: a past finish is never
//!   known by time, a future start is 0, and only a settled hole closes the
//!   window (ONCE and EVENTUALLY [a,*) keys never close). Windows count in
//!   time points, and a visit that removed nothing makes the key wait as long
//!   again as it has gone unchanged, so a key whose state keeps living is
//!   visited a logarithmic number of times.
//!
//! A fact line or a timestamp line gives a time point its timestamp; a
//! watermark or an ELAPSED claim gives none. Under the timestamp contract
//! every time point has its timestamp before it is settled, so one without a
//! timestamp is live: its facts can come first. Such a time point lies inside
//! windows and never certifies one: `start_by_ts`, `finish_by_ts`,
//! `start_by_tp` and `finish_by_tp` answer with time points that have a
//! timestamp only. The tp = ts sequence gives every time point its timestamp
//! by the promise, the time model the operators evaluate under.
//!
//! A settled window does not mean that the operator has used every witness
//! in it. The condition assumes eager emission (a visit runs after the
//! operator's own resolution in the activation), but a parked beta is
//! resolved lazily: by an update of the time path that covers it (ONCE and
//! EVENTUALLY [a,b], a > 0) or by an event that reaches it (UNTIL [a,b] and
//! [a,*)). Resolved after a visit removed a record it meets, it would emit
//! that record's outputs again.
//! - ONCE and EVENTUALLY [a,b] and their aggregations: under the timestamp
//!   contract every time point whose timestamp can place a parked beta onto a
//!   record lies in the record's window and gets its timestamp before it
//!   settles, and the sweep that follows each timestamp (of its message, or
//!   of the activation that names it, before the activation's due visit)
//!   covers the parked betas it can place, its own time point's included. So
//!   a parked beta is placed, or dead, before the window settles. Test, debug
//!   and checks builds check that no released parked beta holds a position
//!   of a removed record (`SettledRuns`).
//! - UNTIL resolves a parked beta in the visit, before the records it can
//!   merge into, once everything its conversion reads is settled
//!   (`parked_resolution` in `until_due`).
//!
//! An item's window grows with it: a late beta merging into a run lowers its
//! start, a bridging merge or an extension raises its finish. The family
//! refiles the key (`lower`, `reset`), and a visit computes the key's window
//! again before it looks (the filed window only scheduled it); the rule
//! checks every item against its own window (see `DueSeq`). A stale window
//! is too wide only for an item that has not changed.
//!
//! The timestamp history is a prefix structure, so it is pruned at a window
//! that starts at time point 0: up to `history_bound`, where that window is
//! settled and below every stored window. The families convert it to their
//! bounds: `HistoryCut` for the future families (by time point),
//! and `PastHistoryCut` for ONCE and the SINCE family (by timestamp). ONCE
//! [a,*), whose keys never die, keeps its history.
//!
//! A window start inside the settled stretch from time point 0 holds the
//! history back only as far as the key's state still needs timestamps there.
//! Nothing below the stretch's end can still reach the state, and a due
//! decision reads such a start only through the stretch
//! (`SettledCut::bound_from`), the same for every start inside it. Counted
//! as computed, the start of a run that never breaks (its first position is
//! the dedup memory of all it emitted) would hold the history from there for
//! good. What the state still needs differs by family, as their reads below
//! the kept history do:
//! - ONCE and the ONCE aggregation file such a start at their first read
//!   (`DueSeq::first_read`: the deciding beta of the first run, its last, or
//!   the first parked beta; `filed`): a run whose deciding beta's timestamp is
//!   gone reads its end as unknown and would never go. A run in ONCE [a,b]
//!   also reads its first beta; that timestamp goes only once the beta's
//!   window has closed below a settled time point, and the run then reads
//!   its last beta alone.
//! - EVENTUALLY and its aggregations prune without the stored starts
//!   (`HistoryCut::bound_open`): below the kept history a run reads the first
//!   kept timestamp, no less than its own, which only widens its window; a
//!   parked beta without a timestamp is live under the timestamp contract and
//!   reads nothing below the bound (`eventually_due`).
//! - The SINCE and UNTIL families file their starts as computed.

// The family ports file their keys through this module.
#![allow(dead_code)]

use std::rc::Rc;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::{DueIndex, DueWindow, Finish};
use crate::operators::data_structures::observation_sequence::{
    inside_tp, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::{SettledCut, TimedView};
use crate::state::agenda::AgendaSlot;
use crate::state::store::KeyedStore;
use crate::timeunits::TimeInterval;
use crate::types::TDataTime;

/// What a due-window visit needs from a key's state. A visit that moves the
/// state's slot (`AgendaSlot`) refiles the key in the operator's time-path
/// agenda, when the operator keeps one.
pub(crate) trait DueSeq: AgendaSlot {
    /// Apply the clean-up rule. Every time point from `from` to `high` is
    /// settled under `cut`, which covers the time input. `from` is the start
    /// of the key's due window, computed again from the current state just
    /// before the visit (`due_window`).
    ///
    /// The rule removes an item only when the settled set covers that item's
    /// own window, computed from its current state with certified ends (see
    /// the module doc): it lies within `[from, high]`, or `cut` covers it.
    /// That the item lies above `from` is not enough: `from` starts the window
    /// of the item that ends first, and a record's window starts two hops
    /// below the record. The rule runs after the operator's own resolution
    /// in the activation (`DueClean::clean`).
    fn clean_up_at(
        &mut self,
        from: usize,
        high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp;
    /// The due window of the state a visit would remove first, computed from
    /// the current state, with the starts and ends of the module doc (two
    /// hops for a record that has emitted outputs, the dated certificates of
    /// `start_by_ts` and the others); `None` when the key holds no state and
    /// can go. Alpha points that late betas can still read are state.
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// Earliest stored item; it moves when a visit removed something.
    fn oldest(&mut self) -> Option<usize>;
    /// The first time point whose timestamp the key's state still needs,
    /// apart from the timestamps its window's start is computed from; `None`
    /// files the start as computed. The state may read lower ones it no
    /// longer needs: a run in ONCE [a,b] reads its first beta, whose
    /// timestamp the history drops once that beta's window has closed below
    /// a settled time point, and the run then reads its last beta alone. A
    /// start inside the settled prefix is filed no lower than it
    /// (`DueClean::filed`). A family that prunes without the stored starts
    /// (`HistoryCut::bound_open`) names none.
    fn first_read(&mut self) -> Option<usize> {
        None
    }
}

/// The keyed states the due windows visit (`DueClean::clean`,
/// `DueClean::dated`): an operator's `KeyedStore`, which refiles a visited key
/// in its agenda when the visit moved its slot, and in the tests a map without
/// an agenda.
pub(crate) trait DueStates<S: ?Sized> {
    /// Runs `f` on the state of `key` and keeps the key when it returns true;
    /// otherwise the key goes. `None` when no state is held for `key`.
    fn visit(&mut self, key: &Vec<Constant>, f: impl FnOnce(&mut S) -> bool) -> Option<bool>;
}

impl<S: AgendaSlot + ?Sized> DueStates<S> for KeyedStore<Vec<Constant>, Box<S>> {
    fn visit(&mut self, key: &Vec<Constant>, f: impl FnOnce(&mut S) -> bool) -> Option<bool> {
        self.retain_key(key, |state| f(state.as_mut()))
    }
}

#[cfg(test)]
impl<S: ?Sized> DueStates<S> for HashMap<Vec<Constant>, Box<S>> {
    fn visit(&mut self, key: &Vec<Constant>, f: impl FnOnce(&mut S) -> bool) -> Option<bool> {
        let keep = f(self.get_mut(key)?.as_mut());
        if !keep {
            self.remove(key);
        }
        Some(keep)
    }
}

/// What becomes of a visited key in the due index, applied once the visit is
/// through (`DueClean::clean`).
enum Filing {
    /// The key goes.
    Release,
    /// The key is filed under this window.
    Under(Option<DueWindow>),
    /// The clean-up rule ran on the key up to `high` and kept it: it is
    /// filed under `window`, reaching the pacing floor after the visit,
    /// which a bounded window has computed in the visit (`floor`) and an
    /// unbounded one takes from the index (`DueClean::unbounded_floor`).
    Paced { window: Option<DueWindow>, high: usize, removed: bool, floor: Option<Finish> },
}

/// The end of a window that reaches timestamp `ts`: the last time point that
/// can carry a timestamp at most `ts`, the one before the first time point
/// DATED past it (its certificate). Time points without a timestamp, live
/// under the timestamp contract, can carry `ts` and lie inside. Unknown while
/// no time point has a timestamp past it; it can become known once a
/// timestamp above `ts` arrives, which is the wake value.
pub(crate) fn finish_by_ts(obs_seq: &mut ObservationSequence, ts: usize) -> Finish {
    match obs_seq.associated_lower_bound_ts(ts + 1) {
        InfinityIntervalsReturn::Literal(tp) => Finish::At(tp.saturating_sub(1)),
        _ => Finish::Unknown { wake: ts + 1 },
    }
}

/// The start of a window that reaches back to timestamp `ts`: the first time
/// point that can carry a timestamp at least `ts`, the one after the last time
/// point DATED before it (its certificate), or 0 when none is (also when the
/// pruned history held it).
pub(crate) fn start_by_ts(obs_seq: &mut ObservationSequence, ts: usize) -> usize {
    if ts == 0 {
        return 0;
    }
    match obs_seq.associated_upper_bound_ts(ts - 1) {
        InfinityIntervalsReturn::Literal(tp) => tp + 1,
        _ => 0,
    }
}

/// The end of a window whose last time point is `tp` itself, with nothing
/// above it in reach (a past pending output): `tp` when it is dated, else the
/// time point before the first one above it with a timestamp. The timestamp
/// of a time point without one is bounded only by the timestamps around it,
/// and one above it can still narrow it while the time point is live.
/// Unknown while no time point above it has a timestamp; any timestamp there
/// is at least the last one known so far, which is the wake value.
pub(crate) fn finish_by_tp(obs_seq: &ObservationSequence, tp: usize) -> Finish {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(t, _) if t == tp => Finish::At(tp),
        // below the history kept: the first time point kept is dated
        InfinityIntervals::Literal(t, _) => Finish::At(t - 1),
        InfinityIntervals::Interval(_, last, _, _) => Finish::At(last),
        InfinityIntervals::InfInterval(_, ts) => Finish::Unknown { wake: ts },
    }
}

/// The start of a window whose first time point is `tp` itself, with nothing
/// below it in reach (a future pending output): `tp` when it is dated, else
/// the time point after the last one dated below it, or 0; for the reason
/// `finish_by_tp` gives.
pub(crate) fn start_by_tp(obs_seq: &ObservationSequence, tp: usize) -> usize {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(t, _) if t == tp => tp,
        // below the history kept
        InfinityIntervals::Literal(..) => 0,
        InfinityIntervals::Interval(first, ..) | InfinityIntervals::InfInterval(first, _) => first,
    }
}

/// A wake no timestamp reaches (`DueIndex` reserves the two highest values): a
/// key filed under it waits until a change of its state files it again.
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

/// Timestamp-history pruning of the future families after a pass: bounded
/// EVENTUALLY, UNTIL and NOT UNTIL with a bounded window or [0,*), and their
/// aggregations. UNTIL and NOT UNTIL [a,*) with a > 0 read a stored beta's
/// timestamp back without bound and keep their history; EVENTUALLY [a,*)
/// prunes below what its open keys read (`reaching_back`).
///
/// The observation sequence can only be cut from below, so this is the
/// fallback of the due windows' interval check: the history goes below the
/// lowest stored window (`DueClean::history_bound`: the window from time
/// point 0 to it is settled and every key's window starts after it, so no
/// stored state reads a date below it, and the dated time point before each
/// window start is kept), less what is still read from above: input at a
/// live time point reads b timestamps back from the first live time point,
/// and so do the release and erosion bounds of the operator's settled
/// regions. A live island at the bottom keeps the history above it; dropping
/// a settled stretch above an island would need the sequence to forget a
/// hole, which it cannot. The cut lies at a dated time point (the sequence
/// cuts only there). Pruned once the bound moved by half a window (bounded)
/// or a stride of time points ([0,*)), as a prune drops the sequence's caches.
/// EVENTUALLY prunes without the stored window starts (`bound_open`).
pub(crate) struct HistoryCut {
    window_end: usize,
    pace: usize,
    pruned_to: Option<usize>,
    /// Every time point below it is gone from the history.
    pub(crate) pruned_below: usize,
}

/// Least advance of the pruned history for [0,*), in time points.
const PRUNE_STRIDE: usize = 64;

impl HistoryCut {
    /// `None` for an [a,*) window with a > 0, which keeps its history.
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
        self.bound_below(unread, cut, obs_seq)
    }

    /// `bound` for a family whose stored state, once its window starts in
    /// the settled stretch from time point 0, reads no timestamp below what
    /// input still to come reads (EVENTUALLY, see `eventually_due`): such a
    /// window start holds nothing back here.
    pub(crate) fn bound_open(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> Option<usize> {
        self.bound_below(usize::MAX, cut, obs_seq)
    }

    /// EVENTUALLY [a,*), a > 0, which has no due windows: a beta still to
    /// come lies at a live time point, whose timestamp is at least that of
    /// the last time point of the settled stretch from time point 0, and it
    /// reads the timestamps of its own time point and around a below it, as
    /// a bounded window reads b below. The keys held read from what
    /// `bound_reading` is told. Pruned once the bound moved by a stride.
    pub(crate) fn reaching_back(a: usize) -> Self {
        Self { window_end: a, pace: 0, pruned_to: None, pruned_below: 0 }
    }

    /// The bound below `unread`, the first time point whose timestamp a key
    /// held still reads, and what input still to come reads, when it moved
    /// (`reaching_back`).
    pub(crate) fn bound_reading(&mut self, unread: usize, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> Option<usize> {
        self.bound_below(unread, cut, obs_seq)
    }

    /// The bound below `unread` and what input still to come reads, when it moved.
    fn bound_below(&mut self, unread: usize, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> Option<usize> {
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

/// Timestamp-history pruning of the past families after a pass: bounded ONCE
/// and the ONCE aggregation, SINCE, NOT SINCE and the SINCE aggregations. The
/// history goes by timestamp below the settled prefix `[0, x]` that every
/// window lies above (`DueClean::history_bound`), less what is still read back
/// from there:
/// - A bounded window reads a window back. Every later reader lies above `x`
///   and carries at least x's timestamp: a stored item's filed window starts
///   above it (a start inside the prefix is filed at the item's first read,
///   `DueClean::filed`), and a live time point (with it every owed hull,
///   erosion anchor and release range) lies above the prefix. None reads
///   further back than a window, and the dated time point before every window
///   start above the prefix stays. One read can go lower: a run in ONCE
///   [a,b] also reads its first beta, which can lie below the key's first
///   read, at or below `x`. That timestamp goes only once it lies more than b
///   below x's, so the beta's window has closed inside the prefix with every
///   position in it taken into the run. The read then finds no timestamp, and
///   the run reads its last beta alone.
/// - [0,*) reads no past timestamp: the history goes up to the settled prefix.
/// - [a,*) with a > 0 reads its betas' timestamps for good and keeps its
///   history.
/// Pruned whenever the bound moved.
pub(crate) struct PastHistoryCut {
    reads: PastReads,
    /// Timestamp bound of the last prune.
    pruned_to: Option<usize>,
}

/// What a past family reads back from the settled prefix (`PastHistoryCut`).
#[derive(Clone, Copy)]
enum PastReads {
    /// A bounded window ending at b.
    Window(usize),
    /// [0,*).
    Unread,
    /// [a,*) with a > 0.
    Kept,
}

impl PastHistoryCut {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        let reads = if !interval.is_infinite() {
            PastReads::Window(interval.get_raw_end())
        } else if interval.get_start() == 0 {
            PastReads::Unread
        } else {
            PastReads::Kept
        };
        Self { reads, pruned_to: None }
    }

    /// After a pass with the settled set `cut`: the timestamp up to which the
    /// history may go (`clean_up_ts`), when it moved.
    pub(crate) fn bound(&mut self, due: &DueClean, cut: &SettledCut, obs_seq: &ObservationSequence) -> Option<usize> {
        let bound = match self.reads {
            PastReads::Window(b) => {
                let x = due.history_bound(cut)?;
                ts_bounds(obs_seq, x).0.checked_sub(b + 1)?
            }
            PastReads::Unread => {
                let x = cut.bound_from(0).checked_sub(1)?;
                ts_bounds(obs_seq, x).0.checked_sub(1)?
            }
            PastReads::Kept => return None,
        };
        if self.pruned_to.is_some_and(|p| bound <= p) {
            return None;
        }
        self.pruned_to = Some(bound);
        Some(bound)
    }
}

pub(crate) struct DueClean {
    index: DueIndex,
    ids: Vec<u32>,
    /// `Some(b)` for a window ending at b; `None` for an unbounded window.
    window_end: Option<usize>,
    /// The operator walks its retained entries at every activation (NOT SINCE
    /// and NOT UNTIL resolve pending betas that way), so dead state costs time
    /// there, not only memory: bounded windows then pace by one timestamp
    /// instead of half a window.
    swept: bool,
    /// Key -> id: a later change of a key's state lowers its window (`lower`).
    /// The key is the index's, shared.
    key_ids: HashMap<Rc<Vec<Constant>>, u32>,
    /// Key id -> the pacing floor of its window: the end of the stretch it
    /// waits for after its last visit (`Finish::At(0)` before the first).
    floor: Vec<Finish>,
    /// Every time point below it was settled on every input, the time
    /// input's included, at the last pass (`filed`).
    settled_to: usize,
}

impl DueClean {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        Self {
            index: DueIndex::new().tracking_starts(),
            ids: Vec::new(),
            window_end: (!interval.is_infinite()).then(|| interval.get_raw_end()),
            swept: false,
            key_ids: HashMap::default(),
            floor: Vec::new(),
            settled_to: 0,
        }
    }

    /// The window a key is filed under, from its due window and the first
    /// time point whose date its state reads (`DueSeq::first_read`): a start
    /// below the settled prefix's end rises to that time point, at most to
    /// the prefix's end. Everything below the raised start is settled for
    /// good on every input, so the window is settled from it exactly when it
    /// is settled from its own start, and nothing below it can still touch
    /// the state; the visit computes the window again anyway. The filed
    /// start also holds the timestamp history back (`history_bound`), and a
    /// run that never breaks keeps its own start at its first position, the
    /// dedup memory of everything it emitted: filed there, it would keep the
    /// history from there on.
    pub(crate) fn filed(&self, window: DueWindow, first_read: Option<usize>) -> DueWindow {
        match first_read {
            Some(read) if window.start < self.settled_to => {
                DueWindow { start: window.start.max(read.min(self.settled_to)), ..window }
            }
            _ => window,
        }
    }

    /// `filed` for the window the key's state gives now.
    fn filed_now<S: DueSeq + ?Sized>(&self, alpha: &mut S, window: Option<DueWindow>) -> Option<DueWindow> {
        let window = window?;
        Some(self.filed(window, alpha.first_read()))
    }

    /// For an operator that walks its retained entries at every activation.
    pub(crate) fn swept(mut self) -> Self {
        self.swept = true;
        self
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.index.register_time(time);
    }

    /// The least wait after a visit, in timestamps: half a window (one for a
    /// swept operator). Bounded windows only.
    fn pace_ts(&self, b: usize) -> usize {
        if self.swept {
            1
        } else {
            ((b + 1) / 2).max(1)
        }
    }

    /// File a new key whose state a visit would remove first has the due
    /// window `window` (`None`: it holds none yet).
    pub(crate) fn file(&mut self, key: Vec<Constant>, window: Option<DueWindow>) {
        let key = Rc::new(key);
        let id = self.index.file_new(Rc::clone(&key), window, window.map_or(0, |w| w.start));
        let i = id as usize;
        if self.floor.len() <= i {
            self.floor.resize(i + 1, Finish::At(0));
        }
        self.floor[i] = Finish::At(0);
        self.key_ids.insert(key, id);
    }

    /// The key's state now includes state whose due window is `window`: an
    /// item arrived out of order, an update moved one ahead of the key's
    /// earliest (development's `lower_to_death`, `alpha_arrived`), or a merge
    /// lowered an item's start. The key's window becomes the lowered one,
    /// still reaching its pacing floor; its end never moves later here.
    pub(crate) fn lower(&mut self, key: &Vec<Constant>, window: DueWindow) {
        let Some(&id) = self.key_ids.get(key) else {
            return;
        };
        self.index.lower(id, window.reaching(self.floor[id as usize]));
    }

    /// An item of the key grew: a merge lowered its start, or a bridging
    /// merge or an extension raised its finish. `window` is the key's due
    /// window computed again from its current state (`DueSeq::due_window`);
    /// the key is filed under it, still reaching its pacing floor. Unlike
    /// `lower` its end may move later, so that the key is not visited before
    /// its grown item can be due.
    pub(crate) fn reset(&mut self, key: &Vec<Constant>, window: DueWindow) {
        let Some(&id) = self.key_ids.get(key) else {
            return;
        };
        self.index.reset(id, window.reaching(self.floor[id as usize]));
    }

    /// A time point was dated with timestamp `ts`: file the keys whose window
    /// end can have become known, with their windows computed again.
    pub(crate) fn dated<S: DueSeq + ?Sized>(
        &mut self,
        ts: usize,
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) {
        let mut ids = std::mem::take(&mut self.ids);
        self.index.wake(ts, &mut ids);
        for id in ids.drain(..) {
            // The visit computes the key's floor and window from its state;
            // the index files the key once the visit is through.
            let mut filing = None;
            states.visit(self.index.key(id), |alpha| {
                let floor = match self.floor[id as usize] {
                    Finish::Unknown { wake } if wake <= ts => finish_by_ts(obs_seq, wake - 1),
                    floor => floor,
                };
                let window = alpha.due_window(obs_seq);
                filing = Some((floor, self.filed_now(alpha, window)));
                true
            });
            let Some((floor, window)) = filing else {
                let key = self.index.release(id);
                self.key_ids.remove(&key);
                continue;
            };
            self.floor[id as usize] = floor;
            self.index.refile(id, window.map(|w| w.reaching(floor)));
        }
        self.ids = ids;
    }

    /// The pacing floor after a visit at `high` for a bounded window: half a
    /// window past `high`'s timestamp. `None` for an unbounded window, whose
    /// floor the index gives (`unbounded_floor`).
    fn bounded_floor(&self, high: usize, obs_seq: &mut ObservationSequence) -> Option<Finish> {
        let b = self.window_end?;
        Some(match obs_seq.new_associated_interval_tp(high) {
            Some((ts, _)) => finish_by_ts(obs_seq, ts + self.pace_ts(b)),
            None => Finish::At(high + 1),
        })
    }

    /// The pacing floor after a visit at `high` for an unbounded window: as
    /// far past `high` as the key has gone unchanged, or one time point when
    /// the visit removed something.
    fn unbounded_floor(&mut self, id: u32, high: usize, removed: bool) -> Finish {
        let pace = if removed {
            self.index.renew(id, high);
            1
        } else {
            self.index.age(id, high).max(1)
        };
        Finish::At(high + pace)
    }

    /// Visit the keys whose window the settled set of the operator's inputs
    /// (`view`) covers: apply the clean-up rule, drop emptied keys (a store
    /// takes them out of its agenda too) and file the survivors under their
    /// next window. Returns the settled set when a pass ran.
    ///
    /// `view` reads the TIME input together with every data input (its type
    /// says so): a time point settled on the data inputs can still get its
    /// timestamp, or still owe its verdict, and the state a window protects is
    /// read then.
    ///
    /// Call it after the operator's own resolution in the activation (the
    /// pending-beta sweeps of NOT SINCE and NOT UNTIL, an aggregation's
    /// release): an item is safe to remove once every pair through it is
    /// decided, and those are decided by having been emitted.
    ///
    /// A due key's window is computed again from its state before the visit:
    /// the window it was filed under only scheduled the visit, and an item
    /// that grew since (a merge lowered its start) can reach a live time
    /// point the filed window does not. Such a key is filed under its current
    /// window instead.
    pub(crate) fn clean<'v, S: DueSeq + ?Sized>(
        &mut self,
        view: &'v TimedView,
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) -> Option<SettledCut<'v>> {
        let cut = self.index.settled(view)?;
        self.settled_to = self.settled_to.max(cut.bound_from(0));
        let mut ids = std::mem::take(&mut self.ids);
        self.index.take_due(&cut, &mut ids);
        for id in ids.drain(..) {
            // The visit runs the clean-up rule on the key's state, and the
            // states drop the key or keep it; the index files a kept key once
            // the visit is through.
            let mut filing = Filing::Release;
            states.visit(self.index.key(id), |alpha| {
                filing = self.visit_due(id, alpha, &cut, obs_seq);
                !matches!(filing, Filing::Release)
            });
            match filing {
                Filing::Release => {
                    let key = self.index.release(id);
                    self.key_ids.remove(&key);
                }
                Filing::Under(window) => self.index.refile(id, window),
                Filing::Paced { window, high, removed, floor } => {
                    let floor = floor.unwrap_or_else(|| self.unbounded_floor(id, high, removed));
                    self.floor[id as usize] = floor;
                    self.index.refile(id, window.map(|w| w.reaching(floor)));
                }
            }
        }
        self.ids = ids;
        Some(cut)
    }

    /// The visit of due key `id`'s state (`clean`): the clean-up rule, or the
    /// window the key's current state gives when it is not settled yet, and
    /// how the index files the key after (`Filing::Release`: it goes).
    fn visit_due<S: DueSeq + ?Sized>(
        &self,
        id: u32,
        alpha: &mut S,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> Filing {
        match self.index.window(id) {
            Some(filed) => match alpha.due_window(obs_seq) {
                Some(now) if !now.settled_in(cut) => {
                    let now = self.filed(now, alpha.first_read());
                    Filing::Under(Some(now.reaching(self.floor[id as usize])))
                }
                now => {
                    // `None`: nothing protected is left, the rule decides
                    let w = now.unwrap_or(filed);
                    let high = cut.bound_from(w.start) - 1;
                    let oldest = alpha.oldest();
                    if alpha.clean_up_at(w.start, high, cut, obs_seq) == CleanUp::CleanUp {
                        return Filing::Release;
                    }
                    let removed = alpha.oldest() != oldest;
                    let floor = self.bounded_floor(high, obs_seq);
                    let window = alpha.due_window(obs_seq);
                    Filing::Paced { window: self.filed_now(alpha, window), high, removed, floor }
                }
            },
            // Filed holding nothing: it goes unless state arrived since.
            None => match alpha.due_window(obs_seq) {
                None => Filing::Release,
                window => Filing::Under(self.filed_now(alpha, window)),
            },
        }
    }

    /// `clean` under the frontiers `fs`, the time input's first, for the
    /// tests, which drive the passes from raw frontiers; whether a pass ran.
    #[cfg(test)]
    pub(crate) fn clean_frontiers<S: DueSeq + ?Sized>(
        &mut self,
        fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) -> bool {
        self.clean(&TimedView::read(fs), states, obs_seq).is_some()
    }

    /// The last time point whose timestamp no stored state needs any more: the
    /// window from time point 0 to it is settled under `cut`, and every key's
    /// due window starts after it. The families prune their timestamp history
    /// below it, less what later input at a live time point can still read.
    /// When the lowest window starts right after it, it is that window's
    /// dated certificate (`start_by_ts`): a prune keeps it, or `start_by_ts`
    /// answers 0 from then on. A key whose state names its first read
    /// (`DueSeq::first_read`) counts from its filed start (`filed`): a start
    /// inside the settled prefix needs no date, as nothing below the prefix's
    /// end can still touch the state, and a start computed over the pruned
    /// history is the first time point kept or 0, both settled from there.
    pub(crate) fn history_bound(&self, cut: &SettledCut) -> Option<usize> {
        let below = match self.index.lowest_start() {
            Some(start) => start.min(cut.bound_from(0)),
            None => cut.bound_from(0),
        };
        below.checked_sub(1)
    }

    /// Number of keys held; equals the operator's key count between passes.
    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }

    /// The window `key` is filed under, for the tests (`None`: none, or the
    /// key is not held).
    #[cfg(test)]
    pub(crate) fn filed_window(&self, key: &Vec<Constant>) -> Option<DueWindow> {
        self.index.window(*self.key_ids.get(key)?)
    }
}

#[cfg(test)]
mod due_clean_tests {
    use super::{
        finish_by_tp, finish_by_ts, start_by_tp, start_by_ts, DueClean, DueSeq, HistoryCut,
        PastHistoryCut,
    };
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open, view_of};
    use crate::operators::data_structures::observation_sequence::{
        InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::progress::settled::SettledCut;
    use crate::state::agenda::AgendaSlot;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TDataTime;
    use std::collections::BTreeSet;
    use timely::progress::Antichain;

    /// A toy sequence over a bounded past window [0, b]: its betas, each read
    /// by the positions dated at most b after it. Not a family's: it only
    /// exercises the shared machinery. Its state is one hop: a beta has
    /// emitted nothing a late beta could derive again (a parked beta), so
    /// nothing below it can touch it and its window starts at its own time
    /// point. A record with an emitted range needs the two-hop start
    /// (`Records`).
    struct Betas {
        b: usize,
        tps: BTreeSet<usize>,
        visits: usize,
    }

    impl Betas {
        fn new(b: usize) -> Box<Self> {
            Box::new(Self { b, tps: BTreeSet::new(), visits: 0 })
        }

        fn window_of(&self, tp: usize, obs: &mut ObservationSequence) -> DueWindow {
            match obs.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(ts) => DueWindow { start: tp, finish: finish_by_ts(obs, ts + self.b) },
                // undated: known once its own date arrives
                _ => DueWindow::unfinished(tp, 0),
            }
        }
    }

    impl DueSeq for Betas {
        fn clean_up_at(
            &mut self,
            from: usize,
            high: usize,
            _cut: &SettledCut,
            obs: &mut ObservationSequence,
        ) -> CleanUp {
            self.visits += 1;
            let dead: Vec<usize> = self
                .tps
                .iter()
                .copied()
                .filter(|&tp| {
                    let w = self.window_of(tp, obs);
                    tp >= from && matches!(w.finish, Finish::At(f) if f <= high)
                })
                .collect();
            for tp in dead {
                self.tps.remove(&tp);
            }
            if self.tps.is_empty() {
                CleanUp::CleanUp
            } else {
                CleanUp::Keep
            }
        }
        fn due_window(&mut self, obs: &mut ObservationSequence) -> Option<DueWindow> {
            let first = *self.tps.first()?;
            Some(self.window_of(first, obs))
        }
        fn oldest(&mut self) -> Option<usize> {
            self.tps.first().copied()
        }
    }
    impl AgendaSlot for Betas {
        fn slot(&self) -> Option<usize> {
            None
        }
    }

    type Store = HashMap<Vec<Constant>, Box<Betas>>;

    /// Store a beta for `key` at `tp`, filing or lowering the key.
    fn beta(due: &mut DueClean, store: &mut Store, obs: &mut ObservationSequence, key: i64, tp: usize, b: usize) {
        let key = vec![Int(key)];
        let seq = store.entry(key.clone()).or_insert_with(|| Betas::new(b));
        let is_new = seq.tps.is_empty();
        seq.tps.insert(tp);
        let window = seq.window_of(tp, obs);
        if is_new {
            due.file(key, Some(window));
        } else {
            due.lower(&key, window);
        }
    }

    fn clean(due: &mut DueClean, store: &mut Store, obs: &mut ObservationSequence, live: &[(usize, usize)]) {
        let f = frontier(live);
        due.clean_frontiers(&[f.borrow()], store, obs);
    }

    /// A new key at every time point, each holding one beta, while time point
    /// 0 stays live in an island throughout: the keys above it leave once
    /// their windows settle, so the store stays bounded however long the
    /// trace. (One-hop betas: an island below a beta holds nothing back. One
    /// below a record with an emitted range does, within two hops: see
    /// `a_live_island_below_holds_back_a_record`.)
    #[test]
    fn keys_above_a_live_island_leave_at_their_windows() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        let mut most = 0;
        for tp in 1..2_000 {
            obs.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
            beta(&mut due, &mut store, &mut obs, tp as i64, tp, b);
            clean(&mut due, &mut store, &mut obs, &[(0, 0), open(tp + 1)]);
            most = most.max(store.len());
        }
        // alive while b + 1 time points can read them
        assert!(most <= b + 2, "store reached {most} keys");
        // the island's own key stays while it is live
        beta(&mut due, &mut store, &mut obs, -1, 0, b);
        clean(&mut due, &mut store, &mut obs, &[(0, 0), open(3_000)]);
        assert!(store.contains_key(&vec![Int(-1)]));
        clean(&mut due, &mut store, &mut obs, &[open(3_000)]);
        assert!(store.is_empty());
    }

    /// An older beta arriving out of order is read by fewer positions: the
    /// key moves to its window and is visited when that settles, long before
    /// the key's first beta would have made it due; after a visit the window
    /// still reaches the pacing floor.
    #[test]
    fn an_older_beta_lowers_its_key() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        for tp in 0..=60 {
            obs.insert(tp, tp);
        }
        let tps = |store: &Store| store.get(&vec![Int(1)]).map(|s| s.tps.iter().copied().collect::<Vec<_>>());
        beta(&mut due, &mut store, &mut obs, 1, 25, b);
        beta(&mut due, &mut store, &mut obs, 1, 5, b);
        // the beta at 5 is read up to 15
        clean(&mut due, &mut store, &mut obs, &[open(16)]);
        assert_eq!(tps(&store), Some(vec![25]));
        // read up to 18, but the visit at 15 paced the key to 20
        beta(&mut due, &mut store, &mut obs, 1, 8, b);
        clean(&mut due, &mut store, &mut obs, &[open(20)]);
        assert_eq!(tps(&store), Some(vec![8, 25]));
        clean(&mut due, &mut store, &mut obs, &[open(21)]);
        assert_eq!(tps(&store), Some(vec![25]));
        // and the key goes with its last beta, read up to 35
        clean(&mut due, &mut store, &mut obs, &[open(35)]);
        assert_eq!(tps(&store), Some(vec![25]));
        clean(&mut due, &mut store, &mut obs, &[open(36)]);
        assert!(store.is_empty());
    }

    /// A beta's window ends before the first time point whose timestamp lies
    /// past its reach, unknown until one has. The key waits for that
    /// timestamp, however much of what has a timestamp is settled, and falls
    /// due once the window is known and settled.
    #[test]
    fn an_unknown_window_end_waits_for_its_date() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        // ts = 100 + 2 * tp
        for tp in 0..=5 {
            obs.insert(tp, 100 + 2 * tp);
        }
        beta(&mut due, &mut store, &mut obs, 1, 2, b);
        // read up to ts 114 = tp 7; nothing dated past it yet
        clean(&mut due, &mut store, &mut obs, &[open(6)]);
        assert_eq!(store.len(), 1);
        for tp in 6..=7 {
            obs.insert(tp, 100 + 2 * tp);
        }
        due.dated(114, &mut store, &mut obs);
        clean(&mut due, &mut store, &mut obs, &[open(8)]);
        assert_eq!(store.len(), 1, "tp 8 may still carry ts 114");
        obs.insert(8, 116);
        due.dated(116, &mut store, &mut obs);
        clean(&mut due, &mut store, &mut obs, &[open(8)]);
        assert!(store.is_empty());
    }

    /// A key whose betas die one after the other is visited about once per
    /// half window, not at every settled time point.
    #[test]
    fn bounded_visits_are_paced_by_half_a_window() {
        let b = 20;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        for tp in 0..400 {
            obs.insert(tp, tp);
            beta(&mut due, &mut store, &mut obs, 1, tp, b);
            clean(&mut due, &mut store, &mut obs, &[open(tp + 1)]);
        }
        let seq = &store[&vec![Int(1)]];
        // 380 time points past the first death, a visit per 10 of them
        assert!(seq.visits <= 40, "{} visits", seq.visits);
        // dead betas linger at most a pace past their window
        assert!(seq.tps.len() <= b + 1 + 10 + 1, "{} betas kept", seq.tps.len());
        let swept_due = DueClean::new(TimeInterval::new(0, TS::new(b))).swept();
        assert_eq!(swept_due.pace_ts(b), 1);
    }

    /// Unbounded window: a key whose state keeps living waits twice as long
    /// after each fruitless visit.
    #[test]
    fn an_unbounded_living_key_waits_twice_as_long() {
        struct Living {
            visits: Vec<usize>,
        }
        impl DueSeq for Living {
            fn clean_up_at(&mut self, _: usize, high: usize, _: &SettledCut, _: &mut ObservationSequence) -> CleanUp {
                self.visits.push(high);
                CleanUp::Keep
            }
            fn due_window(&mut self, _: &mut ObservationSequence) -> Option<DueWindow> {
                Some(DueWindow::new(0, 0))
            }
            fn oldest(&mut self) -> Option<usize> {
                Some(0)
            }
        }
        impl AgendaSlot for Living {
            fn slot(&self) -> Option<usize> {
                None
            }
        }
        let mut due = DueClean::new(TimeInterval::new(0, TS::INFINITY));
        let mut store: HashMap<Vec<Constant>, Box<Living>> = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        store.insert(vec![Int(1)], Box::new(Living { visits: Vec::new() }));
        due.file(vec![Int(1)], Some(DueWindow::new(0, 0)));
        for tail in 1..=200 {
            let f = frontier(&[open(tail)]);
            due.clean_frontiers(&[f.borrow()], &mut store, &mut obs);
        }
        let visits = &store[&vec![Int(1)]].visits;
        assert_eq!(visits, &vec![0, 1, 2, 4, 8, 16, 32, 64, 128]);
    }

    /// The history goes up to a window from 0 that is settled and below every
    /// stored window; a live island at its start keeps it all.
    #[test]
    fn the_history_bound_is_settled_and_unread() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        for tp in 0..=100 {
            obs.insert(tp, tp);
        }
        beta(&mut due, &mut store, &mut obs, 1, 40, b);
        beta(&mut due, &mut store, &mut obs, 2, 70, b);
        assert_eq!(due.history_bound(&view_of(&[open(30)]).cut(0)), Some(29));
        assert_eq!(due.history_bound(&view_of(&[open(90)]).cut(0)), Some(39));
        assert_eq!(due.history_bound(&view_of(&[(0, 0), open(90)]).cut(0)), None);
        // the key at 40 goes; the bound moves to the next stored window
        clean(&mut due, &mut store, &mut obs, &[open(60)]);
        assert_eq!(store.len(), 1);
        assert_eq!(due.history_bound(&view_of(&[open(90)]).cut(0)), Some(69));
    }

    /// A start inside the settled prefix of the last pass is filed at the
    /// key's first read, at most at the prefix's end, and never lower than
    /// computed; a start above the prefix, or one of a key that names no
    /// first read, is filed as computed.
    #[test]
    fn a_start_inside_the_settled_prefix_is_filed_at_the_first_read() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        let window = |start| DueWindow { start, finish: Finish::At(200) };
        // nothing settled yet
        assert_eq!(due.filed(window(5), Some(20)).start, 5);
        clean(&mut due, &mut store, &mut obs, &[open(50)]);
        assert_eq!(due.filed(window(5), Some(20)).start, 20);
        assert_eq!(due.filed(window(5), Some(80)).start, 50);
        assert_eq!(due.filed(window(30), Some(10)).start, 30);
        assert_eq!(due.filed(window(5), None).start, 5);
        assert_eq!(due.filed(window(60), Some(80)).start, 60);
        // an island above the prefix ends it; the next pass moves it on
        clean(&mut due, &mut store, &mut obs, &[(55, 55), open(70)]);
        assert_eq!(due.filed(window(5), Some(80)).start, 55);
        assert_eq!(due.filed(window(60), Some(80)).start, 60);
        clean(&mut due, &mut store, &mut obs, &[open(70)]);
        assert_eq!(due.filed(window(5), Some(80)).start, 70);
        assert_eq!(due.filed(window(60), Some(80)).start, 70);
    }

    /// Window ends and starts by timestamp, on a dated sequence with an equal
    /// run, a gap and a sentinel, and on the tp = ts sequence; and by time
    /// point, where an undated one reaches to the dates around it.
    #[test]
    fn windows_by_timestamp() {
        let mut obs = ObservationSequence::init();
        // tp: 0 1 2 3 4 5 (6 undated) 7
        // ts: 10 12 12 12 15 20 (?) 30
        for (tp, ts) in [(0, 10), (1, 12), (2, 12), (3, 12), (4, 15), (5, 20), (7, 30)] {
            obs.insert(tp, ts);
        }
        // the last time point at most 12 is 3
        assert_eq!(finish_by_ts(&mut obs, 12), Finish::At(3));
        assert_eq!(finish_by_ts(&mut obs, 11), Finish::At(0));
        // 6 may carry anything in [20, 30]
        assert_eq!(finish_by_ts(&mut obs, 25), Finish::At(6));
        assert_eq!(finish_by_ts(&mut obs, 20), Finish::At(6));
        assert_eq!(finish_by_ts(&mut obs, 30), Finish::Unknown { wake: 31 });
        // the first time point at least 12 is 1
        assert_eq!(start_by_ts(&mut obs, 12), 1);
        assert_eq!(start_by_ts(&mut obs, 13), 4);
        assert_eq!(start_by_ts(&mut obs, 25), 6);
        assert_eq!(start_by_ts(&mut obs, 5), 0);
        // by time point: 6 reaches to the dates of 5 and 7
        assert_eq!(finish_by_tp(&obs, 6), Finish::At(6));
        assert_eq!(start_by_tp(&obs, 6), 6);
        assert_eq!(finish_by_tp(&obs, 3), Finish::At(3));
        assert_eq!(start_by_tp(&obs, 3), 3);
        // 9 waits for any date above 7's
        assert_eq!(finish_by_tp(&obs, 9), Finish::Unknown { wake: 30 });
        assert_eq!(start_by_tp(&obs, 9), 8);
        let mut id = ObservationSequence::init_identity();
        id.insert(40, 40);
        assert_eq!(finish_by_ts(&mut id, 17), Finish::At(17));
        assert_eq!(start_by_ts(&mut id, 17), 17);
        assert_eq!(finish_by_tp(&id, 17), Finish::At(17));
        assert_eq!(start_by_tp(&id, 17), 17);
    }

    /// Window ends and starts come from time points with timestamps only. On
    /// random sequences under the timestamp contract, their timestamps given
    /// out of order: a settled stretch from 0 whose time points all have
    /// their timestamps, then live time points of which some have none yet
    /// (their facts came first, a trailing stretch). Each end and start is
    /// the one read off the timestamps alone, and with the history pruned
    /// inside the settled stretch never narrower; their certificates have
    /// timestamps.
    #[test]
    fn certificates_are_dated_time_points() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n) as usize
        };
        for round in 0..400 {
            let n = 1 + next(30);
            let mut ts = next(4);
            // 0..settled are settled, so they have their timestamps
            let settled = next(n as u64 + 1);
            let mut dates = Vec::new();
            for tp in 0..n {
                ts += next(3);
                dates.push((tp < settled || next(10) < 6).then_some(ts));
            }
            let mut order: Vec<usize> = (0..n).collect();
            for i in (1..n).rev() {
                order.swap(i, next(i as u64 + 1));
            }
            let mut obs = ObservationSequence::init();
            for &tp in &order {
                if let Some(t) = dates[tp] {
                    obs.insert(tp, t);
                }
            }
            let date = |tp: usize| dates.get(tp).copied().flatten();
            let first_past = |x: usize| (0..n).find(|&tp| date(tp).is_some_and(|t| t > x));
            let last_before = |x: usize| (0..n).rev().find(|&tp| date(tp).is_some_and(|t| t < x));
            let dated_above = |tp: usize| (tp + 1..n).find(|&d| date(d).is_some());
            let dated_below = |tp: usize| (0..tp.min(n)).rev().find(|&d| date(d).is_some());
            let last_ts = (0..n).rev().find_map(date).unwrap_or(0);
            let want_finish = |x: usize| first_past(x).map_or(Finish::Unknown { wake: x + 1 }, |d| Finish::At(d.saturating_sub(1)));
            let want_start = |x: usize| if x == 0 { 0 } else { last_before(x).map_or(0, |d| d + 1) };
            let want_finish_tp = |tp: usize| match (date(tp), dated_above(tp)) {
                (Some(_), _) => Finish::At(tp),
                (None, Some(d)) => Finish::At(d - 1),
                (None, None) => Finish::Unknown { wake: last_ts },
            };
            let want_start_tp = |tp: usize| match date(tp) {
                Some(_) => tp,
                None => dated_below(tp).map_or(0, |d| d + 1),
            };
            for x in 0..=ts + 3 {
                assert_eq!(finish_by_ts(&mut obs, x), want_finish(x), "round {round}: finish_by_ts({x}) on {dates:?}");
                // Exact: the upper bound of a timestamp is the greatest time
                // point delivered at or below it, past every time point still
                // without one ([2, 3, 3, 3, 3, _, 3, _, 5]: the last time
                // point dated at most 3 is 6, so a window back to 4 starts
                // at 7).
                let s = start_by_ts(&mut obs, x);
                assert_eq!(s, want_start(x), "round {round}: start_by_ts({x}) on {dates:?}");
                assert!(s == 0 || date(s - 1).is_some_and(|t| t < x), "round {round}: {s} - 1 certifies nothing");
            }
            for tp in 0..n + 3 {
                assert_eq!(finish_by_tp(&obs, tp), want_finish_tp(tp), "round {round}: finish_by_tp({tp}) on {dates:?}");
                assert_eq!(start_by_tp(&obs, tp), want_start_tp(tp), "round {round}: start_by_tp({tp}) on {dates:?}");
            }
            // prune below a time point with a timestamp no higher than the end
            // of the settled stretch: only time points with a timestamp go
            let Some(k) = (0..=settled.min(n - 1)).filter(|&tp| date(tp).is_some()).nth(next(3)) else {
                continue;
            };
            obs.clean_up_tp(k);
            for x in 0..=ts + 3 {
                match (finish_by_ts(&mut obs, x), want_finish(x)) {
                    (Finish::At(f), Finish::At(w)) => {
                        assert!(f >= w, "round {round}: pruned at {k}, finish_by_ts({x}) = {f} < {w}");
                        assert!(date(f + 1).is_some_and(|t| t > x) || f == 0, "round {round}: pruned at {k}, {f} + 1 certifies nothing");
                    }
                    (Finish::Unknown { .. }, Finish::Unknown { .. }) => {}
                    (got, want) => panic!("round {round}: pruned at {k}, finish_by_ts({x}) = {got:?}, want {want:?}"),
                }
                let s = start_by_ts(&mut obs, x);
                assert!(s <= want_start(x), "round {round}: pruned at {k}, start_by_ts({x}) = {s}");
                assert!(s == 0 || date(s - 1).is_some_and(|t| t < x), "round {round}: pruned at {k}, {s} - 1 certifies nothing");
            }
            for tp in 0..n + 3 {
                match (finish_by_tp(&obs, tp), want_finish_tp(tp)) {
                    (Finish::At(f), Finish::At(w)) => assert!(f >= w && (f == tp || date(f + 1).is_some())),
                    (Finish::Unknown { .. }, Finish::Unknown { .. }) => {}
                    (got, want) => panic!("round {round}: pruned at {k}, finish_by_tp({tp}) = {got:?}, want {want:?}"),
                }
                let s = start_by_tp(&obs, tp);
                assert!(s <= want_start_tp(tp) && (s == 0 || s == tp || date(s - 1).is_some()));
            }
        }
    }

    /// The tp = ts sequence gives every time point its timestamp by the
    /// promise, whether a line gave one or not: the operators evaluate in
    /// that time model, so it certifies their windows. A store fed the same
    /// input sees a time point no line has given a timestamp yet without one:
    /// inside windows that can reach it, never their certificate.
    #[test]
    fn the_identity_dates_by_its_promise() {
        let mut id = ObservationSequence::init_identity();
        let mut store = ObservationSequence::init();
        // no line has given 7 its timestamp yet: 7 is live
        for tp in (0..=10).filter(|&tp| tp != 7) {
            id.insert(tp, tp);
            store.insert(tp, tp);
        }
        assert_eq!(finish_by_ts(&mut id, 6), Finish::At(6));
        assert_eq!(start_by_ts(&mut id, 8), 8);
        assert_eq!(finish_by_tp(&id, 7), Finish::At(7));
        assert_eq!(start_by_tp(&id, 7), 7);
        // 7 can carry 6..=8
        assert_eq!(finish_by_ts(&mut store, 6), Finish::At(7));
        assert_eq!(start_by_ts(&mut store, 8), 7);
        assert_eq!(finish_by_ts(&mut store, 7), Finish::At(7));
        assert_eq!(start_by_ts(&mut store, 7), 7);
        assert_eq!(finish_by_tp(&store, 7), Finish::At(7));
        assert_eq!(start_by_tp(&store, 7), 7);
    }

    /// Live time points without a timestamp (6 to 20, their facts came
    /// first): a window reaching into them has no end until a time point
    /// above has a timestamp, and then holds them until they settle, each
    /// with its own. A pending output at a time point without a timestamp
    /// ends only where a timestamp above fixes its own (ONCE [0,10]: the
    /// timestamp of 21 pins 20 at 19, and the beta at 9 counts there).
    #[test]
    fn live_time_points_without_timestamps_leave_the_end_open() {
        let b = 10;
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=5 {
            obs.insert(tp, 100 + tp);
        }
        beta(&mut due, &mut store, &mut obs, 1, 5, b);
        // 6..=20 live, without timestamps
        clean(&mut due, &mut store, &mut obs, &[open(6)]);
        assert_eq!(store.len(), 1);
        assert_eq!(finish_by_ts(&mut obs, 115), Finish::Unknown { wake: 116 });
        obs.insert(21, 130);
        due.dated(130, &mut store, &mut obs);
        assert_eq!(finish_by_ts(&mut obs, 115), Finish::At(20));
        clean(&mut due, &mut store, &mut obs, &[open(6)]);
        assert_eq!(store.len(), 1, "6 to 20 are live in the window");
        for tp in 6..=20 {
            obs.insert(tp, 100 + tp);
            due.dated(100 + tp, &mut store, &mut obs);
        }
        clean(&mut due, &mut store, &mut obs, &[open(22)]);
        assert!(store.is_empty());

        let mut obs = ObservationSequence::init();
        obs.insert(9, 9);
        obs.insert(19, 19);
        assert_eq!(finish_by_tp(&obs, 19), Finish::At(19));
        assert_eq!(finish_by_tp(&obs, 20), Finish::Unknown { wake: 19 });
        obs.insert(21, 19);
        assert_eq!(finish_by_tp(&obs, 20), Finish::At(20));
        assert_eq!(obs.new_associated_interval_tp(20), Some((19, 19)));
    }

    /// A time point the data input has settled and the time input has not
    /// can still be dated or owe its verdict: the key waits for both, given
    /// apart or together.
    #[test]
    fn the_time_input_is_part_of_the_settled_set() {
        let b = 5;
        for apart in [true, false] {
            let mut due = DueClean::new(TimeInterval::new(0, TS::new(b)));
            let mut store: Store = HashMap::default();
            let mut obs = ObservationSequence::init_identity();
            beta(&mut due, &mut store, &mut obs, 1, 10, b);
            let data = frontier(&[open(50)]);
            let mut pass = |store: &mut Store, time: Antichain<TDataTime>| {
                if apart {
                    due.clean_frontiers(&[time.borrow(), data.borrow()], store, &mut obs)
                } else {
                    due.clean_frontiers(&[data.borrow(), time.borrow()], store, &mut obs)
                }
            };
            pass(&mut store, frontier(&[(12, 12), open(50)]));
            assert_eq!(store.len(), 1, "apart {apart}");
            pass(&mut store, frontier(&[open(50)]));
            assert!(store.is_empty(), "apart {apart}");
        }
    }

    /// A toy past ONCE [0, b] over one key that keeps what it emitted: runs
    /// of merged betas, each with its lowest and highest witness and the time
    /// points it emitted, the dedup memory of its outputs. A beta at j emits
    /// the time points from j to the last one in its reach that no run has
    /// emitted, and merges with every run whose outputs it meets. A run's
    /// window ends where no output of its highest witness can lie, and starts
    /// two hops down, at the first time point that can carry lo(lowest) - b:
    /// a late beta there emits outputs of the run again. `two_hop: false`
    /// starts it at the lowest witness instead, as for a one-hop beta.
    struct Records {
        b: usize,
        two_hop: bool,
        runs: Vec<Run>,
    }

    #[derive(Clone, Copy, Debug)]
    struct Run {
        lowest: usize,
        highest: usize,
        emitted: (usize, usize),
    }

    impl Records {
        fn window_of(&self, run: &Run, obs: &mut ObservationSequence) -> DueWindow {
            let (lo, _) = obs.new_associated_interval_tp(run.lowest).expect("toy: dated");
            let (_, hi) = obs.new_associated_interval_tp(run.highest).expect("toy: dated");
            let start = if self.two_hop { start_by_ts(obs, lo.saturating_sub(self.b)) } else { run.lowest };
            DueWindow { start, finish: finish_by_ts(obs, hi + self.b) }
        }

        /// A beta at `tp`: the time points it emits, and whether it merged.
        fn beta(&mut self, tp: usize, obs: &mut ObservationSequence) -> (Vec<usize>, bool) {
            let (ts, _) = obs.new_associated_interval_tp(tp).expect("toy: dated");
            let Finish::At(last) = finish_by_ts(obs, ts + self.b) else {
                panic!("toy: reach unknown");
            };
            let emitted = (tp..=last)
                .filter(|&i| !self.runs.iter().any(|r| r.emitted.0 <= i && i <= r.emitted.1))
                .collect();
            let mut run = Run { lowest: tp, highest: tp, emitted: (tp, last) };
            let mut merged = false;
            self.runs.retain(|r| {
                let meets = r.emitted.0 <= run.emitted.1 + 1 && run.emitted.0 <= r.emitted.1 + 1;
                if meets {
                    run = Run {
                        lowest: run.lowest.min(r.lowest),
                        highest: run.highest.max(r.highest),
                        emitted: (run.emitted.0.min(r.emitted.0), run.emitted.1.max(r.emitted.1)),
                    };
                    merged = true;
                }
                !meets
            });
            self.runs.push(run);
            self.runs.sort_by_key(|r| r.emitted.0);
            (emitted, merged)
        }
    }

    impl DueSeq for Records {
        fn clean_up_at(&mut self, _: usize, _: usize, cut: &SettledCut, obs: &mut ObservationSequence) -> CleanUp {
            // every run against its own window, from its current state
            let runs = std::mem::take(&mut self.runs);
            self.runs = runs.into_iter().filter(|r| !self.window_of(r, obs).settled_in(cut)).collect();
            if self.runs.is_empty() {
                CleanUp::CleanUp
            } else {
                CleanUp::Keep
            }
        }
        fn due_window(&mut self, obs: &mut ObservationSequence) -> Option<DueWindow> {
            let runs = self.runs.clone();
            runs.iter().map(|r| self.window_of(r, obs)).reduce(DueWindow::lowered)
        }
        fn oldest(&mut self) -> Option<usize> {
            self.runs.first().map(|r| r.lowest)
        }
    }
    impl AgendaSlot for Records {
        fn slot(&self) -> Option<usize> {
            None
        }
    }

    /// ONCE [0, b] over `Records` on the tp = ts sequence, with the (key,
    /// time point) pairs it emitted. `refile: false` leaves the key of a run
    /// that grew filed where it was.
    struct Once {
        b: usize,
        two_hop: bool,
        refile: bool,
        due: DueClean,
        store: HashMap<Vec<Constant>, Box<Records>>,
        obs: ObservationSequence,
        out: Vec<(i64, usize)>,
    }

    impl Once {
        fn new(b: usize, two_hop: bool, refile: bool) -> Self {
            Self {
                b,
                two_hop,
                refile,
                due: DueClean::new(TimeInterval::new(0, TS::new(b))),
                store: HashMap::default(),
                obs: ObservationSequence::init_identity(),
                out: Vec::new(),
            }
        }

        fn beta(&mut self, k: i64, tp: usize) {
            let key = vec![Int(k)];
            let (b, two_hop) = (self.b, self.two_hop);
            let records = self.store.entry(key.clone()).or_insert_with(|| Box::new(Records { b, two_hop, runs: Vec::new() }));
            let new = records.runs.is_empty();
            let (emitted, merged) = records.beta(tp, &mut self.obs);
            self.out.extend(emitted.into_iter().map(|i: usize| (k, i)));
            let window = records.due_window(&mut self.obs);
            match (new, merged) {
                (true, _) => self.due.file(key, window),
                (false, true) if self.refile => self.due.reset(&key, window.unwrap()),
                (false, true) => {}
                (false, false) => self.due.lower(&key, window.unwrap()),
            }
        }

        fn clean(&mut self, live: &[(usize, usize)]) {
            let f = frontier(live);
            self.due.clean_frontiers(&[f.borrow()], &mut self.store, &mut self.obs);
        }

        fn held(&self, k: i64) -> bool {
            self.store.contains_key(&vec![Int(k)])
        }

        /// The time points of key 1 emitted more than once.
        fn twice(&self) -> Vec<usize> {
            let mut seen = BTreeSet::new();
            let mut twice: Vec<usize> =
                self.out.iter().filter(|o| o.0 == 1 && !seen.insert(o.1)).map(|o| o.1).collect();
            twice.sort();
            twice
        }
    }

    /// A record that emitted outputs is held back by a live island below it,
    /// inside its two-hop window: the beta at 25 emitted 25..=35, and a late
    /// beta at 18 reaches 28. Settled from 19 up, the record stays while 18
    /// is live, and the late beta emits only 18..=24. With the one-hop start
    /// the record goes, and 25..=28 come twice.
    #[test]
    fn a_live_island_below_holds_back_a_record() {
        let run = |two_hop: bool| {
            let mut op = Once::new(10, two_hop, true);
            op.beta(1, 25);
            op.clean(&[(18, 18), open(100)]);
            let held = op.held(1);
            op.beta(1, 18);
            op.clean(&[open(100)]);
            (held, op.twice(), op.held(1), op.out.len())
        };
        let (held, twice, left, n) = run(true);
        assert!(held);
        assert!(twice.is_empty(), "twice {twice:?}");
        assert_eq!(n, 18);
        assert!(!left);
        let (held, twice, _, _) = run(false);
        assert!(!held);
        assert_eq!(twice, vec![25, 26, 27, 28]);
    }

    /// Records whose two-hop windows lie above a live island leave at their
    /// windows while the island (time point 0) stays: the store stays
    /// bounded, holding only the records within two hops of the island. The
    /// late betas the island finally brings emit what a store that never
    /// forgets emits, each pair once.
    #[test]
    fn records_above_a_live_island_leave_at_their_windows() {
        let b = 10;
        let mut op = Once::new(b, true, true);
        let mut never = Once::new(b, true, true);
        let mut most = 0;
        for tp in 1..2_000 {
            // three betas a key, then never again
            for o in [&mut op, &mut never] {
                o.beta((tp / 3) as i64, tp);
            }
            op.clean(&[(0, 0), open(tp + 1)]);
            assert_eq!(op.due.len(), op.store.len());
            most = most.max(op.store.len());
        }
        // within reach of the island: the keys up to 10 / 3
        assert!(most <= (2 * b + 2) / 3 + 2, "store reached {most} keys");
        assert!((0..=3).all(|k| op.held(k)));
        assert!(!op.held(4));
        for k in [0, 1, 3, 5, 600] {
            for o in [&mut op, &mut never] {
                o.beta(k, 0);
            }
        }
        op.clean(&[open(2_000)]);
        let set = |o: &Once| o.out.iter().copied().collect::<BTreeSet<_>>();
        assert_eq!(set(&op), set(&never));
        assert_eq!(op.out.len(), set(&op).len(), "a pair emitted twice");
    }

    /// A record's window grows with it. The record at 30 emitted 30..=40, its
    /// window starts at 20; a late beta at 25 merges into it and emits
    /// 25..=29, and the window starts at 15. With 18 live, the record stays
    /// whether its key is refiled or left under the old window (the visit
    /// computes the window again), and a late beta at 18 emits only 18..=24.
    #[test]
    fn a_grown_record_moves_its_window() {
        for refile in [true, false] {
            let mut op = Once::new(10, true, refile);
            op.beta(1, 30);
            op.beta(1, 25);
            op.clean(&[(18, 18), open(100)]);
            assert!(op.held(1), "refile {refile}");
            op.beta(1, 18);
            assert!(op.twice().is_empty(), "refile {refile}: twice {:?}", op.twice());
            assert_eq!(op.out.len(), 23, "refile {refile}");
            op.clean(&[open(100)]);
            assert!(!op.held(1), "refile {refile}");
        }
    }

    /// A key whose state grew since it was filed is not visited at the window
    /// it was filed under: the visit computes the window again, and files the
    /// key under it while it is live. (The rule here removes whatever it is
    /// called on.)
    #[test]
    fn a_visit_trusts_no_filed_window() {
        struct Grown {
            window: DueWindow,
            visits: usize,
        }
        impl DueSeq for Grown {
            fn clean_up_at(&mut self, _: usize, _: usize, _: &SettledCut, _: &mut ObservationSequence) -> CleanUp {
                self.visits += 1;
                CleanUp::CleanUp
            }
            fn due_window(&mut self, _: &mut ObservationSequence) -> Option<DueWindow> {
                Some(self.window)
            }
            fn oldest(&mut self) -> Option<usize> {
                Some(self.window.start)
            }
        }
        impl AgendaSlot for Grown {
            fn slot(&self) -> Option<usize> {
                None
            }
        }
        let mut due = DueClean::new(TimeInterval::new(0, TS::new(10)));
        let mut store: HashMap<Vec<Constant>, Box<Grown>> = HashMap::default();
        let mut obs = ObservationSequence::init_identity();
        let key = vec![Int(1)];
        store.insert(key.clone(), Box::new(Grown { window: DueWindow::new(20, 40), visits: 0 }));
        due.file(key.clone(), Some(DueWindow::new(20, 40)));
        store.get_mut(&key).unwrap().window = DueWindow::new(15, 40);
        let f = frontier(&[(18, 18), open(100)]);
        due.clean_frontiers(&[f.borrow()], &mut store, &mut obs);
        assert_eq!(store[&key].visits, 0);
        assert_eq!(due.len(), 1);
        let f = frontier(&[open(100)]);
        due.clean_frontiers(&[f.borrow()], &mut store, &mut obs);
        assert!(store.is_empty());
        assert_eq!(due.len(), 0);
    }

    /// The future families' history cut lies at a time point with a
    /// timestamp, b back from the end of the settled stretch from time point
    /// 0: a live stretch without timestamps (40 to 49, their facts came
    /// first) ends that stretch at 39, below the window that a beta at 45
    /// starts inside it, so the history keeps what input still to come
    /// reads, from 28 up, and the sequence keeps 28. [0,*) is pruned by a
    /// stride of time points, [a,*) not at all.
    #[test]
    fn the_history_cut_lies_at_a_dated_time_point() {
        let b = 10;
        let interval = TimeInterval::new(0, TS::new(b));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        // ts = tp, but 40..=49 have no timestamp yet: they are live, their
        // facts came first
        for tp in (0..40).chain(50..=200) {
            obs.insert(tp, tp);
        }
        beta(&mut due, &mut store, &mut obs, 1, 45, b);
        let mut history = HistoryCut::new(interval).unwrap();
        // 39 ends the settled stretch: input still to come reads from ts 29
        assert_eq!(history.bound(&due, &view_of(&[(40, 49), open(151)]).cut(0), &mut obs), Some(28));
        obs.clean_up_tp(28);
        assert!(matches!(obs.interval_at(0), InfinityIntervals::Literal(28, 28)));
        assert_eq!(start_by_ts(&mut obs, 40), 40);
        assert_eq!(history.pruned_below, 28);
        // [0,*): b = 0, a stride of 64 time points between prunes
        let due = DueClean::new(TimeInterval::new(0, TS::INFINITY));
        let mut history = HistoryCut::new(TimeInterval::new(0, TS::INFINITY)).unwrap();
        let mut obs = ObservationSequence::init();
        for tp in 0..=200 {
            obs.insert(tp, tp);
        }
        assert_eq!(history.bound(&due, &view_of(&[open(101)]).cut(0), &mut obs), Some(99));
        assert_eq!(history.bound(&due, &view_of(&[open(151)]).cut(0), &mut obs), None);
        assert_eq!(history.bound(&due, &view_of(&[open(171)]).cut(0), &mut obs), Some(169));
        // a live island at 0 holds it all
        let mut history = HistoryCut::new(TimeInterval::new(0, TS::INFINITY)).unwrap();
        assert_eq!(history.bound(&due, &view_of(&[(0, 0), open(171)]).cut(0), &mut obs), None);
        assert!(HistoryCut::new(TimeInterval::new(2, TS::INFINITY)).is_none());
    }

    /// The past families' history cut, by timestamp: a bounded window goes
    /// below the lowest stored window less a window, and only when that bound
    /// moved; [0,*) up to the settled prefix; [a,*) never; a live island at
    /// time point 0 holds it all.
    #[test]
    fn the_past_history_cut_reads_a_window_back() {
        let b = 10;
        let interval = TimeInterval::new(0, TS::new(b));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        // ts = 100 + tp
        for tp in 0..=200 {
            obs.insert(tp, 100 + tp);
        }
        beta(&mut due, &mut store, &mut obs, 1, 60, b);
        let mut history = PastHistoryCut::new(interval);
        // the window from 60 holds it: 59 carries ts 159, less b + 1
        assert_eq!(history.bound(&due, &view_of(&[open(151)]).cut(0), &obs), Some(148));
        assert_eq!(history.bound(&due, &view_of(&[open(171)]).cut(0), &obs), None);
        // with no stored window, the settled prefix up to 170 bounds it
        let due = DueClean::new(interval);
        assert_eq!(history.bound(&due, &view_of(&[open(171)]).cut(0), &obs), Some(259));
        let mut history = PastHistoryCut::new(interval);
        assert_eq!(history.bound(&due, &view_of(&[(0, 0), open(171)]).cut(0), &obs), None);
        // [0,*) reads no past timestamp, [a,*) keeps it all
        let mut history = PastHistoryCut::new(TimeInterval::new(0, TS::INFINITY));
        assert_eq!(history.bound(&due, &view_of(&[open(171)]).cut(0), &obs), Some(269));
        let mut history = PastHistoryCut::new(TimeInterval::new(2, TS::INFINITY));
        assert_eq!(history.bound(&due, &view_of(&[open(171)]).cut(0), &obs), None);
    }
}
