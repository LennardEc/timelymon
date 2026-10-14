//! Due windows of SINCE, NOT SINCE and the SINCE aggregations, on the shared
//! `DueClean` core.
//!
//! A key is filed under the due window of the state a visit can remove first:
//! the time points, below and above that state, that can still read it or
//! change it. Each item's window is closed on both sides by a dated time point
//! out of its reach, with b the end of the temporal window and lo/hi the bounds
//! of a time point's timestamp:
//! - A run (a stored beta record) with lowest output l_out and last witness h:
//!   from the first time point that can carry `lo(l_out) - b` up to the last
//!   one that can carry `hi(h) + b`. The start is two hops down, to the run's
//!   lowest output and from there to that output's lowest witness: a late beta
//!   in an island there derives the run's outputs again, and with the run
//!   gone it would emit them twice. Above the end no time point reads the
//!   run, and no time point dated past it can be among its outputs.
//! - A parked beta at j has emitted nothing: from j up to the last time point
//!   that can carry `hi(j) + b`.
//! - An alpha (a SINCE run element, a NOT SINCE alpha) at k is read by every
//!   beta below it within reach: its window starts at the first time point
//!   that can carry `lo(k) - b`.
//! - A breaker raises a start: a hole (SINCE) or an alpha (NOT SINCE) between
//!   a beta below and the item ends that beta's run before the item. A run's
//!   window starts no lower than the last breaker at or below its lowest
//!   output, an alpha's no lower than the hole below its alpha run. A SINCE
//!   hole breaks only once it is settled (an alpha can still arrive there),
//!   and the window, which then starts at the hole, waits for that. A NOT
//!   SINCE alpha breaks at once: an alpha is never taken back. Where the rule
//!   reads timestamps, such a start still reaches down to the time point after
//!   the last one dated below the breaker, so that no date arriving below the
//!   window can move a timestamp inside it.
//! An unbounded window reaches every time point below that no breaker cuts
//! off: it starts at the breaker, or at 0. Its end is not known by time (a
//! run ends where its alpha run breaks, which the clean-up rule sees on the
//! settled set); the key waits for the end of its first run, and a visit that
//! removed nothing makes it wait as long again as it has gone unchanged
//! (`DueClean`).
//!
//! The key's window starts at the least start of all its items, the first
//! alpha's included whether or not the visit can remove it yet (the rule may
//! drain the betas above it first), and ends at the earliest end of an item a
//! visit can remove: a run, a parked beta, or an alpha below the rule's oldest
//! beta. It only schedules the visit, which computes the window again from the
//! key's state and applies the operator's clean-up rule unchanged at the last
//! dated time point `at` of the settled stretch from that start. Every item the
//! rule removes then lies in the stretch:
//! - It drops a run once a time point dated past its reach (`at` or below)
//!   has passed it, or its alpha run broke at a hole (SINCE) or an alpha (NOT
//!   SINCE) at or below `at` and above the run's witness, so within the
//!   stretch: settled, so final. Its start is not below the key's.
//! - It drops a parked beta whose window closed at or below `at`.
//! - It drops (SINCE) or forgets (NOT SINCE) the alpha below the oldest beta
//!   left and at or below `at`: no stored beta reads it, no beta can arrive in
//!   the stretch any more, and a beta below the stretch lies below the first
//!   alpha's window start, out of reach of every alpha it drops, or behind the
//!   settled hole the window starts at. NOT SINCE forgets (the positions read
//!   as NOT-alpha, as in a fresh sequence) instead of cutting the sequence,
//!   whose cut-off positions read as unknown to a beta below them. A SINCE
//!   alpha it drops reads as a hole, which it is for every beta that can still
//!   arrive.
//! - Time points between the window's ends are dated or settled on the time
//!   input, and the dated `at` above them fixes their timestamps: no
//!   timestamp a run's outputs depend on can still change.
//! A live island below the key's window start holds nothing back, one inside
//! the window holds the key until it settles. The visit runs after the
//! operator's own resolution in the activation (NOT SINCE answers its pending
//! betas first, the aggregations release first).
//!
//! The window moves down when a beta arrives out of order or a run's lowest
//! output moves down (an [a,b] run grows downwards, a parked beta is placed):
//! the operator lowers the key by the inserted tuple's items alone, by the
//! subscribers whose outputs it emitted, and by a first alpha that moved down.
//! An arriving NOT SINCE alpha breaks the runs below it, so it moves the key's
//! end down to it (development's `alpha_arrived`).
//!
//! The timestamp history can only be truncated from the bottom: it is pruned
//! below a settled prefix `[0, x]` that every window lies above
//! (`DueClean::history_bound`), less a window, so every date a stored item, a
//! live time point, the owed hulls or the aggregations' release still read is
//! kept. A [0,*) window reads no past timestamp, so its history goes up to the
//! settled prefix; an [a,*) window reads its betas' timestamps for good and
//! keeps its history.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast as NegSinceSeq;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::SinceDueState;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast as SinceSeq;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_clean::{finish_by_ts, start_by_ts, DueClean, DueSeq};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{SettledCut, TDataTime};
use std::collections::BTreeSet;
use timely::progress::frontier::AntichainRef;

/// Bounds of `tp`'s timestamp: exact once dated, its neighbours' dates while
/// undated, no upper bound above the last date. Nothing is known below the
/// pruned history.
fn ts_bounds(obs_seq: &ObservationSequence, tp: usize) -> (usize, Option<usize>) {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(t, ts) if t == tp => (ts, Some(ts)),
        InfinityIntervals::Interval(lo, hi, ts_lo, ts_hi) if lo <= tp && tp <= hi => (ts_lo, Some(ts_hi)),
        InfinityIntervals::InfInterval(lo, ts_lo) if lo <= tp => (ts_lo, None),
        _ => (0, None),
    }
}

/// The last dated time point at or below `tp`.
fn last_dated(obs_seq: &ObservationSequence, tp: usize) -> Option<usize> {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(t, _) if t == tp => Some(tp),
        InfinityIntervals::Interval(lo, hi, _, _) if lo <= tp && tp <= hi => lo.checked_sub(1),
        InfinityIntervals::InfInterval(lo, _) if lo <= tp => lo.checked_sub(1),
        _ => None,
    }
}

/// The first time point whose beta can reach `tp` under a window ending at b:
/// the one after the last time point dated before `lo(tp) - b`.
fn reach_down(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> usize {
    let lo = ts_bounds(obs_seq, tp).0;
    start_by_ts(obs_seq, lo.saturating_sub(b))
}

/// The last time point `tp`'s beta reaches under a window ending at b: the one
/// before the first time point dated past `hi(tp) + b`; unknown until one is,
/// which can happen once a time point is dated `lo(tp) + b + 1` or later.
fn reach_up(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> Finish {
    match ts_bounds(obs_seq, tp) {
        (_, Some(hi)) => finish_by_ts(obs_seq, hi + b),
        (lo, None) => Finish::Unknown { wake: lo + b + 1 },
    }
}

/// The due window of a key with state `state` (module doc); `None` when it
/// holds nothing. A breaker below an item raises its start to the breaker: no
/// beta below it reaches the item. A NOT SINCE alpha breaks at once (an alpha
/// is never taken back, and one the rule forgot lies where no beta can reach
/// any more), a SINCE hole only once it is settled: an alpha can still arrive
/// there and join the run to a beta below. The window then starts at the hole
/// itself, so it is not settled before the hole is. Where the rule reads
/// timestamps, a start the breaker raised is still closed by a dated time
/// point below it: the timestamps of the undated time points above it are
/// fixed only by the dates around them, and a date that can still arrive
/// below the window would move them. So the start goes down to the first
/// time point after the last one dated below the breaker.
pub(crate) fn window(state: &SinceDueState, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
    let broken = |obs_seq: &ObservationSequence, s: usize, breaker: Option<usize>| match breaker {
        Some(h) if h > s => {
            if !state.reads_ts || h == 0 {
                return h;
            }
            let dated = last_dated(obs_seq, h - 1).map_or(0, |d| d + 1);
            s.max(dated)
        }
        _ => s,
    };
    let mut start: Option<usize> = None;
    let mut finish: Option<Finish> = None;
    let mut add = |s: usize, f: Option<Finish>| {
        start = Some(start.map_or(s, |x| x.min(s)));
        if let Some(f) = f {
            finish = Some(finish.map_or(f, |x| x.earlier(f)));
        }
    };
    // An alpha the visit can remove now ends the window there.
    let removable = |k: usize| state.oldest.map_or(true, |o| k < o);
    match state.window_end {
        Some(b) => {
            if let (Some(out), Some(top)) = (state.first_out, state.first_top) {
                let s = reach_down(obs_seq, out, b);
                let s = broken(obs_seq, s, state.out_breaker);
                add(s, Some(reach_up(obs_seq, top, b)));
            }
            if let Some((tp, _)) = state.first_parked {
                let f = reach_up(obs_seq, tp, b);
                add(tp, Some(f));
            }
            if let Some(k) = state.first_alpha {
                let s = reach_down(obs_seq, k, b);
                let s = broken(obs_seq, s, state.alpha_breaker);
                add(s, removable(k).then_some(Finish::At(k)));
            }
        }
        None => {
            if let Some(end) = state.first_end {
                add(broken(obs_seq, 0, state.out_breaker), Some(Finish::At(end + 1)));
            }
            if let Some((tp, end)) = state.first_parked {
                add(tp, Some(Finish::At(end + 1)));
            }
            if let Some(k) = state.first_alpha {
                add(broken(obs_seq, 0, state.alpha_breaker), removable(k).then_some(Finish::At(k)));
            }
        }
    }
    // An alpha nothing can remove yet still holds the key: its window ends
    // where it does.
    let start = start?;
    let finish = finish.unwrap_or(Finish::At(state.first_alpha.unwrap_or(start).max(start)));
    Some(DueWindow { start, finish })
}

/// Whether an alpha insert moved a key's first alpha from `before` down to
/// `after` (or gave it its first one): the key's window may start lower.
pub(crate) fn moved_down(before: Option<usize>, after: Option<usize>) -> bool {
    match (before, after) {
        (Some(b), Some(a)) => a < b,
        (None, Some(_)) => true,
        _ => false,
    }
}

/// Where a visit applies the clean-up rule: the last time point of the settled
/// stretch from the window start `start`, or the last dated one in it when the
/// rule reads timestamps; `None` when the stretch is empty.
fn rule_cut(start: usize, cut: &SettledCut, obs_seq: &ObservationSequence, reads_ts: bool) -> Option<usize> {
    let high = cut.bound_from(start).checked_sub(1)?;
    if high < start {
        return None;
    }
    if !reads_ts {
        return Some(high);
    }
    last_dated(obs_seq, high).filter(|&at| at >= start)
}

/// The sequences still take the statistics of the old trigger; a visit hands
/// them a throwaway set, nothing reads it.
fn scratch_stats() -> RangeStats {
    RangeStats::init(0.1, 0.025)
}

impl DueSeq for dyn SinceSeq {
    /// The window is computed again from the key's state: the one it was filed
    /// under only scheduled the visit.
    fn clean_up_at(
        &mut self,
        _from: usize,
        _high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let state = self.due_state(None);
        let Some(w) = window(&state, obs_seq) else {
            return CleanUp::CleanUp;
        };
        match rule_cut(w.start, cut, obs_seq, state.reads_ts) {
            Some(at) => self.clean_up(at, obs_seq, &mut scratch_stats()),
            None => CleanUp::Keep,
        }
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        window(&self.due_state(None), obs_seq)
    }
    fn oldest(&mut self) -> Option<usize> {
        self.min_tp()
    }
    fn index_slot(&mut self) -> Option<usize> {
        Some(self.agenda_edge())
    }
}

impl DueSeq for dyn NegSinceSeq {
    fn clean_up_at(
        &mut self,
        _from: usize,
        _high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let state = self.due_state(None);
        let Some(w) = window(&state, obs_seq) else {
            return CleanUp::CleanUp;
        };
        match rule_cut(w.start, cut, obs_seq, state.reads_ts) {
            Some(at) => self.clean_up_window(at, obs_seq, &mut scratch_stats()),
            None => CleanUp::Keep,
        }
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        window(&self.due_state(None), obs_seq)
    }
    fn oldest(&mut self) -> Option<usize> {
        self.min_tp()
    }
    /// NOT SINCE indexes the keys with a pending beta by its earliest one.
    fn index_slot(&mut self) -> Option<usize> {
        self.min_tp()
    }
}

/// What the timestamp history may lose (module doc).
#[derive(Clone, Copy)]
enum History {
    /// A bounded window: below every window less a window.
    Window(usize),
    /// [0,*): up to the settled prefix.
    Unread,
    /// [a,*): nothing.
    Kept,
}

/// Clean-up of a SINCE, NOT SINCE or SINCE aggregation operator through due
/// windows (module doc).
pub(crate) struct SinceDue {
    due: DueClean,
    history: History,
    /// Timestamp bound of the last history prune.
    pruned_to: Option<usize>,
}

impl SinceDue {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        Self::with(DueClean::new(interval), interval)
    }

    /// For NOT SINCE, which walks its pending betas at every activation: dead
    /// state costs time there, so a bounded window paces by one timestamp.
    pub(crate) fn swept(interval: TimeInterval) -> Self {
        Self::with(DueClean::new(interval).swept(), interval)
    }

    fn with(due: DueClean, interval: TimeInterval) -> Self {
        let history = if !interval.is_infinite() {
            History::Window(interval.get_raw_end())
        } else if interval.get_start() == 0 {
            History::Unread
        } else {
            History::Kept
        };
        Self { due, history, pruned_to: None }
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.due.register_time(time);
    }

    /// A new key: file it under the window of its state.
    pub(crate) fn file(&mut self, key: Vec<Constant>, state: &SinceDueState, obs_seq: &mut ObservationSequence) {
        let window = window(state, obs_seq);
        self.due.file(key, window);
    }

    /// The key now holds the items of `state` (a beta insert's subscriber, a
    /// subscriber whose outputs moved, the alpha): its window moves down to
    /// them where they start or end earlier.
    pub(crate) fn lower(&mut self, key: &Vec<Constant>, state: &SinceDueState, obs_seq: &mut ObservationSequence) {
        if let Some(window) = window(state, obs_seq) {
            self.due.lower(key, window);
        }
    }

    /// NOT SINCE: an alpha arrived at `tp` for `key`, whose state is now
    /// `state`. Every run below it stops there, so the key's window ends at it
    /// at the latest, and it starts no later than the first alpha's.
    pub(crate) fn alpha_arrived(
        &mut self,
        key: &Vec<Constant>,
        state: &SinceDueState,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) {
        let first = state.first_alpha.unwrap_or(tp).min(tp);
        let start = match state.window_end {
            Some(b) => reach_down(obs_seq, first, b),
            None => 0,
        };
        self.due.lower(key, DueWindow::new(start.min(tp), tp));
    }

    /// A time point was dated with `ts`: file the keys whose window end can
    /// have become known.
    pub(crate) fn dated<S: DueSeq + ?Sized>(
        &mut self,
        ts: usize,
        alphas: &mut HashMap<Vec<Constant>, Box<S>>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.due.dated(ts, alphas, obs_seq);
    }

    /// Visit the keys whose window the settled set of the inputs covers (the
    /// time input's frontier among them), then prune the timestamp history
    /// below what any window or live time point still reads.
    pub(crate) fn clean<S: DueSeq + ?Sized>(
        &mut self,
        frontiers: &[AntichainRef<'_, TDataTime>],
        alphas: &mut HashMap<Vec<Constant>, Box<S>>,
        key_index: Option<&mut BTreeSet<(usize, Vec<Constant>)>>,
        obs_seq: &mut ObservationSequence,
    ) {
        let Some(cut) = self.due.clean(frontiers, alphas, key_index, obs_seq) else {
            return;
        };
        if let Some(bound) = self.history_bound(&cut, obs_seq) {
            obs_seq.clean_up_ts(bound);
        }
    }

    /// The timestamp up to which the history may go, when it moved: below the
    /// settled prefix `[0, x]` that every window lies above, less a window.
    /// Every later reader lies above `x`, and its timestamp is at least x's:
    /// a stored item's window starts above it, a live time point (with it every
    /// owed hull, erosion anchor and release range) lies above the prefix, and
    /// none reads further back than a window.
    fn history_bound(&mut self, cut: &SettledCut, obs_seq: &ObservationSequence) -> Option<usize> {
        let bound = match self.history {
            History::Window(b) => {
                let x = self.due.history_bound(cut)?;
                ts_bounds(obs_seq, x).0.checked_sub(b + 1)?
            }
            History::Unread => {
                let x = cut.bound_from(0).checked_sub(1)?;
                ts_bounds(obs_seq, x).0.checked_sub(1)?
            }
            History::Kept => return None,
        };
        if self.pruned_to.is_some_and(|p| bound <= p) {
            return None;
        }
        self.pruned_to = Some(bound);
        Some(bound)
    }

    /// Number of keys held; equals the operator's key count between cleans.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.due.len()
    }
}

#[cfg(test)]
mod since_due_tests {
    use super::{moved_down, window, SinceDue};
    use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::SinceDueState;
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
        init_overlap_free_partial_neg_since, OverlapFreePartialSequencesPast as NegSinceSeq,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
        init_overlap_free_partial_since, OverlapFreePartialSequencesPast as SinceSeq,
    };
    use crate::operators::past_temporal::past_shared_functionalities::{
        once_relevant_range_0_b, relevant_range_since_a_b,
    };
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::{SettledCut, TDataTime, TransmissionRange, Valuation};
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::Range;
    use timely::progress::Antichain;

    /// An input frontier from its live bounds: `(lo, usize::MAX)` is the open
    /// tail at `lo`, `(t, t)` the single live time point `t`.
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

    fn stats() -> RangeStats {
        RangeStats::init(0.1, 0.025)
    }

    type Emitted = BTreeMap<Valuation, BTreeMap<usize, usize>>;

    fn record(out: &mut Emitted, valuation: &Valuation, ranges: &[Range<usize>]) {
        let seen = out.entry(valuation.clone()).or_default();
        for r in ranges {
            for p in r.clone() {
                *seen.entry(p).or_insert(0) += 1;
            }
        }
    }

    /// Every valuation emitted each position once, the same as the store that
    /// never forgets.
    fn check_emitted(emitted: &Emitted, reference: &Emitted) {
        for (v, seen) in emitted {
            for (p, n) in seen {
                assert_eq!(*n, 1, "{v:?} emitted position {p} {n} times");
            }
        }
        let positions = |m: &Emitted| -> BTreeMap<Valuation, BTreeSet<usize>> {
            m.iter()
                .map(|(v, s)| (v.clone(), s.keys().copied().collect::<BTreeSet<usize>>()))
                .filter(|(_, s)| !s.is_empty())
                .collect()
        };
        assert_eq!(positions(emitted), positions(reference));
    }

    /// A SINCE key store driven as `since_finite` drives it (key `k`,
    /// subscribers `(k, v)`), next to a store that never forgets, each with its
    /// own timestamp history.
    struct SinceOp {
        interval: TimeInterval,
        due: SinceDue,
        keys: HashMap<Vec<Constant>, Box<dyn SinceSeq>>,
        all: HashMap<Vec<Constant>, Box<dyn SinceSeq>>,
        obs: ObservationSequence,
        obs_all: ObservationSequence,
        emitted: Emitted,
        reference: Emitted,
        most: usize,
    }

    impl SinceOp {
        fn new(a: usize, b: Option<usize>) -> Self {
            let interval = TimeInterval::new(a, b.map_or(TS::INFINITY, TS::new));
            Self {
                interval,
                due: SinceDue::new(interval),
                keys: HashMap::default(),
                all: HashMap::default(),
                obs: ObservationSequence::init(),
                obs_all: ObservationSequence::init(),
                emitted: Emitted::new(),
                reference: Emitted::new(),
                most: 0,
            }
        }

        fn date(&mut self, tp: usize, ts: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            let interval = self.interval;
            let a = interval.get_start();
            let lower = if a > ts { None } else { Some(ts - a) };
            let b = interval.get_raw_end();
            let upper = if interval.is_infinite() || b > ts { None } else { Some(ts - b) };
            let relevant = if a == 0 { once_relevant_range_0_b } else { relevant_range_since_a_b };
            for (keys, obs, out, cleaned) in [
                (&mut self.keys, &mut self.obs, &mut self.emitted, true),
                (&mut self.all, &mut self.obs_all, &mut self.reference, false),
            ] {
                obs.insert(tp, ts);
                if a == 0 && interval.is_infinite() {
                    continue;
                }
                let Some(range) = relevant(lower, upper, obs, tp) else { continue };
                for (key, seq) in keys.iter_mut() {
                    for (val, vals) in seq.insert_time(obs, range.clone(), tp, &mut stats()) {
                        if cleaned && a > 0 && !vals.is_empty() {
                            self.due.lower(key, &seq.due_state(Some(&val)), obs);
                        }
                        record(out, &val, &vals);
                    }
                }
            }
            self.due.dated(ts, &mut self.keys, &mut self.obs);
        }

        fn alpha(&mut self, k: i64, tp: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            let key = vec![Int(k)];
            let interval = self.interval;
            for (keys, obs, out, cleaned) in [
                (&mut self.keys, &mut self.obs, &mut self.emitted, true),
                (&mut self.all, &mut self.obs_all, &mut self.reference, false),
            ] {
                let is_new = !keys.contains_key(&key);
                let seq = keys.entry(key.clone()).or_insert_with(|| init_overlap_free_partial_since(interval));
                let first = seq.first_alpha();
                for (val, vals) in seq.insert_alpha(vec![TransmissionRange::Single(tp)], obs, &mut stats()) {
                    if cleaned && !is_new && interval.get_start() > 0 && !vals.is_empty() {
                        self.due.lower(&key, &seq.due_state(Some(&val)), obs);
                    }
                    record(out, &val, &vals);
                }
                if cleaned {
                    if is_new {
                        self.due.file(key.clone(), &seq.due_state(None), obs);
                    } else if moved_down(first, seq.first_alpha()) {
                        self.due.lower(&key, &seq.due_state(None), obs);
                    }
                }
            }
        }

        fn beta(&mut self, k: i64, v: i64, tp: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            let key = vec![Int(k)];
            let val = vec![Int(k), Int(v)];
            let interval = self.interval;
            for (keys, obs, out, cleaned) in [
                (&mut self.keys, &mut self.obs, &mut self.emitted, true),
                (&mut self.all, &mut self.obs_all, &mut self.reference, false),
            ] {
                let is_new = !keys.contains_key(&key);
                let seq = keys.entry(key.clone()).or_insert_with(|| init_overlap_free_partial_since(interval));
                let vals = seq.insert_beta(&val, tp, obs, &mut stats());
                record(out, &val, &vals);
                if cleaned {
                    if is_new {
                        self.due.file(key.clone(), &seq.due_state(None), obs);
                    } else {
                        self.due.lower(&key, &seq.due_state(Some(&val)), obs);
                    }
                }
            }
        }

        fn clean(&mut self, live: &[(usize, usize)]) {
            let f = frontier(live);
            self.due.clean(&[f.borrow()], &mut self.keys, None, &mut self.obs);
            assert_eq!(self.due.len(), self.keys.len());
            self.most = self.most.max(self.keys.len());
        }

        fn has(&self, k: i64) -> bool {
            self.keys.contains_key(&vec![Int(k)])
        }

        fn check(&self) {
            check_emitted(&self.emitted, &self.reference);
        }
    }

    /// A NOT SINCE key store driven as `neg_since` drives it: pending betas are
    /// answered by a sweep over the live set, then the due windows are visited.
    struct NegOp {
        interval: TimeInterval,
        due: SinceDue,
        keys: HashMap<Vec<Constant>, Box<dyn NegSinceSeq>>,
        all: HashMap<Vec<Constant>, Box<dyn NegSinceSeq>>,
        obs: ObservationSequence,
        obs_all: ObservationSequence,
        emitted: Emitted,
        reference: Emitted,
        highest: usize,
        most: usize,
    }

    impl NegOp {
        fn new(a: usize, b: Option<usize>) -> Self {
            let interval = TimeInterval::new(a, b.map_or(TS::INFINITY, TS::new));
            Self {
                interval,
                due: SinceDue::swept(interval),
                keys: HashMap::default(),
                all: HashMap::default(),
                obs: ObservationSequence::init(),
                obs_all: ObservationSequence::init(),
                emitted: Emitted::new(),
                reference: Emitted::new(),
                highest: 0,
                most: 0,
            }
        }

        fn date(&mut self, tp: usize, ts: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            self.highest = self.highest.max(tp);
            self.obs.insert(tp, ts);
            self.obs_all.insert(tp, ts);
            self.due.dated(ts, &mut self.keys, &mut self.obs);
        }

        fn alpha(&mut self, k: i64, tp: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            self.highest = self.highest.max(tp);
            let key = vec![Int(k)];
            let interval = self.interval;
            let is_new = !self.keys.contains_key(&key);
            let seq = self.keys.entry(key.clone()).or_insert_with(|| init_overlap_free_partial_neg_since(interval));
            seq.insert_alpha(tp, &mut self.obs);
            if is_new {
                self.due.file(key.clone(), &seq.due_state(None), &mut self.obs);
            } else {
                self.due.alpha_arrived(&key, &seq.due_state(None), tp, &mut self.obs);
            }
            let seq = self.all.entry(key).or_insert_with(|| init_overlap_free_partial_neg_since(interval));
            seq.insert_alpha(tp, &mut self.obs_all);
        }

        fn beta(&mut self, k: i64, v: i64, tp: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            self.highest = self.highest.max(tp);
            let key = vec![Int(k)];
            let val = vec![Int(k), Int(v)];
            let interval = self.interval;
            let is_new = !self.keys.contains_key(&key);
            let seq = self.keys.entry(key.clone()).or_insert_with(|| init_overlap_free_partial_neg_since(interval));
            let vals = seq.insert_beta(&val, tp, &mut self.obs, &mut stats());
            record(&mut self.emitted, &val, &vals);
            if is_new {
                self.due.file(key.clone(), &seq.due_state(None), &mut self.obs);
            } else {
                self.due.lower(&key, &seq.due_state(Some(&val)), &mut self.obs);
            }
            let seq = self.all.entry(key).or_insert_with(|| init_overlap_free_partial_neg_since(interval));
            let vals = seq.insert_beta(&val, tp, &mut self.obs_all, &mut stats());
            record(&mut self.reference, &val, &vals);
        }

        /// The sweep over the alpha input's settled set, then the visits.
        fn clean(&mut self, live: &[(usize, usize)]) {
            let f = frontier(live);
            let cut = SettledCut::from_frontier(f.borrow(), self.highest + 1);
            let lowers = self.interval.get_start() > 0;
            for (key, seq) in self.keys.iter_mut() {
                for (val, vals) in seq.compute_sats(&cut, &mut self.obs, &mut stats()) {
                    if lowers && !vals.is_empty() {
                        self.due.lower(key, &seq.due_state(Some(&val)), &mut self.obs);
                    }
                    record(&mut self.emitted, &val, &vals);
                }
            }
            for seq in self.all.values_mut() {
                for (val, vals) in seq.compute_sats(&cut, &mut self.obs_all, &mut stats()) {
                    record(&mut self.reference, &val, &vals);
                }
            }
            self.due.clean(&[f.borrow()], &mut self.keys, None, &mut self.obs);
            assert_eq!(self.due.len(), self.keys.len());
            self.most = self.most.max(self.keys.len());
        }

        fn has(&self, k: i64) -> bool {
            self.keys.contains_key(&vec![Int(k)])
        }

        fn check(&self) {
            check_emitted(&self.emitted, &self.reference);
        }
    }

    /// SINCE [0,b], every time point dated (ts = tp), time point 0 live in an
    /// island throughout. Keys churn: each gets a beta, then alphas for a
    /// while, then nothing. The keys whose window lies above the island are
    /// cleaned as their windows settle, so the store stays bounded however long
    /// the trace; the island's late beta merges into the runs it reaches.
    #[test]
    fn since_keys_above_a_live_island_are_cleaned() {
        let b = 10;
        let mut op = SinceOp::new(0, Some(b));
        for tp in 1..2_000 {
            op.date(tp, tp);
            let k = (tp / 4) as i64;
            if tp % 4 == 1 {
                op.beta(k, 0, tp);
            } else {
                op.alpha(k, tp);
            }
            op.clean(&[(0, 0), open(tp + 1)]);
        }
        // a key lives b + 4 time points and is visited at most a pace (b / 2)
        // after its window settles; the keys within reach of time point 0 stay
        assert!(op.most <= 2 * b + 10, "store reached {} keys", op.most);
        assert!(op.keys.keys().all(|k| matches!(k[0], Int(k) if k <= 3 || k >= 490)));
        op.check();
        // time point 0 settles with a beta for key 0 and an alpha for key 1
        op.date(0, 0);
        op.beta(0, 1, 0);
        op.alpha(1, 0);
        op.clean(&[open(2_000)]);
        assert!(op.keys.keys().all(|k| matches!(k[0], Int(k) if k >= 490)));
        op.check();
    }

    /// The two-hop start: a run at 30 (SINCE [0,10], alpha from 19 on) emitted
    /// 30..40 and can be reached by a beta from 20 up. A live 25 holds it; the
    /// late beta there merges and emits 25..29 only, and moves the window down
    /// to 15, so a live 18 holds the run too. Its late beta emits 18..24 only.
    /// A run out of the islands' reach is not held.
    #[test]
    fn since_a_run_waits_for_a_live_time_point_that_can_reach_it() {
        let mut op = SinceOp::new(0, Some(10));
        for tp in 0..=70 {
            op.date(tp, tp);
        }
        for tp in 19..=45 {
            if tp != 25 {
                op.alpha(1, tp);
            }
        }
        op.beta(1, 0, 30);
        op.beta(2, 0, 55);
        op.clean(&[(18, 18), (25, 25), open(71)]);
        assert!(op.has(1), "the run went while 25 can reach it");
        assert!(!op.has(2), "live time points out of reach held a run");
        op.alpha(1, 25);
        op.beta(1, 0, 25);
        op.clean(&[(18, 18), open(71)]);
        assert!(op.has(1), "the run went while 18 can reach it");
        op.beta(1, 0, 18);
        op.check();
        op.clean(&[open(71)]);
        assert!(!op.has(1));
        op.check();
    }

    /// SINCE [a,b]: the window reaches down b from the run's lowest output,
    /// which lies a above its witness, or to the settled hole below its alpha
    /// run. A beta at 30 (SINCE [5,10]) emits 35..40, which a beta from 25 up
    /// can reach over alpha. Key 1 has alpha throughout: a live 27 holds its
    /// run (a beta there emits 32..37 and merges), and so does a live 22 then.
    /// Key 2 has alpha from 28 only: once 27 has settled as a hole, a live 22
    /// cannot reach its run or its alpha.
    #[test]
    fn since_a_b_windows_reach_down_from_the_lowest_output() {
        let mut op = SinceOp::new(5, Some(10));
        for tp in 0..=80 {
            op.date(tp, tp);
        }
        for tp in 0..=60 {
            if tp != 22 && tp != 27 {
                op.alpha(1, tp);
            }
            if tp >= 28 {
                op.alpha(2, tp);
            }
        }
        op.beta(1, 0, 30);
        op.beta(2, 0, 30);
        op.clean(&[(22, 22), (27, 27), open(81)]);
        assert!(op.has(1) && op.has(2), "a run went while 27 can reach it");
        op.alpha(1, 27);
        op.beta(1, 0, 27);
        op.check();
        op.clean(&[(22, 22), open(81)]);
        assert!(!op.has(2), "a live 22 held a run it cannot reach");
        assert!(op.has(1), "the merged run went while 22 can reach it");
        op.alpha(1, 22);
        op.beta(1, 0, 22);
        op.check();
        op.clean(&[open(81)]);
        assert!(op.keys.is_empty());
        op.check();
    }

    /// Unbounded SINCE: a run's window reaches down to the settled hole below
    /// its alpha run (to 0 without one), and its alpha run ends it only once a
    /// hole after it is settled. Key 1's alpha reaches down to the live 3, so
    /// the island holds it; key 2's alpha starts above a settled hole at 10, so
    /// it goes while 3 stays live.
    #[test]
    fn since_unbounded_runs_wait_for_a_settled_hole() {
        for a in [0, 2] {
            let mut op = SinceOp::new(a, None);
            for tp in 0..=40 {
                op.date(tp, tp);
            }
            for tp in 4..=20 {
                op.alpha(1, tp);
            }
            for tp in 11..=20 {
                op.alpha(2, tp);
            }
            op.beta(1, 0, 10);
            op.beta(2, 0, 10);
            op.clean(&[(3, 3), open(41)]);
            assert!(op.has(1), "[{a},*): a live 3 can still reach the run");
            assert!(!op.has(2), "[{a},*): a live 3 held a run behind a settled hole");
            op.clean(&[open(41)]);
            assert!(!op.has(1), "[{a},*): the run ended at the hole at 21");
            op.check();
        }
    }

    /// The end is closed by a dated time point: time points settled without a
    /// date above the run can still be dated within its reach. The key stays
    /// until a time point is dated past the reach and settled.
    #[test]
    fn since_settled_undated_time_points_above_leave_the_end_unknown() {
        let mut op = SinceOp::new(0, Some(5));
        for tp in 0..=44 {
            op.date(tp, tp);
        }
        // alpha up to the last time point that settles below
        for tp in 41..=53 {
            op.alpha(1, tp);
        }
        op.beta(1, 0, 40);
        op.clean(&[open(52)]);
        assert!(op.has(1), "nothing is dated past ts 45 yet");
        op.date(52, 45);
        op.check();
        op.clean(&[open(53)]);
        assert!(op.has(1));
        op.date(53, 50);
        op.clean(&[open(54)]);
        assert!(!op.has(1));
        op.check();
    }

    /// NOT SINCE [0,b], ts = tp, time point 0 live throughout: keys churn with
    /// a beta and later an alpha. The keys above the island are cleaned; their
    /// alpha is forgotten, never cut off, so a late beta below still reads
    /// NOT-alpha there; verdicts equal the store that never forgets.
    #[test]
    fn neg_since_keys_above_a_live_island_are_cleaned() {
        let b = 10;
        let mut op = NegOp::new(0, Some(b));
        for tp in 1..2_000 {
            op.date(tp, tp);
            let k = (tp / 4) as i64;
            match tp % 4 {
                1 => op.beta(k, 0, tp),
                3 => op.alpha(k, tp),
                _ => {}
            }
            op.clean(&[(0, 0), open(tp + 1)]);
        }
        assert!(op.most <= 2 * b + 10, "store reached {} keys", op.most);
        assert!(op.keys.keys().all(|k| matches!(k[0], Int(k) if k <= 3 || k >= 495)));
        op.check();
        op.date(0, 0);
        op.beta(0, 1, 0);
        op.beta(2, 1, 0);
        op.clean(&[open(2_000)]);
        assert!(op.keys.keys().all(|k| matches!(k[0], Int(k) if k >= 495)));
        op.check();
    }

    /// A NOT SINCE alpha read by a late beta from an island below holds its
    /// key: alpha at 20 (NOT SINCE [0,10]) is read by betas from 10 up. A live
    /// 12 keeps it, and the late beta there stops before it (12..19); a live 5
    /// does not, and a key without the alpha answers that beta the same.
    #[test]
    fn neg_since_an_alpha_waits_for_a_beta_that_can_read_it() {
        let mut op = NegOp::new(0, Some(10));
        for tp in 0..=50 {
            op.date(tp, tp);
        }
        op.alpha(1, 20);
        op.alpha(2, 20);
        op.clean(&[(5, 5), (12, 12), open(51)]);
        assert!(op.has(1) && op.has(2), "an alpha went while 12 can read it");
        op.beta(1, 0, 12);
        op.clean(&[(5, 5), open(51)]);
        assert!(!op.has(2), "a live 5 held an alpha it cannot read");
        op.beta(2, 0, 5);
        op.check();
        op.clean(&[open(51)]);
        assert!(op.keys.is_empty());
        op.check();
    }

    /// NOT SINCE [a,b]: a parked beta is placed once its window opens; the
    /// run it starts reaches down from its lowest output, and a live time
    /// point within that reach holds it.
    #[test]
    fn neg_since_a_b_runs_are_held_by_a_beta_that_can_reach_them() {
        let mut op = NegOp::new(5, Some(10));
        for tp in 0..=80 {
            op.date(tp, tp);
        }
        op.beta(1, 0, 30);
        op.beta(2, 0, 30);
        op.clean(&[(27, 27), open(81)]);
        assert!(op.has(1) && op.has(2), "a run went while 27 can reach it");
        op.beta(1, 0, 27);
        op.check();
        op.clean(&[(22, 22), open(81)]);
        assert!(!op.has(2), "a live 22 held a run it cannot reach");
        assert!(op.has(1), "the merged run went while 22 can reach it");
        op.beta(1, 0, 22);
        op.check();
        op.clean(&[open(81)]);
        assert!(op.keys.is_empty());
        op.check();
    }

    /// Port of development's death_of_subscriber_test (6e7794e4), for the
    /// windows: a beta insert for one tuple leaves every other subscriber's
    /// state unchanged, and the key's state is the least of the subscribers'
    /// (no alpha stored here). Together they let the insert path lower a key
    /// by the inserted tuple's state alone instead of walking every subscriber.
    macro_rules! check_contract {
        ($init:expr) => {
            for interval in [TimeInterval::new(0, TS::new(10)), TimeInterval::new(2, TS::new(6))] {
                let mut obs = ObservationSequence::init();
                for tp in 0..=20 {
                    obs.insert(tp, tp);
                }
                let mut ds = $init(interval);
                let t = |x| vec![Int(0), Int(x)];
                let tuples: Vec<Valuation> = (1..=3).map(t).collect();
                // out of order: later betas first, then older ones for tuples
                // that already hold a beta
                for (tuple, tp) in [(t(1), 7), (t(2), 5), (t(3), 6), (t(1), 8), (t(2), 3), (t(3), 1), (t(1), 2)] {
                    let before: Vec<_> = tuples.iter().map(|u| ds.due_state(Some(u))).collect();
                    ds.insert_beta(&tuple, tp, &mut obs, &mut stats());
                    let after: Vec<_> = tuples.iter().map(|u| ds.due_state(Some(u))).collect();
                    for (i, u) in tuples.iter().enumerate() {
                        if *u != tuple {
                            assert_eq!(before[i], after[i], "an insert for {:?} at {} moved {:?}", tuple, tp, u);
                        }
                    }
                    let least = after.iter().copied().reduce(|x, y| x.merged(y)).unwrap();
                    assert_eq!(ds.due_state(None), least, "key state after an insert for {:?} at {}", tuple, tp);
                }
                assert_eq!(ds.due_state(Some(&t(9))).first_out, None);
            }
        };
    }

    #[test]
    fn since_insert_moves_only_its_subscriber() {
        check_contract!(init_overlap_free_partial_since);
    }

    #[test]
    fn neg_since_insert_moves_only_its_subscriber() {
        check_contract!(init_overlap_free_partial_neg_since);
    }

    /// Windows of single items, ts = 100 + 2 * tp: a run's window starts two
    /// hops down (raised to the hole below its alpha run) and ends one hop up
    /// from its last witness; an alpha's window starts at the first time point
    /// that can reach it, or at the hole below its run, which the window then
    /// waits for.
    #[test]
    fn windows_of_items() {
        let mut obs = ObservationSequence::init();
        for tp in 0..=30 {
            obs.insert(tp, 100 + 2 * tp);
        }
        let mut seq = init_overlap_free_partial_since(TimeInterval::new(0, TS::new(10)));
        // a run with witnesses 10 and 12, alpha 3..=20
        for tp in 3..=20 {
            seq.insert_alpha(vec![TransmissionRange::Single(tp)], &mut obs, &mut stats());
        }
        seq.insert_beta(&vec![Int(0), Int(0)], 12, &mut obs, &mut stats());
        seq.insert_beta(&vec![Int(0), Int(0)], 10, &mut obs, &mut stats());
        let state = seq.due_state(None);
        assert_eq!((state.first_out, state.first_top, state.oldest), (Some(10), Some(12), Some(12)));
        assert_eq!((state.first_alpha, state.out_breaker, state.alpha_breaker), (Some(3), Some(2), Some(2)));
        // the lowest output 10 (ts 120) is reached from ts 110 (tp 5) up; the
        // last witness (ts 124) reaches ts 134 (tp 17); the alpha at 3 below
        // the oldest beta is reached from 0 up, but not across the hole at 2,
        // and can go at 3
        let w = window(&state, &mut obs).unwrap();
        assert_eq!(w, DueWindow::new(2, 3));
        // the window starts at the hole: not settled while the hole is live
        let live = frontier(&[(2, 2), open(31)]);
        assert!(!w.settled_in(&SettledCut::from_frontiers(&[live.borrow()], 0)));
        let settled = frontier(&[open(31)]);
        assert!(w.settled_in(&SettledCut::from_frontiers(&[settled.borrow()], 0)));
        let mut far = state;
        far.first_alpha = None;
        assert_eq!(window(&far, &mut obs), Some(DueWindow::new(5, 17)));
        // nothing dated past the reach yet
        let mut late = far;
        late.first_top = Some(28);
        assert_eq!(window(&late, &mut obs).map(|w| w.finish), Some(Finish::Unknown { wake: 167 }));
        assert!(moved_down(None, Some(3)) && moved_down(Some(5), Some(3)) && !moved_down(Some(3), Some(5)));
        // a breaker at 2 with 1 and 2 undated: where timestamps are read, the
        // window starts after the last date below the breaker (tp 0), since a
        // date for 1 could still move the timestamps of 2 and 3's neighbours
        let mut obs = ObservationSequence::init();
        for (tp, ts) in [(0, 100), (3, 106), (4, 108), (5, 110)] {
            obs.insert(tp, ts);
        }
        let mut state = SinceDueState {
            window_end: Some(1),
            reads_ts: true,
            first_out: Some(3),
            first_top: Some(3),
            out_breaker: Some(2),
            oldest: Some(3),
            ..SinceDueState::default()
        };
        assert_eq!(window(&state, &mut obs).map(|w| w.start), Some(1));
        state.reads_ts = false;
        assert_eq!(window(&state, &mut obs).map(|w| w.start), Some(2));
    }
}
