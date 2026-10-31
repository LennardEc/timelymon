//! Due windows of the bounded ONCE operators (`once_finite` and the ONCE
//! aggregation), on the shared `DueClean` core.
//!
//! A key's first run is what the clean-up rule removes first.
//! A run is a record: besides its betas it holds the positions it emitted, and
//! those keep a beta that merges into it from emitting them again. It may go
//! once no time point outside the settled set can still read or change it, on
//! either side: an unsettled time point above can still read its beta (a lost
//! verdict once it is gone), one below can still send a beta that reaches its
//! positions (the same verdict twice). The key's due window holds every such
//! time point, and both of its ends are closed by a DATED time point beyond the
//! run's reach. A time point without a timestamp closes nothing: its timestamp
//! is still open, and under the timestamp contract it is still live.
//! - UP, one hop: to the first time point dated past the reach of the beta that
//!   decides the run (its timestamp plus b). Every position below it can still
//!   read the beta, and the rule needs that dated time point to see the beta
//!   leave the window. Unknown while no time point is dated that far; the key
//!   then waits for that date (`DueClean::dated`).
//! - DOWN, two hops: to the run's first position, then to the first time point
//!   whose beta could still reach that position or the one before it, the one
//!   after the last time point dated below that timestamp minus b. A late beta
//!   there merges into the run; with the run gone it would emit the run's
//!   positions a second time (in ONCE [a,b], a > 0, the first position lies
//!   above the run's first beta, and the window reaches down from the
//!   position). The dated time point below the window cannot reach the run, and
//!   neither can anything below it.
//!
//! The key is due when the settled set covers that window from start to
//! finish, never by the settled prefix: a live island below the window holds
//! nothing back, one inside it holds the key. A run grows with its betas: one
//! arriving out of order below it, or an update placing a parked beta, can move
//! its first position down, and the key's window moves down with it
//! (`OnceDue::touched`); one bridging two runs moves the deciding beta up, and
//! the visit sees that. The filed window only schedules the visit: the core
//! (`DueClean::clean`) computes the window of the current state again first and
//! files a key whose current window is not settled under it without a visit,
//! so a run whose end moved up is not looked at early. The visit applies the
//! unchanged rule at the last dated time point of the stretch settled from that
//! window's start. Every run the rule drops then lies in that stretch, both of
//! its ends included: runs lie above the first, so do their windows' starts,
//! and each one dropped has its deciding beta out of reach of that dated time
//! point.
//!
//! A parked beta (ONCE [a,b], a > 0) is placed only when an update of the
//! time path covers it, and placed onto the positions of a run that a visit
//! had removed, it would emit them a second time. Under the timestamp contract
//! that never happens: every time point whose timestamp can place it onto a
//! run's positions lies in the run's window and gets its timestamp before it
//! settles, and the sweep that follows each timestamp (of its message, or of
//! the activation that names it, before the activation's due visit) covers
//! the parked betas it can place, its own time point's included. So by the
//! time the window has settled the beta is placed or dead. Test, debug and
//! checks builds check that no released parked beta holds a position of a
//! removed run (`SettledRuns`).
//!
//! The timestamp history can only be truncated from the bottom: it is pruned
//! below a settled prefix that every filed window lies above
//! (`DueClean::history_bound`), less the window's reach back from there. A key
//! is filed from its window's start, or, when that start lies inside the
//! settled prefix, from the first beta whose timestamp its runs and parked
//! betas still need (`first_read`, at most the prefix's end;
//! `DueClean::filed`): a run that never breaks keeps its first position as the
//! dedup memory of all it emitted, and its start would hold the history from
//! there for good, while no time point below the prefix's end can still reach
//! it. That keeps every timestamp a stored run, a live time point, the owed
//! hulls, the erosion anchors and the aggregation's release still need: they
//! all lie at or above the first live time point, a key's first read or a
//! window's start above the prefix. It also keeps the timestamped time point
//! below every such window start; a start the history no longer reaches below
//! is its first kept time point, and everything under that is settled for good
//! on every input, so the window is settled from there exactly when it is from
//! its own start. One read lies lower: a run in ONCE [a,b] also reads its
//! first beta, which can lie below the key's first read. The history drops
//! that beta's timestamp only once the beta's window has closed inside the
//! settled prefix, with every position in it taken into the run; the read then
//! finds no timestamp, and the run reads its last beta alone. The cut is the
//! core's `PastHistoryCut`, which the SINCE family shares (it files its starts
//! as computed).

use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast as OnceSeq;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_clean::{dated_at_or_below, ts_bounds, DueClean, DueSeq, DueStates, PastHistoryCut};
use crate::operators::due_windows::DueWindows;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::{SettledCut, TimedView};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime;

/// The first time point that can carry a timestamp of at least `ts`: the one
/// after the last time point dated below it. The time points below the pruned
/// history are settled for good on every input and no stored run reaches into
/// them (`PastHistoryCut`), so the first one kept stands in for them.
pub(crate) fn first_carrying(obs_seq: &mut ObservationSequence, ts: usize) -> usize {
    let kept = match obs_seq.interval_at(0) {
        InfinityIntervals::Literal(t, _)
        | InfinityIntervals::Interval(t, _, _, _)
        | InfinityIntervals::InfInterval(t, _) => t,
    };
    let Some(below) = ts.checked_sub(1) else {
        return kept;
    };
    match obs_seq.associated_upper_bound_ts(below) {
        InfinityIntervalsReturn::Literal(tp) => (tp + 1).max(kept),
        _ => kept,
    }
}

/// The first time point dated past timestamp `ts`; unknown until one is, which
/// can happen once a time point is dated `ts + 1` or later.
fn dated_past(obs_seq: &mut ObservationSequence, ts: usize) -> Finish {
    match obs_seq.associated_lower_bound_ts(ts + 1) {
        InfinityIntervalsReturn::Literal(tp) => Finish::At(tp),
        _ => Finish::Unknown { wake: ts + 1 },
    }
}

/// The lowest time point whose beta can reach position `reach - 1` under a
/// window ending at `b`, and so merge into a run that starts at `reach`.
fn reach_start(obs_seq: &mut ObservationSequence, reach: usize, b: usize) -> usize {
    match reach.checked_sub(1) {
        None => 0,
        Some(below) => {
            let ts = ts_bounds(obs_seq, below).0;
            first_carrying(obs_seq, ts.saturating_sub(b))
        }
    }
}

/// The due window of the run a visit removes first (see the module doc).
fn window_of(seq: &dyn OnceSeq, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
    let b = seq.window_end()?;
    let (reach, death) = seq.first_due()?;
    let mut start = reach_start(obs_seq, reach, b);
    // A parked beta, once placed, can start a run that merges into this one.
    if let Some(parked) = seq.first_parked() {
        start = start.min(reach_start(obs_seq, parked + 1, b));
    }
    let finish = match ts_bounds(obs_seq, death) {
        (_, Some(ts_hi)) => dated_past(obs_seq, ts_hi + b),
        (ts_lo, None) => Finish::Unknown { wake: ts_lo + b + 1 },
    };
    Some(DueWindow { start, finish })
}

impl DueSeq for dyn OnceSeq {
    /// The rule at the last dated time point of the settled stretch: every run
    /// it drops left the window before that time point, so its window lies in
    /// the stretch. The window the key was filed under only scheduled the
    /// visit: the stretch counts from the start of the current state's window
    /// when that lies lower (a change of the first run that did not lower the
    /// key), so no run goes while a time point below it can still reach it.
    /// Called by the core, `from` already is that start (`DueClean::clean`
    /// computes the window again before the visit); the rule measures again
    /// for any other caller.
    fn clean_up_at(
        &mut self,
        from: usize,
        high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let high = match window_of(self, obs_seq) {
            Some(window) if window.start < from => {
                match cut.bound_from(window.start).checked_sub(1) {
                    Some(settled) if settled >= window.start => settled.min(high),
                    _ => return CleanUp::Keep,
                }
            }
            _ => high,
        };
        match dated_at_or_below(obs_seq, high) {
            Some(tp) => self.clean_below(tp, obs_seq),
            None => CleanUp::Keep,
        }
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        window_of(self, obs_seq)
    }
    fn oldest(&mut self) -> Option<usize> {
        self.min_tp()
    }
    fn first_read(&mut self) -> Option<usize> {
        first_read(self)
    }
}

/// The first time point whose timestamp the key's runs and parked betas still
/// need, apart from those of their window's start: the deciding beta of the
/// first run (`first_due`), its last, or the first parked beta. A run reads
/// the timestamps of the betas it keeps; a parked beta reads its own to be
/// placed. A merged run in ONCE [0,b] keeps its last beta only. One in ONCE
/// [a,b] also keeps its first, whose timestamp it needs only while that
/// beta's window is open. The history drops only timestamps more than b
/// below that of a settled time point (`PastHistoryCut`), and every time
/// point up to that one has its timestamp: once the history no longer holds
/// the first beta, its window has closed with every position in it
/// timestamped and taken into the run. A time point below the kept history
/// reads as one without a timestamp, and the run then reads its last beta
/// alone.
fn first_read(seq: &dyn OnceSeq) -> Option<usize> {
    let (_, death) = seq.first_due()?;
    Some(seq.first_parked().map_or(death, |parked| parked.min(death)))
}

/// What can move a key's window down: its first run and its first parked
/// beta (`touched`).
pub(crate) type Mark = (Option<(usize, usize)>, Option<usize>);

pub(crate) fn mark(seq: &dyn OnceSeq) -> Mark {
    (seq.first_due(), seq.first_parked())
}

/// Whether the change from `before` to `after` can have moved the window down.
fn moved_down(before: Mark, after: Mark) -> bool {
    let run = match (before.0, after.0) {
        (Some((reach, death)), Some((r, d))) => r < reach || d < death,
        (None, Some(_)) => true,
        _ => false,
    };
    let parked = match (before.1, after.1) {
        (Some(p0), Some(p)) => p < p0,
        (None, Some(_)) => true,
        _ => false,
    };
    run || parked
}

/// Clean-up of a bounded ONCE operator through due windows (module doc).
pub(crate) struct OnceDue {
    windows: DueWindows<PastHistoryCut>,
}

impl OnceDue {
    /// For a bounded window.
    pub(crate) fn new(interval: TimeInterval) -> Self {
        debug_assert!(!interval.is_infinite(), "once due: unbounded window");
        Self { windows: DueWindows::new(DueClean::new(interval), PastHistoryCut::new(interval)) }
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.windows.register_time(time);
    }

    /// A new key holds its first betas: file it under the window of its first
    /// run.
    pub(crate) fn file(&mut self, key: Vec<Constant>, seq: &dyn OnceSeq, obs_seq: &mut ObservationSequence) {
        let window = window_of(seq, obs_seq).map(|w| self.windows.filed(w, first_read(seq)));
        self.windows.file(key, window);
    }

    /// The key's state changed (betas inserted, or an update placed parked
    /// ones); `before` is its mark from before. When its first run or parked
    /// beta moved down, the key's window moves down with it.
    pub(crate) fn touched(
        &mut self,
        key: &Vec<Constant>,
        before: Mark,
        seq: &dyn OnceSeq,
        obs_seq: &mut ObservationSequence,
    ) {
        if !moved_down(before, mark(seq)) {
            return;
        }
        if let Some(window) = window_of(seq, obs_seq) {
            self.windows.lower(key, self.windows.filed(window, first_read(seq)));
        }
    }

    /// A time point was dated with `ts`: file the keys whose window end can
    /// have become known.
    pub(crate) fn dated(
        &mut self,
        ts: usize,
        betas: &mut impl DueStates<dyn OnceSeq>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.windows.dated(ts, betas, obs_seq);
    }

    /// Visit the keys whose window the settled set of the inputs covers, the
    /// time input's and the data input's (`view`), then prune the timestamp
    /// history below what any window or live time point still reads.
    pub(crate) fn clean(
        &mut self,
        view: &TimedView,
        betas: &mut impl DueStates<dyn OnceSeq>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.windows.clean(view, betas, obs_seq);
    }

    /// `clean` under the frontiers `fs`, the time input's first, for the
    /// tests, which drive the passes from raw frontiers.
    #[cfg(test)]
    pub(crate) fn clean_frontiers(
        &mut self,
        fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
        betas: &mut impl DueStates<dyn OnceSeq>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.windows.clean_frontiers(fs, betas, obs_seq);
    }

    /// Number of keys held; equals the operator's key count between cleans.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.windows.len()
    }

    /// The window `key` is filed under, for the tests.
    #[cfg(test)]
    pub(crate) fn filed_window(&self, key: &Vec<Constant>) -> Option<DueWindow> {
        self.windows.filed_window(key)
    }
}

#[cfg(test)]
mod once_due_tests {
    use super::{mark, OnceDue};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open};
    use crate::operators::due_clean::ts_bounds;
    use crate::operators::data_structures::observation_sequence::{
        InfinityIntervals, ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
        init_overlap_free_past_once, OverlapFreeSequencesPast,
    };
    use crate::operators::past_temporal::past_shared_functionalities::{
        once_relevant_range_0_b_special, once_relevant_range_a_b_special,
    };
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::operators::framework::temporal::PendingSweep;
    use crate::operators::framework::DatedOrder;
    use crate::operators::temporal_shared_functions::with_undated_neighbours;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TDataTime;
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::Range;

    type Betas = HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>>;

    /// A ONCE [a,b] key store driven as `once_agg` drives it, next to a store
    /// that never forgets: both record the positions each key emits.
    struct Op {
        interval: TimeInterval,
        due: OnceDue,
        betas: Betas,
        all: Betas,
        obs: ObservationSequence,
        /// key -> emitted positions, with the multiplicity of each
        emitted: BTreeMap<i64, BTreeMap<usize, usize>>,
        reference: BTreeMap<i64, BTreeMap<usize, usize>>,
        most: usize,
    }

    impl Op {
        fn new(a: usize, b: usize) -> Self {
            Self {
                interval: TimeInterval::new(a, TS::new(b)),
                due: OnceDue::new(TimeInterval::new(a, TS::new(b))),
                betas: HashMap::default(),
                all: HashMap::default(),
                obs: ObservationSequence::init(),
                emitted: BTreeMap::new(),
                reference: BTreeMap::new(),
                most: 0,
            }
        }

        fn record(out: &mut BTreeMap<i64, BTreeMap<usize, usize>>, key: i64, ranges: Vec<Range<usize>>) {
            let seen = out.entry(key).or_default();
            for r in ranges {
                for p in r {
                    *seen.entry(p).or_insert(0) += 1;
                }
            }
        }

        /// Date `tp` with `ts` and run the time walk over every key (with the
        /// undated time points next to `tp`, as `once_agg` does).
        fn date(&mut self, tp: usize, ts: usize) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            self.obs.insert(tp, ts);
            if let Some(range) = self.band(tp, ts) {
                self.sweep(range);
            }
            self.due.dated(ts, &mut self.betas, &mut self.obs);
        }

        /// The time messages `msgs` ((tp, ts)) of one activation, swept once
        /// over the hull of their bands, each band read right after its
        /// message named its timestamp; the due windows learn the highest
        /// timestamp before or after the sweep (`order`).
        fn activation(&mut self, msgs: &[(usize, usize)], order: DatedOrder) {
            let mut pending = PendingSweep::default();
            for &(tp, ts) in msgs {
                self.due.register_time(&TDataTime::TimePoint(tp));
                self.obs.insert(tp, ts);
                let band = self.band(tp, ts);
                pending.add(band, ts);
            }
            let Some((band, ts)) = pending.take() else {
                return;
            };
            if order == DatedOrder::BeforeWalk {
                self.due.dated(ts, &mut self.betas, &mut self.obs);
            }
            if let Some(range) = band {
                self.sweep(range);
            }
            if order == DatedOrder::AfterWalk {
                self.due.dated(ts, &mut self.betas, &mut self.obs);
            }
        }

        /// The band of the time message at `tp` with `ts`.
        fn band(&mut self, tp: usize, ts: usize) -> Option<Range<usize>> {
            if self.interval.get_start() == 0 {
                once_relevant_range_0_b_special(ts, self.interval, &mut self.obs, tp)
            } else {
                once_relevant_range_a_b_special(ts, self.interval, &mut self.obs, tp)
            }
            .map(|range| with_undated_neighbours(range, tp, &self.obs))
        }

        /// The update of every key over `range`, each key told when its
        /// window moved down (`touched`), and of the store that never
        /// forgets.
        fn sweep(&mut self, range: Range<usize>) {
            for (key, seq) in self.betas.iter_mut() {
                let before = mark(seq.as_ref());
                let vals = seq.update(&mut self.obs, range.clone());
                self.due.touched(key, before, seq.as_ref(), &mut self.obs);
                Self::record(&mut self.emitted, key_of(key), vals);
            }
            for (key, seq) in self.all.iter_mut() {
                let vals = seq.update(&mut self.obs, range.clone());
                Self::record(&mut self.reference, key_of(key), vals);
            }
        }

        /// The positions every key emitted, once each or not.
        fn positions(&self) -> BTreeMap<i64, BTreeSet<usize>> {
            self.emitted
                .iter()
                .map(|(k, s)| (*k, s.keys().copied().collect::<BTreeSet<usize>>()))
                .filter(|(_, s)| !s.is_empty())
                .collect()
        }

        /// A beta for key `k` at `tp`.
        fn beta(&mut self, k: i64, tp: usize) {
            self.insert(k, tp, true);
        }

        /// A beta for key `k` at `tp` whose key is not told (`touched`): its
        /// filed window stays as it was.
        fn beta_untold(&mut self, k: i64, tp: usize) {
            self.insert(k, tp, false);
        }

        fn insert(&mut self, k: i64, tp: usize, tell: bool) {
            self.due.register_time(&TDataTime::TimePoint(tp));
            let key = vec![Int(k)];
            let interval = self.interval;
            let is_new = !self.betas.contains_key(&key);
            let seq = self.betas.entry(key.clone()).or_insert_with(|| init_overlap_free_past_once(interval));
            let before = mark(seq.as_ref());
            let vals = seq.insert_beta(tp, &mut self.obs);
            if is_new {
                self.due.file(key.clone(), seq.as_ref(), &mut self.obs);
            } else if tell {
                self.due.touched(&key, before, seq.as_ref(), &mut self.obs);
            }
            Self::record(&mut self.emitted, k, vals);
            let seq = self.all.entry(key).or_insert_with(|| init_overlap_free_past_once(interval));
            let vals = seq.insert_beta(tp, &mut self.obs);
            Self::record(&mut self.reference, k, vals);
        }

        /// `live` is live on the time input and the data input alike.
        fn clean(&mut self, live: &[(usize, usize)]) {
            let f = frontier(live);
            self.due.clean_frontiers(&[f.borrow(), f.borrow()], &mut self.betas, &mut self.obs);
            assert_eq!(self.due.len(), self.betas.len());
            self.most = self.most.max(self.betas.len());
        }

        /// Every key emitted each position once, the same as the store that
        /// never forgets.
        fn check_emitted(&self) {
            for (k, seen) in &self.emitted {
                for (p, n) in seen {
                    assert_eq!(*n, 1, "key {k} emitted position {p} {n} times");
                }
            }
            let positions = |m: &BTreeMap<i64, BTreeMap<usize, usize>>| -> BTreeMap<i64, BTreeSet<usize>> {
                m.iter()
                    .map(|(k, s)| (*k, s.keys().copied().collect()))
                    .filter(|(_, s): &(i64, BTreeSet<usize>)| !s.is_empty())
                    .collect()
            };
            assert_eq!(positions(&self.emitted), positions(&self.reference));
        }
    }

    fn key_of(key: &Vec<Constant>) -> i64 {
        match key[0] {
            Int(k) => k,
            _ => unreachable!(),
        }
    }

    /// A new key at every time point while time point 0 stays live in an
    /// island: the keys whose window lies above it leave once their windows
    /// settle, so the store stays bounded however long the trace. Only the
    /// keys a late beta at 0 could still reach stay, and go once 0 settles.
    #[test]
    fn keys_above_a_live_island_leave_at_their_windows() {
        let b = 10;
        let mut op = Op::new(0, b);
        for tp in 1..2_000 {
            op.date(tp, tp);
            op.beta(tp as i64, tp);
            op.clean(&[(0, 0), open(tp + 1)]);
        }
        // read by b + 1 time points, a pace (5) past that, and the keys within
        // reach of time point 0 (1 to b + 2)
        assert!(op.most <= 2 * b + 10, "store reached {} keys", op.most);
        assert!(op.betas.keys().all(|k| key_of(k) <= b as i64 + 2 || key_of(k) >= 1_980));
        op.check_emitted();
        op.date(0, 0);
        op.beta(-1, 0);
        op.clean(&[open(2_000)]);
        assert!(op.betas.len() <= b + 2 + 5, "{} keys", op.betas.len());
        assert!(op.betas.keys().all(|k| key_of(k) >= 1_980));
        op.check_emitted();
    }

    /// The window reaches down: a run is held while a live time point below it
    /// can still send a beta that merges into it, so the late beta emits only
    /// the positions the run lacked. Removing the run once its own stretch had
    /// settled would emit the run's positions a second time. A run out of that
    /// time point's reach is not held by it.
    #[test]
    fn a_run_waits_for_a_live_time_point_that_can_merge_into_it() {
        let b = 5;
        let mut op = Op::new(0, b);
        for tp in 0..=60 {
            op.date(tp, tp);
        }
        // a run of betas at 21..=24, positions 21..=29, within reach of 20;
        // and one at 40..=41, out of its reach
        for tp in 21..=24 {
            op.beta(1, tp);
        }
        for tp in 40..=41 {
            op.beta(2, tp);
        }
        // 20 stays live, everything else up to 59 settles
        op.clean(&[(20, 20), open(60)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "the run went while 20 can merge into it");
        assert!(!op.betas.contains_key(&vec![Int(2)]), "a live time point out of reach held a run");
        // the late beta at 20 merges: it adds position 20 only
        op.beta(1, 20);
        op.check_emitted();
        op.clean(&[open(60)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// A run grows with a beta merging from below, and its window with it: a
    /// run at 30 emitted 30..40 (ONCE [0,10]) and could be reached from 19 up;
    /// a late beta at 25 merges and emits 25..29, so now a beta at 15 or above
    /// can reach it. While 18 is live the run stays, and a late beta there emits
    /// only what the run lacks; the run goes once 18 settles.
    #[test]
    fn a_merge_from_below_lowers_the_window_with_its_run() {
        let b = 10;
        let mut op = Op::new(0, b);
        for tp in 0..=60 {
            op.date(tp, tp);
        }
        op.beta(1, 30);
        // 18 and 25 live
        op.clean(&[(18, 18), (25, 25), open(61)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "25 can still merge into the run");
        op.beta(1, 25);
        op.clean(&[(18, 18), open(61)]);
        assert_eq!(op.betas[&vec![Int(1)]].first_due(), Some((25, 30)));
        op.beta(1, 18);
        op.check_emitted();
        op.clean(&[open(61)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// The window a key is filed under only schedules its visit: a merge the
    /// key was not told of leaves the filed window too high, and the visit
    /// still counts from the start of the current run's window. The run stays
    /// while 18 can reach it.
    #[test]
    fn a_visit_counts_from_the_current_window() {
        let b = 10;
        let mut op = Op::new(0, b);
        for tp in 0..=80 {
            op.date(tp, tp);
        }
        op.beta(1, 30);
        op.clean(&[(18, 18), (25, 25), open(61)]);
        op.beta_untold(1, 25);
        // the filed window, 19 up, is settled now
        op.clean(&[(18, 18), open(61)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "the run went while 18 can reach it");
        op.beta(1, 18);
        op.check_emitted();
        // the run's window, from 7 now, is settled
        op.clean(&[open(81)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// The settled set is the time input's and the data input's together: a
    /// window the data input has settled is held while a time point in it is
    /// live on the time input, which can still date it or owe its verdict.
    #[test]
    fn the_time_input_holds_a_window() {
        let b = 5;
        let mut op = Op::new(0, b);
        for tp in 0..=30 {
            op.date(tp, tp);
        }
        // positions 10..=15, the window [4, 16]
        op.beta(1, 10);
        let data = frontier(&[open(31)]);
        let time = frontier(&[(12, 12), open(31)]);
        op.due.clean_frontiers(&[time.borrow(), data.borrow()], &mut op.betas, &mut op.obs);
        assert!(op.betas.contains_key(&vec![Int(1)]), "the run went while 12 is live on the time input");
        let time = frontier(&[open(31)]);
        op.due.clean_frontiers(&[time.borrow(), data.borrow()], &mut op.betas, &mut op.obs);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// ONCE [a,b], a > 0: the window reaches down b from the run's first
    /// position, which lies a above its first beta. A beta at 30 emits 35..40
    /// (ONCE [5,10]); one at 27 would emit 32..37 and merge, one at 22 emits
    /// 27..32 and does not. A live 27 holds the run, a live 22 does not, until
    /// the run at 30 has merged with one at 27.
    #[test]
    fn a_b_windows_reach_down_from_the_first_position() {
        let (a, b) = (5, 10);
        let mut op = Op::new(a, b);
        for tp in 0..=80 {
            op.date(tp, tp);
        }
        op.beta(1, 30);
        op.beta(2, 30);
        op.clean(&[(27, 27), open(81)]);
        assert_eq!(op.betas.len(), 2, "a run went while 27 can merge into it");
        op.beta(1, 27);
        op.check_emitted();
        op.clean(&[(22, 22), open(81)]);
        assert!(!op.betas.contains_key(&vec![Int(2)]), "a live 22 held a run it cannot reach");
        assert!(op.betas.contains_key(&vec![Int(1)]), "the merged run went while 22 can reach it");
        op.beta(1, 22);
        op.beta(2, 22);
        op.check_emitted();
        op.clean(&[open(81)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// The window's start is closed by a time point with a timestamp: live
    /// time points still without one (11 to 19 here, their timestamps not
    /// yet come) can carry any timestamp between their neighbours', so the
    /// window reaches down past them to the last time point whose timestamp
    /// lies more than b below the run, and they hold the run. A late beta
    /// among them merges into it.
    #[test]
    fn a_live_stretch_below_without_timestamps_leaves_the_start_at_the_last_timestamp() {
        let b = 5;
        let mut op = Op::new(0, b);
        for tp in 0..=10 {
            op.date(tp, tp);
        }
        for tp in 20..=60 {
            op.date(tp, tp + 10);
        }
        // positions 20..=25 (timestamps 30 to 35)
        op.beta(1, 20);
        op.clean(&[(11, 19), open(61)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "the run went while 11 to 19 can reach it");
        // 12 gets 26: 13 to 19 lie in [26, 30], reached from 12 with 20 and 21
        op.date(12, 26);
        op.beta(1, 12);
        op.check_emitted();
        op.date(11, 11);
        op.clean(&[(13, 19), open(61)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "the run went while 13 to 19 can reach it");
        for tp in 13..=19 {
            op.date(tp, 27 + (tp - 13) / 3);
        }
        op.check_emitted();
        op.clean(&[open(61)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// The window's end is closed by a time point with a timestamp too: the
    /// key stays while no time point has a timestamp past the beta's reach,
    /// and while time points above the run without one (45 to 51, live) can
    /// still get one within the reach, even once a time point above them has
    /// a timestamp past it and has settled.
    #[test]
    fn live_time_points_above_without_timestamps_hold_the_end() {
        let b = 5;
        let mut op = Op::new(0, b);
        for tp in 0..=44 {
            op.date(tp, tp);
        }
        op.beta(1, 40);
        op.clean(&[open(45)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "no timestamp past ts 45 yet");
        // 52 is still within the beta's reach
        op.date(52, 45);
        op.check_emitted();
        op.clean(&[(45, 51), open(53)]);
        assert!(op.betas.contains_key(&vec![Int(1)]));
        op.date(53, 50);
        op.clean(&[(45, 51), open(54)]);
        assert!(op.betas.contains_key(&vec![Int(1)]), "45 to 51 can still get 44 or 45");
        for tp in 45..=51 {
            op.date(tp, 45);
        }
        op.check_emitted();
        op.clean(&[open(54)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// An older beta arriving out of order moves its key down to the older
    /// run's window, and the key is visited when that settles.
    #[test]
    fn an_older_beta_lowers_its_key() {
        let b = 10;
        let mut op = Op::new(0, b);
        for tp in 0..=80 {
            op.date(tp, tp);
        }
        op.beta(1, 50);
        op.beta(1, 5);
        // the run at 5 is read up to 15 and dropped once 16 is dated and
        // settled, long before the run at 50 goes
        op.clean(&[open(17)]);
        assert_eq!(op.betas[&vec![Int(1)]].first_due(), Some((50, 50)));
        op.clean(&[open(62)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// A run whose deciding beta is read up to timestamp t + b has an unknown
    /// window end until a time point is dated past it: the key is not due
    /// before, however much of what has a timestamp is settled.
    #[test]
    fn an_unknown_window_end_waits_for_its_date() {
        let b = 10;
        let mut op = Op::new(0, b);
        // ts = 100 + 2 * tp
        for tp in 0..=5 {
            op.date(tp, 100 + 2 * tp);
        }
        op.beta(1, 2);
        // read up to ts 114 = tp 7; nothing dated past it yet
        op.clean(&[open(6)]);
        assert_eq!(op.betas.len(), 1);
        for tp in 6..=7 {
            op.date(tp, 100 + 2 * tp);
        }
        op.clean(&[open(8)]);
        assert_eq!(op.betas.len(), 1, "no time point dated past ts 114 yet");
        op.date(8, 116);
        op.clean(&[open(8)]);
        assert_eq!(op.betas.len(), 1, "tp 8 is live: the rule cannot see the beta leave yet");
        op.clean(&[open(9)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// ONCE [a,b], a > 0: a beta that no position reaches yet is parked; a key
    /// holding only parked betas stays, and placing the beta moves the key down
    /// to its run's window.
    #[test]
    fn a_parked_beta_keeps_its_key_until_placed_and_dead() {
        let (a, b) = (3, 6);
        let mut op = Op::new(a, b);
        for tp in 0..=10 {
            op.date(tp, tp);
        }
        // a run at 9 (positions 12.. once dated) parks: nothing at ts >= 12 yet
        op.beta(1, 9);
        assert!(op.betas[&vec![Int(1)]].first_parked().is_some());
        op.clean(&[open(11)]);
        assert_eq!(op.betas.len(), 1);
        for tp in 11..=30 {
            op.date(tp, tp);
            op.clean(&[open(tp + 1)]);
        }
        // placed at 12, read up to 15, gone once 16 is settled (and paced)
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// The history is pruned below the settled prefix that every window lies
    /// above, less a window, so every stored run still finds its dates; a live
    /// island at the bottom keeps it all.
    #[test]
    fn the_history_stays_below_every_window() {
        let b = 4;
        let mut op = Op::new(0, b);
        for tp in 0..300 {
            op.date(tp, tp);
            if tp % 3 != 0 {
                op.beta((tp % 7) as i64, tp);
            }
            // tp 0 live for the first 100 time points
            let live: Vec<(usize, usize)> = if tp < 100 { vec![(0, 0), open(tp + 1)] } else { vec![open(tp + 1)] };
            op.clean(&live);
            let first = match op.obs.interval_at(0) {
                InfinityIntervals::Literal(t, _) => t,
                other => panic!("unexpected first segment {other:?}"),
            };
            if tp < 100 {
                assert_eq!(first, 0, "pruned under a live island at 0");
            }
            for seq in op.betas.values() {
                let (reach, death) = seq.first_due().unwrap();
                assert!(reach.saturating_sub(b + 1) >= first || first == 0, "run at {reach} lost its dates");
                assert!(death >= first);
            }
        }
        let first = match op.obs.interval_at(0) {
            InfinityIntervals::Literal(t, _) => t,
            _ => unreachable!(),
        };
        assert!(first > 250, "history kept from {first}");
        op.check_emitted();
    }

    /// The first time point the history keeps.
    fn first_kept(obs: &ObservationSequence) -> usize {
        match obs.interval_at(0) {
            InfinityIntervals::Literal(t, _)
            | InfinityIntervals::Interval(t, _, _, _)
            | InfinityIntervals::InfInterval(t, _) => t,
        }
    }

    /// A key with a beta at every time point has one run that never breaks:
    /// its first position, and with it its window's start, stays where the
    /// run began. Filed there, the key would keep the history from there on
    /// (a growth test measured that as ~100 bytes per time
    /// point). Its start lies inside the settled prefix, where nothing can
    /// reach the run any more, so the key is filed from the run's deciding
    /// beta, its last, and the history follows the prefix. The run is never
    /// visited, as its last beta never leaves the window. In [a,b] it keeps
    /// its first beta at 0, below the kept history, and reads its last beta
    /// alone. The run stays, and every position is emitted once.
    #[test]
    fn a_run_that_never_breaks_holds_no_history() {
        for (a, b) in [(0, 4), (2, 6)] {
            let mut op = Op::new(a, b);
            for tp in 0..400 {
                op.date(tp, tp);
                op.beta(1, tp);
                op.clean(&[open(tp + 1)]);
                if tp >= 100 {
                    let first = first_kept(&op.obs);
                    assert!(first + 4 * (b + 1) >= tp, "ONCE [{a},{b}]: history kept from {first} at {tp}");
                }
            }
            assert_eq!(op.betas.len(), 1);
            // the betas above 399 - a reach no time point with a timestamp
            // yet: they are parked
            let run = op.betas.get_mut(&vec![Int(1)]).unwrap();
            assert_eq!(run.first_due(), Some((a, 399 - a)));
            if a > 0 {
                assert_eq!(run.min_tp(), Some(0), "ONCE [{a},{b}]: the run lost its first beta");
            }
            op.check_emitted();
        }
    }

    /// ONCE [a,b]: the rule keeps a run whole until its last beta has left
    /// the window, its first beta included (`wf_Sat_pre`: the outputs start
    /// at or after the first beta). ONCE [1,3] with timestamps equal to the
    /// time points: the betas at 5 and 7 give one run, positions 6 to 10. The
    /// beta at 5 is read up to 8 and the one at 7 up to 10, so the run stays
    /// while 9 and 10 are settled, and goes once 11 is.
    #[test]
    fn an_a_b_run_keeps_its_first_beta_until_its_last_leaves() {
        let mut op = Op::new(1, 3);
        for tp in 0..=20 {
            op.date(tp, tp);
        }
        op.beta(1, 5);
        op.beta(1, 7);
        for settled in 9..=10 {
            op.clean(&[open(settled + 1)]);
            let run = op.betas.get_mut(&vec![Int(1)]).expect("the run went before its last beta left");
            assert_eq!(run.first_due(), Some((6, 7)));
            assert_eq!(run.min_tp(), Some(5), "the rule moved the run's first beta");
        }
        op.clean(&[open(12)]);
        assert!(op.betas.is_empty());
        op.check_emitted();
    }

    /// A run that arrives late from an island below a key whose last visit
    /// paced it keeps its dates until it goes. Key 2's run at 100..=105 is
    /// dropped by a visit above an island at 20 that keeps its run at 111 and
    /// paces the key; a late beta at 20 then gives it a run below, whose window
    /// settles with the island while the pace holds the key behind a second
    /// island, at 113. The key's start inside the settled prefix is filed at
    /// the late run's beta, not at the prefix's end: the history keeps that
    /// beta's date, and the run goes once 113 settles. (Filed at the prefix's
    /// end, the date would be pruned, and a run whose deciding beta has no
    /// date is never seen dead.) Key 1 never breaks; it merges the late beta
    /// at 20 without emitting anything again.
    #[test]
    fn a_late_run_below_a_paced_key_keeps_its_dates() {
        let b = 4;
        let mut op = Op::new(0, b);
        for tp in 0..=111 {
            if tp != 20 {
                op.date(tp, tp);
                op.beta(1, tp);
            }
            if (100..=105).contains(&tp) || tp == 111 {
                op.beta(2, tp);
            }
            // no pass at 110: the visit at 111 finds the run at 111 too
            if tp != 110 {
                op.clean(&[(20, 20), open(tp + 1)]);
            }
        }
        assert_eq!(op.betas[&vec![Int(2)]].first_due(), Some((111, 111)), "the visit kept the run at 111");
        // the island's lines arrive
        op.date(20, 20);
        op.beta(1, 20);
        op.beta(2, 20);
        assert_eq!(op.betas[&vec![Int(2)]].first_due(), Some((20, 20)));
        op.date(112, 112);
        op.beta(1, 112);
        op.clean(&[open(113)]);
        for tp in 113..=130 {
            op.date(tp, tp);
            op.beta(1, tp);
            op.clean(&[(113, 113), open(tp + 1)]);
            assert_eq!(ts_bounds(&op.obs, 20), (20, Some(20)), "the late run's date went at {tp}");
        }
        assert_eq!(op.betas[&vec![Int(2)]].first_due(), Some((20, 20)), "the run went while 113 holds its key");
        for tp in 131..=160 {
            op.date(tp, tp);
            op.beta(1, tp);
            op.clean(&[open(tp + 1)]);
        }
        assert!(!op.betas.contains_key(&vec![Int(2)]), "key 2 stayed: {:?}", op.betas[&vec![Int(2)]].first_due());
        assert!(first_kept(&op.obs) > 120, "history kept from {}", first_kept(&op.obs));
        op.check_emitted();
    }

    /// ONCE [2,3]. The time points 0, 1 and 3 to 7 have the timestamps 0, 1,
    /// 10, 11, 11, 12 and 13; 2 has none yet. The key's beta at 3 holds a
    /// run at 6 and 7, and its beta at 2, whose timestamp lies in [1, 10],
    /// is parked. One activation then names 2 with 7 and 8 with 14. Swept
    /// per message, the timestamp 7 wakes nothing, the sweep of 2 places the
    /// parked beta (position 3, the timestamps 9 and 10) and lowers the key
    /// to (0, 4), 4 the first time point with a timestamp past 10. Swept once
    /// for the activation, the timestamp 14 wakes the key before the sweep
    /// and files it from its state before the sweep, with every timestamp
    /// known: from 2, the first time point that can carry 10 - 3 or more, to
    /// 8, past 13; the sweep then places the parked beta, and the key's
    /// family lowers it to (2, 4). A window filed before the sweep only
    /// schedules a visit, so both emit 3, 6 and 7 once each and both go
    /// once their windows settle; the per-message filing's 0 is the
    /// leftover of a filing made with less known.
    #[test]
    fn a_key_woken_before_the_activation_sweep_is_lowered_by_it() {
        let key = vec![Int(1)];
        let mut filings = Vec::new();
        for batches in [vec![vec![(2, 7)], vec![(8, 14)]], vec![vec![(2, 7), (8, 14)]]] {
            let mut op = Op::new(2, 3);
            for (tp, ts) in [(0, 0), (1, 1), (3, 10), (4, 11), (5, 11), (6, 12), (7, 13)] {
                op.date(tp, ts);
            }
            op.beta(1, 3);
            op.beta(1, 2);
            assert_eq!(op.betas[&key].first_parked(), Some(2));
            assert_eq!(op.due.filed_window(&key), Some(DueWindow::unfinished(0, 14)));
            for batch in &batches {
                op.activation(batch, DatedOrder::BeforeWalk);
            }
            filings.push(op.due.filed_window(&key));
            op.check_emitted();
            assert_eq!(op.positions(), BTreeMap::from([(1, BTreeSet::from([3, 6, 7]))]));
            // Everything up to 4 settles: the run at 3 goes, the one at 6
            // and 7 stays.
            op.clean(&[open(5)]);
            assert_eq!(op.betas[&key].first_due().map(|(reach, _)| reach), Some(6));
            op.check_emitted();
            op.clean(&[open(9)]);
            assert!(op.betas.is_empty(), "{batches:?}: {} keys", op.betas.len());
            op.check_emitted();
        }
        assert_eq!(filings, [Some(DueWindow::new(0, 4)), Some(DueWindow::new(2, 4))]);
        assert_eq!(DueWindow::new(2, 4).finish, Finish::At(4));
    }

    /// Two stores fed the same betas and timestamps, one swept per time
    /// message and one per activation of 1 to 6 messages, under either order
    /// of the due windows' timestamp (`DatedOrder`), with one time point live
    /// and without its timestamp until the end, betas there and above the
    /// settled prefix, and the prefix cleaned as it grows: both emit what the
    /// store that never forgets emits, each position once, and both are empty
    /// once everything has settled.
    #[test]
    fn activations_clean_as_messages_do() {
        struct Lcg(u64);
        impl Lcg {
            fn below(&mut self, n: usize) -> usize {
                self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((self.0 >> 33) % n as u64) as usize
            }
        }
        for (a, b) in [(0, 3), (2, 5), (1, 1)] {
            for order in [DatedOrder::BeforeWalk, DatedOrder::AfterWalk] {
                for seed in 1..60u64 {
                    let mut rng = Lcg(seed);
                    let n = 60;
                    let mut ts = Vec::with_capacity(n + 1);
                    let mut t = 0;
                    for _ in 0..n {
                        t += [0, 1, 1, 2, 4][rng.below(5)];
                        ts.push(t);
                    }
                    // A last time point past every window, so every window
                    // ends.
                    ts.push(t + b + 1);
                    let held = 10 + rng.below(20);
                    let mut order_named: Vec<usize> = (0..n).filter(|tp| *tp != held).collect();
                    for chunk in order_named.chunks_mut(6) {
                        for i in (1..chunk.len()).rev() {
                            chunk.swap(i, rng.below(i + 1));
                        }
                    }
                    order_named.extend([held, n]);
                    let (mut messages, mut activations) = (Op::new(a, b), Op::new(a, b));
                    let mut named = vec![false; n + 1];
                    let mut next = 0;
                    while next < order_named.len() {
                        let batch: Vec<(usize, usize)> = order_named[next..(next + 1 + rng.below(6)).min(order_named.len())]
                            .iter()
                            .map(|&tp| (tp, ts[tp]))
                            .collect();
                        next += batch.len();
                        for m in &batch {
                            messages.activation(&[*m], order);
                            named[m.0] = true;
                        }
                        activations.activation(&batch, order);
                        // The settled prefix: below the first time point
                        // without a timestamp, the held time point left out
                        // while it has none.
                        let prefix = (0..=n).find(|tp| !named[*tp] && *tp != held).unwrap_or(n + 1);
                        for _ in 0..rng.below(4) {
                            let low = if rng.below(4) == 0 && !named[held] { held } else { prefix };
                            let tp = (low + rng.below(8)).min(n - 1);
                            if tp >= prefix || (tp == held && !named[held]) {
                                let k = rng.below(3) as i64;
                                messages.beta(k, tp);
                                activations.beta(k, tp);
                            }
                        }
                        let live: Vec<(usize, usize)> =
                            if !named[held] && held < prefix { vec![(held, held), open(prefix)] } else { vec![open(prefix)] };
                        for op in [&mut messages, &mut activations] {
                            op.clean(&live);
                            op.check_emitted();
                        }
                        assert_eq!(messages.positions(), activations.positions(), "ONCE [{a},{b}] {order:?} seed {seed}");
                    }
                    for op in [&mut messages, &mut activations] {
                        op.clean(&[open(n + 1)]);
                        op.check_emitted();
                        assert!(op.betas.is_empty(), "ONCE [{a},{b}] {order:?} seed {seed}: {} keys left", op.betas.len());
                    }
                    assert_eq!(messages.positions(), activations.positions());
                }
            }
        }
    }
}
