//! Clean-up of the SINCE, UNTIL, ONCE and EVENTUALLY operators and their
//! negated and aggregating forms through due windows (see `DueIndex`): the
//! parts the families share. A family implements `DueSeq` for its sequences
//! and files every key under the due window of the state a visit would remove
//! first: the time points that can still read or change it.
//!
//! Every key is filed when it is created and looked at only when the settled
//! set covers its window from start to finish, never by the settled prefix:
//! state above a live island is cleaned while the island stays.
//! - A bounded window counts in timestamps. A stored item's window ends at the
//!   last time point that can carry a timestamp within reach of it
//!   (`finish_by_ts`), which is known once a later time point is dated; until
//!   then the key waits for that date (`dated`). A visit paces the key: its
//!   next window reaches at least half a window, in timestamps, past the
//!   visit (one timestamp for a swept operator).
//! - An unbounded window expires nothing with time: a stored beta dies when
//!   its alpha run breaks. Windows count in time points, and a visit that
//!   removed nothing makes the key wait as long again as it has gone
//!   unchanged, so a key whose state keeps living is visited a logarithmic
//!   number of times.
//!
//! What a visit removes is decided by the sequence's clean-up rule, applied
//! under the settled set: the stretch from the key's window start to the
//! visit's `high` is settled.
//!
//! The timestamp history is a prefix structure, so it is pruned at a window
//! that starts at time point 0: up to `history_bound`, where that window is
//! settled and below every stored window. The families convert it to their
//! timestamp bounds; `HistoryPrune` does so for ONCE [a,*), whose keys never
//! die.

// The family ports file their keys through this module.
#![allow(dead_code)]

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::{DueIndex, DueWindow, Finish};
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{SettledCut, TDataTime};
use std::collections::BTreeSet;
use timely::progress::frontier::AntichainRef;

/// What a due-window visit needs from a key's state.
pub(crate) trait DueSeq {
    /// Apply the clean-up rule. Every time point from `from`, the start of
    /// the key's due window, to `high` is settled under `cut`; the rule
    /// removes only state whose window lies within that stretch.
    fn clean_up_at(
        &mut self,
        from: usize,
        high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp;
    /// The due window of the state a visit would remove first; `None` when the
    /// key holds no state and can go.
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow>;
    /// Earliest stored item; it moves when a visit removed something.
    fn oldest(&mut self) -> Option<usize>;
    /// The key's slot in the operator's time-path index; `None` when not indexed.
    fn index_slot(&mut self) -> Option<usize>;
}

/// The end of a window that reaches timestamp `ts`: the last time point that
/// can carry a timestamp at most `ts`, the one before the first time point
/// dated past it. Unknown while none is dated past it; it can become known
/// once a timestamp above `ts` is dated, which is the wake value.
pub(crate) fn finish_by_ts(obs_seq: &mut ObservationSequence, ts: usize) -> Finish {
    match obs_seq.associated_lower_bound_ts(ts + 1) {
        InfinityIntervalsReturn::Literal(tp) => Finish::At(tp.saturating_sub(1)),
        _ => Finish::Unknown { wake: ts + 1 },
    }
}

/// The start of a window that reaches back to timestamp `ts`: the first time
/// point that can carry a timestamp at least `ts`, the one after the last time
/// point dated before it, or 0 when none is.
pub(crate) fn start_by_ts(obs_seq: &mut ObservationSequence, ts: usize) -> usize {
    if ts == 0 {
        return 0;
    }
    match obs_seq.associated_upper_bound_ts(ts - 1) {
        InfinityIntervalsReturn::Literal(tp) => tp + 1,
        _ => 0,
    }
}

/// Timestamp-history pruning for ONCE [a,*), whose keys never die and so have
/// no due windows. The window `[0, high]` is settled, `high` the last time
/// point of the settled stretch from 0: a key's earliest beta at or below
/// `high`'s timestamp minus a has a settled first output, and no later beta
/// can arrive at or below it.
pub(crate) struct HistoryPrune {
    window_start: usize,
    pruned_to: usize,
}

impl HistoryPrune {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        Self { window_start: interval.get_start(), pruned_to: 0 }
    }

    /// After an activation with the settled set `cut`: the timestamp up to
    /// which the observation sequence may drop its entries, when that bound
    /// moved.
    pub(crate) fn bound(&mut self, cut: &SettledCut, obs_seq: &mut ObservationSequence) -> Option<usize> {
        let high = cut.bound_from(0).checked_sub(1)?;
        let InfinityIntervals::Literal(_, ts) = obs_seq.interval_at(high) else {
            return None;
        };
        let bound = ts.checked_sub(self.window_start + 1)?;
        if bound <= self.pruned_to {
            return None;
        }
        self.pruned_to = bound;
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
    key_ids: HashMap<Vec<Constant>, u32>,
    /// Key id -> the pacing floor of its window: the end of the stretch it
    /// waits for after its last visit (`Finish::At(0)` before the first).
    floor: Vec<Finish>,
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
        }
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
        let id = self.index.file_new(key.clone(), window, window.map_or(0, |w| w.start));
        let i = id as usize;
        if self.floor.len() <= i {
            self.floor.resize(i + 1, Finish::At(0));
        }
        self.floor[i] = Finish::At(0);
        self.key_ids.insert(key, id);
    }

    /// The key's state now includes state whose due window is `window`: an
    /// item arrived out of order, or an update moved one ahead of the key's
    /// earliest (development's `lower_to_death`, `alpha_arrived`). The key's
    /// window becomes the lowered one, still reaching its pacing floor.
    pub(crate) fn lower(&mut self, key: &Vec<Constant>, window: DueWindow) {
        let Some(&id) = self.key_ids.get(key) else {
            return;
        };
        self.index.lower(id, window.reaching(self.floor[id as usize]));
    }

    /// A time point was dated with timestamp `ts`: file the keys whose window
    /// end can have become known, with their windows computed again.
    pub(crate) fn dated<S: DueSeq + ?Sized>(
        &mut self,
        ts: usize,
        alphas: &mut HashMap<Vec<Constant>, Box<S>>,
        obs_seq: &mut ObservationSequence,
    ) {
        let mut ids = std::mem::take(&mut self.ids);
        self.index.wake(ts, &mut ids);
        for id in ids.drain(..) {
            let Some(alpha) = alphas.get_mut(self.index.key(id)) else {
                let key = self.index.release(id);
                self.key_ids.remove(&key);
                continue;
            };
            let floor = match self.floor[id as usize] {
                Finish::Unknown { wake } if wake <= ts => finish_by_ts(obs_seq, wake - 1),
                floor => floor,
            };
            self.floor[id as usize] = floor;
            let window = alpha.due_window(obs_seq);
            self.index.refile(id, window.map(|w| w.reaching(floor)));
        }
        self.ids = ids;
    }

    /// The pacing floor after a visit at `high`: half a window past `high`'s
    /// timestamp for a bounded window; for an unbounded one as far past
    /// `high` as the key has gone unchanged, or one time point when the visit
    /// removed something.
    fn floor_after(&mut self, id: u32, high: usize, removed: bool, obs_seq: &mut ObservationSequence) -> Finish {
        match self.window_end {
            Some(b) => match obs_seq.new_associated_interval_tp(high) {
                Some((ts, _)) => finish_by_ts(obs_seq, ts + self.pace_ts(b)),
                None => Finish::At(high + 1),
            },
            None => {
                let pace = if removed {
                    self.index.renew(id, high);
                    1
                } else {
                    self.index.age(id, high).max(1)
                };
                Finish::At(high + pace)
            }
        }
    }

    /// Visit the keys whose window the settled set of the inputs
    /// (`frontiers`) covers: apply the clean-up rule, drop emptied keys (also
    /// from the time-path index, when there is one) and file the survivors
    /// under their next window. Returns the settled set when a pass ran.
    pub(crate) fn clean<S: DueSeq + ?Sized>(
        &mut self,
        frontiers: &[AntichainRef<'_, TDataTime>],
        alphas: &mut HashMap<Vec<Constant>, Box<S>>,
        mut key_index: Option<&mut BTreeSet<(usize, Vec<Constant>)>>,
        obs_seq: &mut ObservationSequence,
    ) -> Option<SettledCut> {
        let cut = self.index.settled(frontiers)?;
        let mut ids = std::mem::take(&mut self.ids);
        self.index.take_due(&cut, &mut ids);
        for id in ids.drain(..) {
            let Some(alpha) = alphas.get_mut(self.index.key(id)) else {
                let key = self.index.release(id);
                self.key_ids.remove(&key);
                continue;
            };
            let old_slot = alpha.index_slot();
            let verdict = match self.index.window(id) {
                Some(w) => {
                    let high = cut.bound_from(w.start) - 1;
                    let oldest = alpha.oldest();
                    let verdict = alpha.clean_up_at(w.start, high, &cut, obs_seq);
                    if verdict == CleanUp::Keep {
                        let removed = alpha.oldest() != oldest;
                        let floor = self.floor_after(id, high, removed, obs_seq);
                        self.floor[id as usize] = floor;
                        let window = alpha.due_window(obs_seq);
                        self.index.refile(id, window.map(|w| w.reaching(floor)));
                    }
                    verdict
                }
                // Filed holding nothing: it goes unless state arrived since.
                None => match alpha.due_window(obs_seq) {
                    None => CleanUp::CleanUp,
                    window => {
                        self.index.refile(id, window);
                        CleanUp::Keep
                    }
                },
            };
            if verdict == CleanUp::CleanUp {
                let key = self.index.release(id);
                let _ = alphas.remove(&key);
                self.key_ids.remove(&key);
                if let (Some(index), Some(slot)) = (key_index.as_deref_mut(), old_slot) {
                    index.remove(&(slot, key));
                }
                continue;
            }
            if let Some(index) = key_index.as_deref_mut() {
                let alpha = alphas.get_mut(self.index.key(id)).expect("due clean: visited key");
                let new_slot = alpha.index_slot();
                if new_slot != old_slot {
                    let key = self.index.key(id).clone();
                    if let Some(slot) = old_slot {
                        index.remove(&(slot, key.clone()));
                    }
                    if let Some(slot) = new_slot {
                        index.insert((slot, key));
                    }
                }
            }
        }
        self.ids = ids;
        Some(cut)
    }

    /// The last time point whose date no stored state reads any more: the
    /// window from time point 0 to it is settled under `cut`, and every key's
    /// due window starts after it. The families prune their timestamp history
    /// below it, less what later input at a live time point can still read.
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
}

#[cfg(test)]
mod due_clean_tests {
    use super::{finish_by_ts, start_by_ts, DueClean, DueSeq, HistoryPrune};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::operators::data_structures::observation_sequence::{
        InfinityIntervalsReturn, ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::{SettledCut, TDataTime};
    use std::collections::BTreeSet;
    use timely::progress::Antichain;

    /// A toy sequence over a bounded past window [0, b]: its betas, each read
    /// by the positions dated at most b after it. Not a family's: it only
    /// exercises the shared machinery.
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
        fn index_slot(&mut self) -> Option<usize> {
            None
        }
    }

    type Store = HashMap<Vec<Constant>, Box<Betas>>;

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
        let _ = due.clean(&[f.borrow()], store, None, obs);
    }

    /// A new key at every time point, each holding one beta, while time point
    /// 0 stays live in an island throughout: the keys above it leave once
    /// their windows settle, so the store stays bounded however long the
    /// trace.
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

    /// Dated time points: a beta's window ends before the first time point
    /// dated past its reach, unknown until that is dated. The key waits for
    /// the date, however much is settled, and falls due once the window is
    /// known and settled.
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
        clean(&mut due, &mut store, &mut obs, &[]);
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
            fn index_slot(&mut self) -> Option<usize> {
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
            let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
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
        let cut = |live: &[(usize, usize)]| SettledCut::from_frontiers(&[frontier(live).borrow()], 0);
        assert_eq!(due.history_bound(&cut(&[open(30)])), Some(29));
        assert_eq!(due.history_bound(&cut(&[open(90)])), Some(39));
        assert_eq!(due.history_bound(&cut(&[(0, 0), open(90)])), None);
        // the key at 40 goes; the bound moves to the next stored window
        clean(&mut due, &mut store, &mut obs, &[open(60)]);
        assert_eq!(store.len(), 1);
        assert_eq!(due.history_bound(&cut(&[open(90)])), Some(69));
    }

    /// Window ends and starts by timestamp, on a dated sequence with an equal
    /// run, a gap and a sentinel, and on the tp = ts sequence.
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
        let mut id = ObservationSequence::init_identity();
        id.insert(40, 40);
        assert_eq!(finish_by_ts(&mut id, 17), Finish::At(17));
        assert_eq!(start_by_ts(&mut id, 17), 17);
    }

    #[test]
    fn history_prune_for_unbounded_windows_from_a() {
        let mut prune = HistoryPrune::new(TimeInterval::new(5, TS::INFINITY));
        let mut obs = ObservationSequence::init();
        for tp in 0..=30 {
            obs.insert(tp, 100 + 2 * tp);
        }
        let cut = |live: &[(usize, usize)]| SettledCut::from_frontiers(&[frontier(live).borrow()], 0);
        // [0, 10] settled: ts 120 - 6
        assert_eq!(prune.bound(&cut(&[open(11)]), &mut obs), Some(114));
        assert_eq!(prune.bound(&cut(&[open(11)]), &mut obs), None);
        // a live island at 0 settles no window from 0
        assert_eq!(prune.bound(&cut(&[(0, 0), open(20)]), &mut obs), None);
        assert_eq!(prune.bound(&cut(&[(3, 3), open(20)]), &mut obs), None);
        assert_eq!(prune.bound(&cut(&[(13, 13), open(20)]), &mut obs), Some(118));
    }
}
