//! EVENTUALLY as a `Family` of `TemporalOp`, over a window with an end or
//! without one.
//!
//! A bounded window: a time message sweeps the band its selector names
//! (`eventually_message_selector`). Keys are filed under due windows: a new
//! key under its first run's window, and an existing one lowered when an
//! insert or an update moves its window marks (`window_marks`). Only [a,b]
//! parks betas.
//!
//! A window without an end has no due windows and parks nothing. [a,*) with
//! a > 0 sweeps the keys of its agenda at every sweep (the band
//! `0..0`): a key leaves it once it is complete, when no timestamp still to
//! come can give it a verdict (`OverlapFreeSequencesFuture::note_complete`),
//! and comes back with a beta later than its latest. Its timestamp history
//! goes below what the keys of the agenda and input still to come read
//! (`EventuallyDue::Open`). [0,*) neither sweeps nor, outside tp = ts, names
//! its timestamps: its update is empty, and nothing reads them. The
//! aggregation's form (`Eventually::aggregating`) names every timestamp,
//! sweeps an unbounded window by the message selector (none from 0), and
//! takes an unbounded window's record by its last beta.

use std::ops::Range;

use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq, TimestampLookup};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
    init_overlap_free_future_eventually, OverlapFreeSequencesFuture,
};
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::{DueWindows, OpenHistory};
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::future_temporal::eventually_due::{file_or_lower, window_marks};
use crate::operators::future_temporal::future_shared_functionalities::eventually_message_selector;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Stale;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{get_last_elem, TDataTime, TransmissionRange, Valuation};

pub(crate) struct Eventually {
    interval: TimeInterval,
    /// Whether a time message names its timestamps (`Family::reads_timestamps`).
    names: bool,
    /// The aggregation's form (`aggregating`).
    aggregates: bool,
}

impl Eventually {
    /// EVENTUALLY over `interval`; `tp_eq_ts` under `--tp-eq-ts`.
    pub(crate) fn new(interval: TimeInterval, tp_eq_ts: bool) -> Self {
        let bounded = !interval.is_infinite();
        Eventually {
            interval,
            names: bounded || interval.get_start() != 0 || tp_eq_ts,
            aggregates: false,
        }
    }

    /// EVENTUALLY over `interval` under an aggregation.
    pub(crate) fn aggregating(interval: TimeInterval) -> Self {
        Eventually { interval, names: true, aggregates: true }
    }

    /// Whether a key leaves the agenda once complete: a window [a,*), a > 0.
    fn completes(&self) -> bool {
        self.interval.is_infinite() && self.interval.get_start() > 0
    }

    /// The due windows of a bounded EVENTUALLY, the history cut of [a,*),
    /// a > 0, or nothing ([0,*)).
    pub(crate) fn due(&self) -> EventuallyDue {
        if !self.interval.is_infinite() {
            EventuallyDue::Windows(DueWindows::new(DueClean::new(self.interval), OpenHistory::new(HistoryCut::new(self.interval))))
        } else if self.completes() {
            EventuallyDue::Open(HistoryCut::reaching_back(self.interval.get_start()))
        } else {
            EventuallyDue::Unbounded
        }
    }

    /// After an insert or an update of `key`'s state, whose window marks were
    /// `marks`: a new key is filed under its first run's window, an existing
    /// one whose marks moved is lowered.
    fn refile(
        &self,
        key: &Valuation,
        state: &EventuallyState,
        is_new: bool,
        marks: Option<usize>,
        due: &mut EventuallyDue,
        obs: &mut ObservationSequence,
    ) {
        let EventuallyDue::Windows(due) = due else {
            return;
        };
        if is_new || window_marks(state.as_ref()) != marks {
            file_or_lower(due.agenda(), key, is_new, state.as_ref(), obs);
        }
    }
}

type EventuallyState = Box<dyn OverlapFreeSequencesFuture>;

/// What an EVENTUALLY keeps besides its keys: a bounded window's due windows
/// and history, the history cut of a window [a,*), a > 0, or nothing.
pub(crate) enum EventuallyDue {
    Windows(DueWindows<OpenHistory>),
    /// The history goes below what the keys of the agenda (those not
    /// complete) read, and what input still to come reads
    /// (`HistoryCut::reaching_back`); a complete key reads nothing until a
    /// later beta, which input still to come brings.
    Open(HistoryCut),
    Unbounded,
}

impl Family for Eventually {
    type State = EventuallyState;
    type Due = EventuallyDue;
    type Swept = Range<usize>;
    /// The settled set of the time input and the data input.
    const INPUTS: InputSet = InputSet::ALPHA;
    /// A key's update reads its band and the timestamps known alone.
    const SWEEPS_BAND_ALONE: bool = true;

    fn new_state(&self) -> Self::State {
        init_overlap_free_future_eventually(self.interval)
    }

    fn reads_timestamps(&self) -> bool {
        self.names
    }

    /// A bounded window: the time points without a timestamp next to the
    /// message's, whose betas can be placed now. A window without an end:
    /// every key above a start of 0, none from 0.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.interval.is_infinite() && !self.aggregates {
            return (self.interval.get_start() != 0).then_some(0..0);
        }
        let selected = eventually_message_selector(m, self.interval, obs);
        selected.filter(|_| !(self.interval.is_infinite() && self.interval.get_start() == 0))
    }

    /// An update can place a parked beta ahead of the key's first run: the key
    /// moves to its window.
    fn on_band<K: Sink>(&self, key: &Valuation, state: &mut Self::State, band: Range<usize>, cx: &mut Cx<'_, Self::Due, K>) {
        let marks = window_marks(state.as_ref());
        let verdicts = state.update(cx.obs, band);
        self.refile(key, state, false, marks, cx.due, cx.obs);
        if self.completes() {
            state.note_complete(cx.obs);
        }
        cx.put(key.clone(), verdicts);
    }

    /// A complete key gives nothing for the band.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_left_out(&self, key: &Valuation, state: &mut Self::State, band: Range<usize>, obs: &mut ObservationSequence) {
        state.check_complete(key, band, obs);
    }

    fn sweep(
        &self,
        state: &mut Self::State,
        _m: &TimeMessage,
        band: Range<usize>,
        obs: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        state.update(obs, band)
    }

    /// An older beta can arrive after the key was filed and lowers it.
    fn on_fact<K: Sink>(
        &self,
        _port: Port,
        key: &Valuation,
        _tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        let marks = window_marks(state.as_ref());
        // The aggregation takes an unbounded window's record by its last beta.
        let verdicts = if self.aggregates && self.interval.is_infinite() {
            state.insert_beta(get_last_elem(&ranges), cx.obs)
        } else {
            state.insert_betas(&ranges, cx.obs)
        };
        self.refile(key, state, entry == Entry::New, marks, cx.due, cx.obs);
        if self.completes() {
            state.note_complete(cx.obs);
        }
        cx.put(key.clone(), verdicts);
    }
}

/// A bounded EVENTUALLY's due windows; [a,*), a > 0, prunes its history after
/// every activation; [0,*) has nothing.
impl DueVisits<EventuallyState> for EventuallyDue {
    fn register_time(&mut self, time: &TDataTime) {
        if let EventuallyDue::Windows(due) = self {
            due.register_time(time);
        }
    }

    /// A window end waiting for this timestamp can be known now.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, EventuallyState>, obs: &mut ObservationSequence) {
        if let EventuallyDue::Windows(due) = self {
            due.dated(ts, store, obs);
        }
    }

    /// A slot is a time point, never a timestamp, so the truncation of the
    /// timestamps by time point cannot orphan it. [a,*): the history goes
    /// below what the keys of the agenda read (`reads_from`), and below what
    /// input still to come reads, read off the settled stretch from time
    /// point 0; nothing goes once nothing is live. The agenda files every key
    /// that is not complete at the top slot, so the walk over it from slot 0
    /// visits each of them. Under the identity lookup (tp = ts) the history
    /// holds no timestamps, and the store no agenda.
    fn clean(
        &mut self,
        view: &TimedView,
        store: &mut KeyedStore<Valuation, EventuallyState>,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        match self {
            EventuallyDue::Windows(due) => {
                due.clean(view, store, obs);
                debug_assert_eq!(due.len(), store.len(), "due windows: key count desync");
            }
            EventuallyDue::Open(history) if obs.lookup() != TimestampLookup::Identity => {
                if let Some(floor) = view.floor() {
                    let mut unread = usize::MAX;
                    store.walk_band(0, 0, Stale::Abort, "eventually", |_, state| unread = unread.min(state.reads_from()));
                    if let Some(bound) = history.bound_reading(unread, &view.cut(floor + 1), obs) {
                        obs.clean_up_tp(bound);
                    }
                }
            }
            EventuallyDue::Open(_) | EventuallyDue::Unbounded => {}
        }
        Vec::new()
    }
}

#[cfg(test)]
mod open_keys_tests {
    use super::*;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open};
    use crate::operators::data_structures::observation_sequence::InfinityIntervals;
    use crate::operators::framework::hooks::Hooks;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::state::agenda::AgendaSlot;
    use crate::timeunits::TS;
    use std::collections::BTreeMap;

    fn eventually(a: usize) -> Hooks<Eventually> {
        let family = Eventually::new(TimeInterval::new(a, TS::INFINITY), false);
        let due = family.due();
        Hooks::new(family, due)
    }

    /// The due visit once every time point below `live` is settled: where the
    /// history is cut.
    fn clean(hooks: &mut Hooks<Eventually>, live: usize) -> usize {
        let f = frontier(&[open(live)]);
        hooks.clean(&TimedView::read(&[f.borrow(), f.borrow()]));
        let EventuallyDue::Open(history) = &hooks.due else { unreachable!("[a,*), a > 0, cuts its history") };
        history.pruned_below
    }

    fn slot(hooks: &mut Hooks<Eventually>, key: &Valuation) -> Option<usize> {
        hooks.store.get_mut(key).expect("the key is held").slot()
    }

    /// Each key's positions, each put once, where EVENTUALLY [a,*) holds by
    /// its betas `betas` in the whole trace whose timestamps `ts` gives, up
    /// to `n`.
    fn expected(betas: &[(&Valuation, &[usize])], a: usize, ts: impl Fn(usize) -> usize, n: usize) -> BTreeMap<(Valuation, usize), usize> {
        let holds = |betas: &[usize], i: usize| betas.iter().any(|j| *j >= i && ts(*j) - ts(i) >= a);
        betas.iter().flat_map(|(k, js)| (0..n).filter(|i| holds(js, *i)).map(move |i| (((*k).clone(), i), 1)).collect::<Vec<_>>()).collect()
    }

    // EVENTUALLY [3,*), ts = tp. A key leaves the walk once it is complete:
    // its beta at 20 has its timestamp, and the time point after those it
    // covers, 18, lies within a of it. It comes back with a later beta, at
    // 35, whose timestamp is not known yet, and leaves again once that is
    // known. Each position is put once.
    #[test]
    fn a_complete_key_leaves_the_walk_until_a_later_beta() {
        let mut hooks = eventually(3);
        let key = vec![Int(1)];
        for tp in (0..=15).chain([30]) {
            hooks.time(TimeMessage::point(tp, tp));
        }
        hooks.fact(Port::Alpha, &key, 20);
        assert!(slot(&mut hooks, &key).is_some(), "the beta at 20 waits for its timestamp");
        for tp in 16..20 {
            hooks.time(TimeMessage::point(tp, tp));
        }
        assert!(slot(&mut hooks, &key).is_some(), "the beta at 20 waits for its timestamp");
        hooks.time(TimeMessage::point(20, 20));
        assert_eq!(slot(&mut hooks, &key), None, "complete at 20's timestamp");
        assert_eq!(hooks.store.lowest_slot(), None, "the agenda files no key");
        for tp in 21..30 {
            hooks.time(TimeMessage::point(tp, tp));
        }
        hooks.fact(Port::Alpha, &key, 35);
        assert!(slot(&mut hooks, &key).is_some(), "a later beta brings the key back");
        for tp in 31..=35 {
            hooks.time(TimeMessage::point(tp, tp));
        }
        assert_eq!(slot(&mut hooks, &key), None, "complete at 35's timestamp");
        assert_eq!(hooks.put.0, expected(&[(&key, &[20, 35])], 3, |tp| tp, 36));
    }

    // The case above with the time messages read several per activation and
    // swept once each, over the hull of their bands
    // (`SweepMode::Activation`): the key leaves the walk once the
    // activation that names 20's timestamp is swept, comes back with the
    // beta at 35, and leaves again with the activation that names 35's
    // timestamp. Each position is put once.
    #[test]
    fn a_complete_key_leaves_the_activation_walk_until_a_later_beta() {
        let mut hooks = eventually(3);
        let key = vec![Int(1)];
        let messages = |tps: &mut dyn Iterator<Item = usize>| tps.map(|tp| TimeMessage::point(tp, tp)).collect::<Vec<_>>();
        hooks.activation(&messages(&mut (0..=15).chain([30])));
        hooks.fact(Port::Alpha, &key, 20);
        assert!(slot(&mut hooks, &key).is_some(), "the beta at 20 waits for its timestamp");
        hooks.activation(&messages(&mut (16..20)));
        assert!(slot(&mut hooks, &key).is_some(), "the beta at 20 waits for its timestamp");
        hooks.activation(&messages(&mut (20..25)));
        assert_eq!(slot(&mut hooks, &key), None, "complete at 20's timestamp");
        assert_eq!(hooks.store.lowest_slot(), None, "the agenda files no key");
        hooks.activation(&messages(&mut (25..30)));
        hooks.fact(Port::Alpha, &key, 35);
        assert!(slot(&mut hooks, &key).is_some(), "a later beta brings the key back");
        hooks.activation(&messages(&mut (31..=35)));
        assert_eq!(slot(&mut hooks, &key), None, "complete at 35's timestamp");
        assert_eq!(hooks.put.0, expected(&[(&key, &[20, 35])], 3, |tp| tp, 36));
    }

    // EVENTUALLY [7,*), ts(tp) = tp + tp/3. Key 1 gets a beta at 100 while
    // only 0..=50 and 120 have their timestamps, and covers what the lower
    // bound of its timestamp reaches; key 2's beta at 10 is complete at
    // once. The timestamps up to 298 then come without a sweep of key 1 (the
    // time path would sweep it at each; the due visit must not rely on
    // that): the cut stays below what key 1 still reads, though complete key
    // 2 reads less. The sweep of 299's timestamp then has key 1 read the
    // timestamps up to its beta's, less a, and complete; the next visit cuts
    // the history up to what input still to come reads, from the end of the
    // settled stretch, 293. A beta at 296 reads only above the cut. Each
    // key's positions are those of its betas in the whole trace, each put
    // once.
    #[test]
    fn the_cut_keeps_what_the_open_keys_read_and_then_moves() {
        let a = 7;
        let ts = |tp: usize| tp + tp / 3;
        let mut hooks = eventually(a);
        let (k1, k2, k3) = (vec![Int(1)], vec![Int(2)], vec![Int(3)]);
        for tp in (0..=50).chain([120]) {
            hooks.obs.name(&TimeMessage::point(tp, ts(tp)));
        }
        hooks.fact(Port::Alpha, &k1, 100);
        hooks.fact(Port::Alpha, &k2, 10);
        assert_eq!(slot(&mut hooks, &k2), None, "key 2 is complete");
        let held = hooks.store.get_mut(&k1).expect("the key is held").reads_from();
        assert!((1..50).contains(&held), "key 1 reads from {held}");
        for tp in (51..299).filter(|tp| *tp != 120) {
            hooks.obs.name(&TimeMessage::point(tp, ts(tp)));
        }
        let pruned = clean(&mut hooks, 294);
        assert!(pruned < held, "the history went below {pruned}, key 1 reads from {held}");
        hooks.time(TimeMessage::point(299, ts(299)));
        assert_eq!(hooks.store.lowest_slot(), None, "key 1 is complete");
        let pruned = clean(&mut hooks, 294);
        let input = (0..300).find(|tp| ts(*tp) >= ts(293) - a).unwrap();
        assert_eq!(pruned, input - 1, "the cut lies below what input still to come reads");
        assert!(matches!(hooks.obs.interval_at(0), InfinityIntervals::Literal(first, _) if first == pruned));
        hooks.fact(Port::Alpha, &k3, 296);
        assert_eq!(hooks.put.0, expected(&[(&k1, &[100]), (&k2, &[10]), (&k3, &[296])], a, ts, 300));
    }

    /// EVENTUALLY [a,b] through its due windows, two stores fed the same
    /// betas and timestamps: one swept per time message, one per activation
    /// of 1 to 6 messages, the time points named shuffled within windows of
    /// six, one time point live and without its timestamp until the end,
    /// betas at and above the settled prefix and there, and the prefix
    /// cleaned as it grows. After every step neither put a position twice,
    /// whatever either put holds in the whole trace, and the sweep per
    /// activation put at least what the sweeps per message put; once
    /// everything is named and settled, both put exactly what holds.
    #[test]
    fn bounded_activations_clean_as_messages_do() {
        struct Lcg(u64);
        impl Lcg {
            fn below(&mut self, n: usize) -> usize {
                self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((self.0 >> 33) % n as u64) as usize
            }
        }
        for (a, b) in [(0, 3), (2, 5), (1, 1)] {
            for seed in 1..60u64 {
                let mut rng = Lcg(seed);
                let n = 60;
                let mut ts = Vec::with_capacity(n + 1);
                let mut t = 0;
                for _ in 0..n {
                    t += [0, 1, 1, 2, 4][rng.below(5)];
                    ts.push(t);
                }
                // A last time point past every window, so every window ends.
                ts.push(t + b + 1);
                let held = 10 + rng.below(20);
                let mut order: Vec<usize> = (0..n).filter(|tp| *tp != held).collect();
                for chunk in order.chunks_mut(6) {
                    for i in (1..chunk.len()).rev() {
                        chunk.swap(i, rng.below(i + 1));
                    }
                }
                order.extend([held, n]);
                let interval = TimeInterval::new(a, TS::FINITE(b));
                let new = || {
                    let family = Eventually::new(interval, false);
                    let due = family.due();
                    Hooks::new(family, due)
                };
                let (mut messages, mut activations) = (new(), new());
                let mut betas: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
                let mut log: Vec<String> = Vec::new();
                let mut named = vec![false; n + 1];
                let mut next = 0;
                let ctx = |seed: u64| format!("EVENTUALLY [{a},{b}] seed {seed}");
                while next < order.len() {
                    let batch: Vec<TimeMessage> = order[next..(next + 1 + rng.below(6)).min(order.len())]
                        .iter()
                        .map(|&tp| TimeMessage::point(tp, ts[tp]))
                        .collect();
                    next += batch.len();
                    log.push(format!("reads {:?}", batch.iter().map(|m| (m.lo, m.ts_hi())).collect::<Vec<_>>()));
                    for m in &batch {
                        messages.time(m.clone());
                        named[m.lo] = true;
                    }
                    activations.activation(&batch);
                    // The settled prefix: below the first time point without a
                    // timestamp, the held time point left out while it has none.
                    let prefix = (0..=n).find(|tp| !named[*tp] && *tp != held).unwrap_or(n + 1);
                    for _ in 0..rng.below(4) {
                        let low = if rng.below(4) == 0 && !named[held] { held } else { prefix };
                        let tp = (low + rng.below(8)).min(n - 1);
                        if tp >= prefix || (tp == held && !named[held]) {
                            let k = rng.below(3) as i64;
                            betas.entry(k).or_default().push(tp);
                            log.push(format!("beta {k}@{tp}"));
                            messages.fact(Port::Alpha, &vec![Int(k)], tp);
                            activations.fact(Port::Alpha, &vec![Int(k)], tp);
                        }
                    }
                    let live: Vec<(usize, usize)> =
                        if !named[held] && held < prefix { vec![(held, held), open(prefix)] } else { vec![open(prefix)] };
                    let f = frontier(&live);
                    log.push(format!("clean {live:?}"));
                    for hooks in [&mut messages, &mut activations] {
                        hooks.clean(&TimedView::read(&[f.borrow(), f.borrow()]));
                        assert!(hooks.put.0.values().all(|n| *n == 1), "{}: a position put twice", ctx(seed));
                    }
                    let truth = expected_bounded(&betas, a, b, &ts, n);
                    for hooks in [&messages, &activations] {
                        assert!(hooks.put.0.keys().all(|p| truth.contains_key(p)), "{}: a position that does not hold", ctx(seed));
                    }
                    assert!(messages.put.0.keys().all(|p| activations.put.0.contains_key(p)), "{}: the activation sweep lacks a position", ctx(seed));
                }
                let f = frontier(&[open(n + 1)]);
                let truth = expected_bounded(&betas, a, b, &ts, n);
                for (which, hooks) in [("per message", &mut messages), ("per activation", &mut activations)] {
                    hooks.clean(&TimedView::read(&[f.borrow(), f.borrow()]));
                    assert_eq!(hooks.put.0, truth, "{} {which}: at the end, {log:?}", ctx(seed));
                }
            }
        }
    }

    /// Each key's positions below `n`, each put once, where EVENTUALLY [a,b]
    /// holds by its betas `betas` in the whole trace whose timestamps `ts`
    /// gives.
    fn expected_bounded(betas: &BTreeMap<i64, Vec<usize>>, a: usize, b: usize, ts: &[usize], n: usize) -> BTreeMap<(Valuation, usize), usize> {
        let holds = |js: &[usize], i: usize| js.iter().any(|j| *j >= i && (a..=b).contains(&(ts[*j] - ts[i])));
        betas.iter().flat_map(|(k, js)| (0..n).filter(|i| holds(js, *i)).map(move |i| ((vec![Int(*k)], i), 1)).collect::<Vec<_>>()).collect()
    }
}
