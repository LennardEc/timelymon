//! NOT UNTIL as a `Family` of `TemporalOp`, over a window with an end or
//! without one.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! reaches no key: the operator resolves its pending betas after every
//! activation's input (`resolve`), walking the agenda (the keys with a pending
//! beta, each at its earliest) up to the left operand's settled cut, whose eos
//! is the highest time point the data records hold. An alpha changes no
//! subscriber, so it cannot move its key's slot. A later beta can re-derive a
//! position an earlier one already gave, so every verdict passes the key's
//! dedup records first (`NotUntilDue`); a record goes once no beta can derive
//! it again: b after it for a bounded window, up to the key's first alpha
//! after it for an unbounded one.

use std::borrow::Cow;
use std::ops::Range;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    init_overlap_free_future_neg_until, OverlapFreePartialSequencesFuture,
};
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::DueWindows;
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::future_temporal::future_operators::dedup_new_ranges;
use crate::operators::future_temporal::until_due::{dedup_window, unbounded_dedup_window};
use crate::operators::quantifiers::dedup_store::{AmortisedWalk, DedupStore};
use crate::operators::skipped_sweep::SweepState;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::{SettledView, TimedView};
use crate::state::agenda::{AgendaSlot, Banded, Stale};
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct NotUntil {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
    /// The sink reads membership: each beta's reach is told once, when
    /// everything below it is complete (`future_neg_until::membership`), and
    /// the beta leaves; nothing is extended, deduplicated or filed under a
    /// due window.
    membership: bool,
}

impl NotUntil {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotUntil { interval, rhs_key, membership: false }
    }

    /// For a sink that reads membership.
    pub(crate) fn membership(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotUntil { membership: true, ..Self::new(interval, rhs_key) }
    }

    /// The due windows of NOT UNTIL, paced by one timestamp (the operator
    /// resolves its pending betas at every activation, so dead state costs
    /// time), with its dedup records.
    pub(crate) fn due(&self) -> NotUntilDue {
        NotUntilDue {
            windows: DueWindows::new(DueClean::new(self.interval).swept(), HistoryCut::new(self.interval)),
            emitted: DedupStore::with_policy(AmortisedWalk::default()),
            b: (!self.interval.is_infinite()).then(|| self.interval.get_raw_end()),
            rhs_key: self.rhs_key.clone(),
            boxed: self.interval.get_start() > 0,
            membership: self.membership,
            work: 0,
            kept: 0,
        }
    }
}

/// NOT UNTIL's due windows and the records of what each tuple was emitted at
/// (Finding 15: a later beta re-derives positions an earlier one certified,
/// and verdicts are a set per time point). A record is dropped once its own
/// window is settled, by a walk over all records that runs once as many
/// records and intervals were added as the last one kept.
pub(crate) struct NotUntilDue {
    windows: DueWindows<Option<HistoryCut>>,
    emitted: DedupStore<AmortisedWalk>,
    /// The window's end; `None` for an unbounded window.
    b: Option<usize>,
    /// The key of a beta (`NotUntil::rhs_key`): with an unbounded window a
    /// record's window ends at an alpha of its tuple's key.
    rhs_key: Projection,
    /// The window starts above 0: a record's window takes in timestamp boxes.
    boxed: bool,
    /// The membership mode: the windows and the records stay unused, and a
    /// sweep drops the keys left with nothing once the work since the last
    /// one reaches the keys it kept.
    membership: bool,
    work: usize,
    kept: usize,
}

impl NotUntilDue {
    /// The positions of `verdicts` not yet emitted for `tuple`, recorded now.
    fn dedup(&mut self, tuple: &Valuation, verdicts: Vec<Range<usize>>) -> Vec<Range<usize>> {
        dedup_new_ranges(&mut self.emitted, tuple, verdicts)
    }
}

type NotUntilState = Box<dyn OverlapFreePartialSequencesFuture>;

/// A NOT UNTIL key is never swept, so it rejects no band.
impl Banded for dyn OverlapFreePartialSequencesFuture {
    fn band_reject(&self, _lo: usize, _hi: usize) -> bool {
        false
    }
}

/// A NOT UNTIL key is never swept; were it, the check would compare its slot
/// and every subscriber's extent.
impl SweepState for NotUntilState {
    type State = (Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), subscribers)
    }
}

impl Family for NotUntil {
    type State = NotUntilState;
    type Due = NotUntilDue;
    type Swept = ();
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_future_neg_until(self.interval)
    }

    fn moves_slot(&self, port: Port) -> bool {
        port == Port::Beta
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
    }

    fn on_fact<K: Sink>(
        &self,
        port: Port,
        key: &Valuation,
        tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        // The membership mode: a fact only goes into the key; the resolve
        // tells what it makes hold once everything below it is complete.
        if self.membership {
            cx.due.work += 1;
            match port {
                Port::Alpha => {
                    state.insert_alphas(&ranges, cx.obs);
                }
                Port::Beta => {
                    state.insert_betas(tuple, &ranges, cx.obs);
                }
            }
            return;
        }
        match port {
            // A new key is filed under its window; an existing key now holds a
            // presence that the betas above it read.
            Port::Alpha => {
                let arrived = state.insert_alphas(&ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.windows.file(key.clone(), state.key_window(cx.obs));
                } else if let Some(window) = arrived.and_then(|tp| state.alpha_window(tp, cx.obs)) {
                    cx.due.windows.lower(key, window);
                }
            }
            // A new key is filed under its window; an older beta can arrive
            // after a key was filed, and a beta serves the positions before
            // it: lower by the subscriber's window.
            Port::Beta => {
                let verdicts = state.insert_betas(tuple, &ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.windows.file(key.clone(), state.key_window(cx.obs));
                } else if let Some(window) = state.subscriber_window(tuple, cx.obs) {
                    cx.due.windows.lower(key, window);
                }
                let verdicts = cx.due.dedup(tuple, verdicts);
                cx.put(tuple.clone(), verdicts);
            }
        }
    }

    /// `compute_sats` admits an entry only when its position is settled on
    /// the alpha plane, per record; the walk visits the keys anchored below
    /// the open tail, so a key above a straggler stretch is considered at all.
    ///
    /// In the membership mode the keys with a beta below the complete prefix
    /// (A, C and the timestamps; every input closed: everything) tell its
    /// reach and forget it, and the alphas below the prefix but the last. Once
    /// the work since the last sweep reaches the keys it kept, the keys left
    /// with nothing go.
    fn resolve<K: Sink>(&self, store: &mut KeyedStore<Valuation, Self::State>, cx: &mut Cx<'_, Self::Due, K>) {
        if self.membership {
            let floors = cx.ports.iter().map(SettledView::floor).chain([cx.clocks.time_view.floor()]);
            let complete = floors.flatten().min();
            if complete != Some(0) {
                store.walk_through(complete.map_or(usize::MAX, |c| c - 1), Stale::Drop, |_, state| {
                    for (tuple, holding) in state.tell_below(complete, cx.obs) {
                        cx.add_membership(&tuple, holding);
                    }
                    if let Some(c) = complete {
                        state.forget_alphas_below(c);
                    }
                });
            }
            if cx.due.work >= cx.due.kept.max(1024) {
                cx.due.work = 0;
                store.retain(|_, state| {
                    if let Some(c) = complete {
                        state.forget_alphas_below(c);
                    }
                    state.slot().is_some() || !state.alphas().holds_no_alpha()
                });
                cx.due.kept = store.len();
                // A window with an end: a reach still to come starts no lower
                // than the first time point dated at ts(c - 1) - b or later,
                // and the decided time points the sink still reads lie there
                // or above; the timestamps below go but for the dated time
                // point right below, which bounds the undated ones above it.
                let below = complete.zip(cx.due.b).and_then(|(c, b)| {
                    let (lowest, _) = c.checked_sub(1).and_then(|last| cx.obs.new_associated_interval_tp(last))?;
                    let from = lowest.checked_sub(b)?.checked_sub(1)?;
                    cx.obs.first_resolved_beyond(from)
                });
                if let Some(dated) = below.and_then(|tp| cx.obs.undated_run_below(tp).checked_sub(1)) {
                    cx.obs.clean_up_tp(dated);
                }
            }
            return;
        }
        let ports = cx.ports;
        let cut = ports[0].cut(cx.clocks.data.highest().unwrap_or(0) + 1);
        store.walk_through(cut.scan_end(), Stale::Drop, |_, state| {
            for (tuple, verdicts) in state.compute_sats(&cut, cx.obs) {
                let verdicts = cx.due.dedup(&tuple, verdicts);
                cx.put(tuple, verdicts);
            }
        });
    }

    /// An unbounded window, once the right input can deliver no more betas
    /// (`HeldRead::BetasDrained`): only the stored betas derive verdicts, none
    /// at or below the last alpha of its key up to `read`, up to which
    /// everything is settled, so that alpha is final. A key that stores a
    /// beta and no alpha up to `read` holds the capability where it is
    /// (`None`); a key that stores none holds back nothing.
    fn settled_gap(&self, store: &mut KeyedStore<Valuation, Self::State>, read: usize) -> Option<usize> {
        let mut bound = Some(read + 1);
        for (_, state) in store.iter_mut().filter(|(_, state)| state.slot().is_some()) {
            bound = bound.zip(state.has_gap(read)).map(|(bound, gap)| bound.min(gap));
            if bound.is_none() {
                break;
            }
        }
        bound
    }
}

/// In the membership mode the due windows hold no key and nothing is visited:
/// the resolve tells and forgets, and its sweep prunes.
impl DueVisits<NotUntilState> for NotUntilDue {
    fn register_time(&mut self, time: &TDataTime) {
        if !self.membership {
            self.windows.register_time(time);
        }
    }

    /// The timestamp can make the end of a window known.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, NotUntilState>, obs: &mut ObservationSequence) {
        if !self.membership {
            self.windows.dated(ts, store, obs);
        }
    }

    /// The keys whose due window the settled set covers. After a pass, each
    /// record is dropped once its own window is settled: no beta still to
    /// come derives a position of it again. With a window [a,b]
    /// (`dedup_window`), below the pruned history every such beta has
    /// arrived; with an unbounded one (`unbounded_dedup_window`) the window
    /// ends at the first alpha of the tuple's key at or after the record,
    /// and a key is never removed.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, NotUntilState>, obs: &mut ObservationSequence)
        -> Emitted {
        if self.membership {
            return Vec::new();
        }
        let Some(cut) = self.windows.clean(view, store, obs) else {
            return Vec::new();
        };
        if !self.emitted.walk_due() {
            return Vec::new();
        }
        match self.b {
            Some(b) => {
                let pruned_below = self.windows.history().as_ref().map_or(0, |p| p.pruned_below);
                self.emitted.walk(|_, emitted| {
                    emitted.retain_ranges(|first, last| last >= pruned_below && !dedup_window(obs, first, last, b).settled_in(&cut))
                });
            }
            None => {
                let boxed = self.boxed;
                self.emitted.walk(|tuple, emitted| {
                    let Some(state) = store.get_mut(&self.rhs_key.gather(tuple)) else {
                        return true;
                    };
                    let alphas = state.alphas();
                    emitted.retain_ranges(|first, last| !unbounded_dedup_window(boxed, alphas, first, last, obs).settled_in(&cut))
                });
            }
        }
        Vec::new()
    }
}

#[cfg(test)]
mod dedup_record_tests {
    use super::*;
    use std::collections::BTreeMap;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open, view_of};
    use crate::core::projection::OutOfRange;
    use crate::operators::framework::Clocks;
    use crate::operators::future_temporal::future_operators::name_record;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::output::OutputStage;
    use crate::progress::settled::TimedView;
    use crate::timeunits::TS;

    fn tuple(k: i64) -> Valuation {
        vec![Int(k), Int(k)]
    }

    /// The records of 600 tuples, each `[0, 4]`, under an unbounded window
    /// that starts at `a`, after a visit with the time points below `live`'s
    /// first settled on every input: the tuples whose key holds an alpha at 5
    /// (k % 3 == 0) have a settled window, those with an alpha at 12 or none
    /// do not.
    fn kept_after_a_visit(a: usize, live: &[(usize, usize)]) -> usize {
        let family = NotUntil::new(TimeInterval::new(a, TS::INFINITY), Projection::new(vec![0, 1], 2, OutOfRange::Skip));
        let mut due = family.due();
        let mut store = KeyedStore::new(true);
        let mut obs = ObservationSequence::init();
        for tp in 0..30 {
            obs.insert(tp, tp);
        }
        for k in 0..600 {
            store.upsert(&tuple(k), || family.new_state(), |state, _| match k % 3 {
                0 => state.insert_alpha(5, &mut obs),
                1 => state.insert_alpha(12, &mut obs),
                _ => Vec::new(),
            });
            assert_eq!(due.dedup(&tuple(k), vec![0..5]), vec![0..5]);
        }
        let f = frontier(live);
        due.clean(&TimedView::read(&[f.borrow(), f.borrow(), f.borrow()]), &mut store, &mut obs);
        due.emitted.len()
    }

    // An interval of an unbounded window's record goes once no beta can
    // derive it again: the stretch up to the key's first alpha after it is
    // settled. The intervals stayed for good, one per NOT-alpha run, so the
    // records grew with the stream.
    #[test]
    fn unbounded_records_go_once_the_stretch_to_their_alpha_is_settled() {
        for a in [0, 2] {
            assert_eq!(kept_after_a_visit(a, &[open(10)]), 400, "a = {a}");
            // a live time point inside the window: a late beta can still come
            assert_eq!(kept_after_a_visit(a, &[(3, 3), open(10)]), 600, "a = {a}");
            assert_eq!(kept_after_a_visit(a, &[open(30)]), 200, "a = {a}");
        }
    }

    // NOT UNTIL [a,*) parks every beta it inserts and passes no verdict to
    // the dedup then: that stores no record.
    #[test]
    fn a_parked_beta_stores_no_record() {
        let family = NotUntil::new(TimeInterval::new(2, TS::INFINITY), Projection::new(vec![0, 1], 2, OutOfRange::Skip));
        let mut due = family.due();
        assert!(due.dedup(&tuple(1), Vec::new()).is_empty());
        assert_eq!(due.emitted.len(), 0);
    }

    /// Every position the family puts, as it puts it: a position put twice
    /// shows twice.
    #[derive(Default)]
    struct Puts(Vec<(Valuation, usize)>);

    impl Sink for Puts {
        fn put(&mut self, _: &mut OutputStage, _: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
            self.0.extend(verdicts.into_iter().flatten().map(|tp| (tuple.clone(), tp)));
        }
    }

    /// (NOT A) UNTIL [a,*) B through the family's hooks, in an activation's
    /// order (`TemporalOp`): the facts go into their keys, then the resolve
    /// and then the due visit, whose dedup walk is made due at every visit.
    /// The timestamps equal the time points.
    struct Activations {
        family: NotUntil,
        due: NotUntilDue,
        store: KeyedStore<Valuation, NotUntilState>,
        obs: ObservationSequence,
        clocks: Clocks,
        sink: Puts,
        stage: OutputStage,
    }

    impl Activations {
        fn new(a: usize) -> Self {
            let family = NotUntil::new(TimeInterval::new(a, TS::INFINITY), Projection::new(vec![0, 1], 2, OutOfRange::Skip));
            let mut obs = ObservationSequence::init();
            for tp in 0..30 {
                obs.insert(tp, tp);
            }
            Activations {
                due: family.due(),
                family,
                store: KeyedStore::new(true),
                obs,
                clocks: Clocks::default(),
                sink: Puts::default(),
                stage: OutputStage::default(),
            }
        }

        /// The fact of `tuple` at `tp` on `port`, as the data path takes it.
        fn fact(&mut self, port: Port, tuple: &Valuation, tp: usize) {
            let ranges = vec![TransmissionRange::Single(tp)];
            name_record(&mut self.clocks.data, &ranges);
            let Activations { family, due, store, obs, clocks, sink, stage } = self;
            let mut cx = Cx::new(obs, due, clocks, &[], sink, stage);
            let key = family.store_key(port, tuple);
            let insert = |state: &mut NotUntilState, entry| family.on_fact(port, &key, tuple, state, entry, ranges, &mut cx);
            if family.moves_slot(port) {
                store.upsert(&key, || family.new_state(), insert);
            } else {
                store.upsert_keeping_slot(&key, || family.new_state(), insert);
            }
        }

        /// The end of an activation that left the time points `live` live
        /// on every input.
        fn end(&mut self, live: &[(usize, usize)]) {
            let f = frontier(live);
            let ports = [view_of(live), view_of(live)];
            let Activations { family, due, store, obs, clocks, sink, stage } = self;
            family.resolve(store, &mut Cx::new(obs, due, clocks, &ports, sink, stage));
            due.emitted.make_walk_due();
            let converted = due.clean(&TimedView::read(&[f.borrow(), f.borrow(), f.borrow()]), store, obs);
            Cx::new(obs, due, clocks, &ports, sink, stage).put_all(converted);
            store.check_coherent("NOT UNTIL");
        }

        /// The positions put for `tuple`, each with how often it was put.
        fn puts(&self, tuple: &Valuation) -> BTreeMap<usize, usize> {
            let mut puts = BTreeMap::new();
            for (_, tp) in self.sink.0.iter().filter(|(t, _)| t == tuple) {
                *puts.entry(*tp).or_default() += 1;
            }
            puts
        }

        /// The earliest beta or run `key` holds.
        fn slot(&mut self, key: &Valuation) -> Option<usize> {
            self.store.get_mut(key).and_then(|state| state.slot())
        }
    }

    /// Each of `tps` once.
    fn once(tps: impl IntoIterator<Item = usize>) -> BTreeMap<usize, usize> {
        tps.into_iter().map(|tp| (tp, 1)).collect()
    }

    // [2,*), A at 0 and 12: the betas at 5, 8 and 12 derive [1,3], [1,6] and
    // [1,10]. The run of each is final once placed and goes, so a later beta
    // of the NOT-alpha run derives its positions again, and only the dedup
    // record holds them back. The record's interval stays while a time point
    // of its window [1,12] is live, the alpha's own included (the beta at 12
    // still reads the run below it), and goes once the window is settled.
    // The beta at 12 comes in the activation that settles the window: the
    // resolve passes its positions through the record before the visit.
    #[test]
    fn a_record_holds_back_what_a_later_beta_of_its_run_derives_again() {
        let (mut op, t) = (Activations::new(2), tuple(1));
        op.fact(Port::Alpha, &t, 0);
        op.fact(Port::Alpha, &t, 12);
        op.fact(Port::Beta, &t, 5);
        op.end(&[open(6)]);
        assert_eq!(op.puts(&t), once(1..=3));
        assert_eq!(op.slot(&t), None, "the run of 5 is final and gone");
        // a live time point inside the window
        op.end(&[(8, 8), open(12)]);
        assert_eq!(op.due.emitted.len(), 1);
        op.fact(Port::Beta, &t, 8);
        // the window's end, the alpha, live
        op.end(&[open(12)]);
        assert_eq!(op.puts(&t), once(1..=6));
        assert_eq!(op.due.emitted.len(), 1);
        op.fact(Port::Beta, &t, 12);
        op.end(&[open(13)]);
        assert_eq!(op.puts(&t), once(1..=10));
        assert_eq!(op.due.emitted.len(), 0, "the window [1,12] is settled");
        // past the alpha a beta reaches back to 13 only
        op.fact(Port::Beta, &t, 15);
        op.end(&[open(16)]);
        assert_eq!(op.puts(&t), once((1..=10).chain([13])));
    }

    // [2,*), A at 15, betas at 4 and 10, time point 3 live. The beta at 10
    // derives [4,8], down to the live stretch, and the record's window
    // [4,15] is settled, so its interval goes while the beta at 4 still
    // waits for 3. That beta can witness only positions at least 2 below its
    // own, below the interval: once 3 is settled it gives [0,2], the run of
    // 10 reaches down to 0, and every position comes once.
    #[test]
    fn a_beta_waiting_at_the_first_time_point_derives_only_below_it() {
        let (mut op, t) = (Activations::new(2), tuple(1));
        op.fact(Port::Alpha, &t, 15);
        op.fact(Port::Beta, &t, 10);
        op.fact(Port::Beta, &t, 4);
        op.end(&[(3, 3), open(16)]);
        assert_eq!(op.puts(&t), once(4..=8));
        assert_eq!(op.slot(&t), Some(4), "the beta at 4 waits");
        assert_eq!(op.due.emitted.len(), 0, "the window [4,15] is settled");
        op.end(&[open(16)]);
        assert_eq!(op.puts(&t), once(0..=8));
        assert_eq!(op.slot(&t), None);
    }
}
