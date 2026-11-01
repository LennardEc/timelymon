//! ONCE as a `Family` of `TemporalOp`.
//!
//! A time message sweeps the band its selector names (`once_message_selector`:
//! for an unbounded window, every key up to the message's last time point).
//! A bounded window's keys are filed under due windows (`OnceDue`); an
//! unbounded one has none. With `clock_bump` (the unbounded ONCE, and the
//! ONCE aggregation), each key's clock is raised to the highest time point
//! the time messages named before a record goes in (see the note above
//! `once_infinite`).
//!
//! A window [a,*), a > 0: a key whose output has not started waits for the
//! timestamp a above its earliest beta's (`OverlapFreeSequencesPast::opens_at`).
//! Once a visit found that no timestamp known reaches it, the key leaves the
//! agenda (`wait`) and is filed under it (`WakeIndex`); it comes back when a
//! timestamp reaches it, before the sweep that follows the timestamp (that of
//! its message, or of the activation that names it), or when a beta of it
//! arrives. The sweeps it misses only raise its clock, and the message that
//! brings it back names a time point above every one named before:
//! timestamps never decrease, and every timestamp known was below the
//! opening when the key left. So its own sweep, whose band ends at the
//! highest time point its activation named, raises the clock as far as the
//! missed ones would have, and the key emits what it would have.
//!
//! Asked (`Once::asked`): a sink asks where ONCE holds (`Family::holds`)
//! instead of being told, as the other operand of `A AND NOT ONCE_I B` asks at
//! its facts' time points. A key then keeps its betas' time points alone
//! (`AskedBetas`) and answers off them and the timestamps; no time message
//! sweeps it, and it emits nothing. A bounded window's keys are filed under
//! the same due windows, which leave a key once its first beta is out of
//! reach of every question still to come (the operator counts as settled
//! only what the sink no longer owes, `TemporalOp::visit`).

use std::cmp::max;
use std::ops::Range;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::asked_betas::AskedBetas;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, OverlapFreeSequencesPast,
};
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::once_due::{self, OnceDue};
use crate::operators::past_temporal::past_operators::{insert_once_record, resolved_ts};
use crate::operators::past_temporal::past_shared_functionalities::once_message_selector;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::state::wake::WakeIndex;
use crate::timeunits::TimeInterval;
use crate::types::{get_last_elem, TDataTime, TransmissionRange, Valuation};

pub(crate) struct Once {
    interval: TimeInterval,
    clock_bump: bool,
    /// A sink asks where ONCE holds (module doc).
    asked: bool,
}

impl Once {
    pub(crate) fn new(interval: TimeInterval, clock_bump: bool) -> Self {
        Once { interval, clock_bump, asked: false }
    }

    /// For a sink that asks where ONCE holds: no clock, no sweep.
    pub(crate) fn asked(interval: TimeInterval) -> Self {
        Once { interval, clock_bump: false, asked: true }
    }
}

type OnceState = Box<dyn OverlapFreeSequencesPast>;

/// What a ONCE keeps besides its keys: a bounded window's due windows, the
/// keys of a window [a,*), a > 0, that wait out of the agenda for a timestamp
/// to open their window, or nothing ([0,*)).
pub(crate) enum OnceKeys {
    Windows(OnceDue),
    Waiting(WakeIndex<Valuation>),
    Unbounded,
}

impl OnceKeys {
    pub(crate) fn of(interval: TimeInterval) -> Self {
        if !interval.is_infinite() {
            OnceKeys::Windows(OnceDue::new(interval))
        } else if interval.get_start() > 0 {
            OnceKeys::Waiting(WakeIndex::new())
        } else {
            OnceKeys::Unbounded
        }
    }
}

impl Family for Once {
    type State = OnceState;
    type Due = OnceKeys;
    type Swept = Range<usize>;
    /// The settled set of the time input and the data input.
    const INPUTS: InputSet = InputSet::ALPHA;
    /// A key's update reads its band and the timestamps known alone.
    const SWEEPS_BAND_ALONE: bool = true;

    fn new_state(&self) -> Self::State {
        if self.asked {
            return Box::new(AskedBetas::new(self.interval));
        }
        init_overlap_free_past_once(self.interval)
    }

    /// An asked key changes with no time message.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.asked {
            return None;
        }
        once_message_selector(m, self.interval, obs)
    }

    fn on_band<K: Sink>(&self, key: &Valuation, state: &mut Self::State, band: Range<usize>, cx: &mut Cx<'_, Self::Due, K>) {
        let verdicts = match cx.due {
            OnceKeys::Windows(due) => {
                let before = once_due::mark(state.as_ref());
                let verdicts = state.update(cx.obs, band);
                // Placing a parked beta can start a run ahead of the key's first.
                due.touched(key, before, state.as_ref(), cx.obs);
                verdicts
            }
            OnceKeys::Waiting(waiting) => {
                let verdicts = state.update(cx.obs, band);
                // A key that found nothing and waits for a timestamp leaves
                // the agenda until one reaches its opening.
                if verdicts.is_empty() {
                    if let Some(opening) = state.opens_at(cx.obs).filter(|o| cx.obs.highest_timestamp().map_or(true, |ts| ts < *o)) {
                        state.wait(Some(opening));
                        waiting.file(opening, key.clone());
                    }
                }
                verdicts
            }
            OnceKeys::Unbounded => state.update(cx.obs, band),
        };
        cx.put(key, verdicts);
    }

    /// A key still waiting emits nothing, however far its clock goes.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_left_out(&self, key: &Valuation, state: &mut Self::State, _band: Range<usize>, obs: &mut ObservationSequence) {
        state.check_waiting(key, obs);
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
        if self.clock_bump {
            state.set_max_tp(max(cx.clocks.time.highest().unwrap_or(0), get_last_elem(&ranges)));
        }
        // A waiting key comes back to the agenda: the beta can open earlier.
        if let OnceKeys::Waiting(waiting) = &mut *cx.due {
            if state.waits().is_some() {
                state.wait(None);
                waiting.unfile(key);
            }
        }
        let OnceKeys::Windows(due) = &mut *cx.due else {
            let verdicts = insert_once_record(state.as_mut(), self.interval, &ranges, cx.obs);
            cx.put(key, verdicts);
            return;
        };
        let before = once_due::mark(state.as_ref());
        let verdicts = state.insert_betas(&ranges, cx.obs);
        match entry {
            Entry::New => due.file(key.clone(), state.as_ref(), cx.obs),
            // An older beta can arrive after the key was filed.
            Entry::Existing => due.touched(key, before, state.as_ref(), cx.obs),
        }
        cx.put(key, verdicts);
    }

    /// Asked: whether ONCE holds for `tuple` at `tp`, off its key's betas. A
    /// valuation without a key has no beta kept: none came, or the clean-up
    /// dropped those no question from here on reads. Then ONCE does not hold,
    /// which a window that reads timestamps tells only at a time point with
    /// its timestamp.
    fn holds(&self, store: &mut KeyedStore<Valuation, Self::State>, tuple: &Valuation, tp: usize, obs: &mut ObservationSequence) -> Option<bool> {
        match store.get_mut(tuple) {
            Some(state) => state.holds_at(tp, obs),
            None if self.interval.is_infinite() && self.interval.get_start() == 0 => Some(false),
            None => resolved_ts(obs, tp).map(|_| false),
        }
    }
}

/// A bounded ONCE's due windows; an unbounded one has none. A window [a,*),
/// a > 0: a timestamp brings the keys it opens back to the agenda, before the
/// sweep that follows it.
impl DueVisits<OnceState> for OnceKeys {
    fn register_time(&mut self, time: &TDataTime) {
        if let OnceKeys::Windows(due) = self {
            due.register_time(time);
        }
    }

    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, OnceState>, obs: &mut ObservationSequence) {
        match self {
            OnceKeys::Windows(due) => due.dated(ts, store, obs),
            OnceKeys::Waiting(waiting) => {
                for key in waiting.wake(ts) {
                    store.retain_key(&key, |state| {
                        if state.waits().is_some_and(|opening| opening <= ts) {
                            state.wait(None);
                        }
                        true
                    });
                }
            }
            OnceKeys::Unbounded => {}
        }
    }

    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, OnceState>, obs: &mut ObservationSequence)
        -> Emitted {
        if let OnceKeys::Windows(due) = self {
            due.clean(view, store, obs);
        }
        Vec::new()
    }
}

#[cfg(test)]
mod waiting_keys_tests {
    use super::*;
    use crate::operators::framework::hooks::Hooks;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::state::agenda::AgendaSlot;
    use crate::timeunits::TS;
    use std::collections::BTreeMap;

    // ONCE [5,*); the timestamps of 0..=7 are 0, 1, 2, 4, 5, 6, 7, 8. Key 1's
    // beta at 1 opens its window at timestamp 6: the sweep of 2 finds nothing
    // and no timestamp known reaches 6, so the key leaves the walk, waiting
    // for 6. A timestamp of 6 brings it back before its sweep, which emits.
    // Key 2's beta at 3 waits for 9 likewise; a late beta at 2 brings it back
    // at once (the beta can open earlier), and the next sweep files it under
    // 7. Each position is put once, where the betas make ONCE hold in the
    // whole trace.
    #[test]
    fn a_key_whose_window_cannot_open_yet_leaves_the_walk() {
        let interval = TimeInterval::new(5, TS::INFINITY);
        let mut hooks = Hooks::new(Once::new(interval, true), OnceKeys::of(interval));
        let ts = [0, 1, 2, 4, 5, 6, 7, 8];
        let (k1, k2) = (vec![Int(1)], vec![Int(2)]);
        let waits = |hooks: &mut Hooks<Once>, key: &Valuation| {
            let state = hooks.store.get_mut(key).expect("the key is held");
            assert_eq!(state.slot().is_none(), state.waits().is_some(), "a key leaves the agenda while it waits");
            state.waits()
        };
        hooks.time(TimeMessage::point(0, ts[0]));
        hooks.time(TimeMessage::point(1, ts[1]));
        hooks.fact(Port::Alpha, &k1, 1);
        assert_eq!(waits(&mut hooks, &k1), None, "only a sweep that finds nothing lets a key wait");
        hooks.time(TimeMessage::point(2, ts[2]));
        assert_eq!(waits(&mut hooks, &k1), Some(6));
        assert_eq!(hooks.store.lowest_slot(), None, "the agenda files no key");
        hooks.time(TimeMessage::point(3, ts[3]));
        hooks.fact(Port::Alpha, &k2, 3);
        hooks.time(TimeMessage::point(4, ts[4]));
        assert_eq!((waits(&mut hooks, &k1), waits(&mut hooks, &k2)), (Some(6), Some(9)));
        hooks.fact(Port::Alpha, &k2, 2);
        assert_eq!(waits(&mut hooks, &k2), None, "a beta brings its key back");
        hooks.time(TimeMessage::point(5, ts[5]));
        assert_eq!((waits(&mut hooks, &k1), waits(&mut hooks, &k2)), (None, Some(7)));
        hooks.time(TimeMessage::point(6, ts[6]));
        hooks.time(TimeMessage::point(7, ts[7]));
        assert_eq!((waits(&mut hooks, &k1), waits(&mut hooks, &k2)), (None, None));
        let holds = |betas: &[usize], i: usize| betas.iter().any(|j| *j <= i && ts[i] - ts[*j] >= 5);
        let expected: BTreeMap<(Valuation, usize), usize> = [(&k1, &[1][..]), (&k2, &[2, 3][..])]
            .into_iter()
            .flat_map(|(k, betas)| (0..8).filter(move |i| holds(betas, *i)).map(move |i| ((k.clone(), i), 1)))
            .collect();
        assert_eq!(hooks.put.0, expected);
    }

    // The case above with the time messages read four activations at a time
    // and swept once each, over the hull of their bands
    // (`SweepMode::Activation`): 0 and 1, key 1's beta, 2 and 3, key 2's
    // beta, 4, key 2's late beta, then 5, 6 and 7. Key 1 waits for 6 after
    // the sweep of 2 and 3 (no timestamp known reaches 6), key 2 for 9 after
    // that of 4; the late beta brings key 2 back, and the timestamp 8 of the
    // last activation brings key 1 back before its sweep. Each position is
    // put once, where the betas make ONCE hold in the whole trace.
    #[test]
    fn a_key_whose_window_cannot_open_yet_leaves_the_activation_walk() {
        let interval = TimeInterval::new(5, TS::INFINITY);
        let mut hooks = Hooks::new(Once::new(interval, true), OnceKeys::of(interval));
        let ts = [0, 1, 2, 4, 5, 6, 7, 8];
        let (k1, k2) = (vec![Int(1)], vec![Int(2)]);
        let waits = |hooks: &mut Hooks<Once>, key: &Valuation| {
            let state = hooks.store.get_mut(key).expect("the key is held");
            assert_eq!(state.slot().is_none(), state.waits().is_some(), "a key leaves the agenda while it waits");
            state.waits()
        };
        let messages = |tps: std::ops::RangeInclusive<usize>| tps.map(|tp| TimeMessage::point(tp, ts[tp])).collect::<Vec<_>>();
        hooks.activation(&messages(0..=1));
        hooks.fact(Port::Alpha, &k1, 1);
        assert_eq!(waits(&mut hooks, &k1), None, "only a sweep that finds nothing lets a key wait");
        hooks.activation(&messages(2..=3));
        assert_eq!(waits(&mut hooks, &k1), Some(6));
        assert_eq!(hooks.store.lowest_slot(), None, "the agenda files no key");
        hooks.fact(Port::Alpha, &k2, 3);
        hooks.activation(&messages(4..=4));
        assert_eq!((waits(&mut hooks, &k1), waits(&mut hooks, &k2)), (Some(6), Some(9)));
        hooks.fact(Port::Alpha, &k2, 2);
        assert_eq!(waits(&mut hooks, &k2), None, "a beta brings its key back");
        hooks.activation(&messages(5..=7));
        assert_eq!((waits(&mut hooks, &k1), waits(&mut hooks, &k2)), (None, None));
        let holds = |betas: &[usize], i: usize| betas.iter().any(|j| *j <= i && ts[i] - ts[*j] >= 5);
        let expected: BTreeMap<(Valuation, usize), usize> = [(&k1, &[1][..]), (&k2, &[2, 3][..])]
            .into_iter()
            .flat_map(|(k, betas)| (0..8).filter(move |i| holds(betas, *i)).map(move |i| ((k.clone(), i), 1)))
            .collect();
        assert_eq!(hooks.put.0, expected);
    }
}

#[cfg(test)]
mod asked_tests {
    use super::*;
    use crate::operators::framework::hooks::Hooks;
    use crate::progress::settled::SettledView;
    use crate::operators::skipped_sweep::SweepState;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TS;
    use timely::progress::Antichain;

    fn rng_of(seed: u64) -> impl FnMut(usize) -> usize {
        let mut x = seed | 1;
        move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        }
    }

    /// An asked ONCE: no time message changes a key (none is swept, and a
    /// key has no clock), nothing is ever put, and once every timestamp is
    /// known `holds` is ONCE at every time point, for keys with betas and
    /// for valuations without a key. Betas come out of order, before and
    /// after their time messages.
    #[test]
    fn an_asked_once_is_never_swept_and_answers_from_its_betas() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base());
        let windows = [
            TimeInterval::new(0, TS::new(3)),
            TimeInterval::new(2, TS::new(5)),
            TimeInterval::new(1, TS::new(1)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(2, TS::INFINITY),
        ];
        for _ in 0..200 {
            let interval = windows[rng(windows.len())];
            let n = 2 + rng(20);
            let mut ts = Vec::with_capacity(n);
            let mut clock = 0;
            for _ in 0..n {
                ts.push(clock);
                clock += rng(3);
            }
            let mut hooks = Hooks::new(Once::asked(interval), OnceKeys::of(interval));
            let mut betas: Vec<(i64, usize)> = Vec::new();
            for tp in 0..n {
                let before: Vec<_> = hooks.store.iter_mut().map(|(k, s)| (k.clone(), s.sweep_state())).collect();
                hooks.time(TimeMessage::point(tp, ts[tp]));
                let after: Vec<_> = hooks.store.iter_mut().map(|(k, s)| (k.clone(), s.sweep_state())).collect();
                assert_eq!(before, after, "the time message of {tp} changed a key");
                for _ in 0..rng(3) {
                    let (x, at) = (rng(3) as i64, rng(n));
                    hooks.fact(Port::Alpha, &vec![Int(x)], at);
                    betas.push((x, at));
                }
            }
            assert!(hooks.put.0.is_empty(), "an asked ONCE puts nothing");
            let (a, b) = (interval.get_start(), interval.get_raw_end());
            for x in 0..4 {
                for i in 0..n {
                    let expected = betas
                        .iter()
                        .any(|&(y, j)| y == x && j <= i && ts[i] - ts[j] >= a && (interval.is_infinite() || ts[i] - ts[j] <= b));
                    let got = hooks.family.holds(&mut hooks.store, &vec![Int(x)], i, &mut hooks.obs);
                    assert_eq!(got, Some(expected), "{interval:?}, ts {ts:?}, betas {betas:?}, ({x}) at {i}");
                }
            }
        }
    }

    /// ONCE [0,10], ts = tp, key 7 with betas at 1 and 5, the time input and
    /// the operand settled through 30, while a question at 12 is still to
    /// come. Counted as settled only below what the sink still owes (from 12
    /// on), the window of the beta at 1 (to 12, the first time point past 11)
    /// is not settled, so the key stays and the question at 12 finds the beta
    /// at 5: ONCE holds. Counted as settled to 30, the visit drops both betas,
    /// and the question would find no key.
    #[test]
    fn asked_keys_leave_once_every_question_that_reads_them_is_answered() {
        let interval = TimeInterval::new(0, TS::new(10));
        let key = vec![Int(7)];
        let fresh = || {
            let mut hooks = Hooks::new(Once::asked(interval), OnceKeys::of(interval));
            for tp in 0..=30 {
                hooks.time(TimeMessage::point(tp, tp));
                if tp == 1 || tp == 5 {
                    hooks.fact(Port::Alpha, &key, tp);
                }
            }
            hooks
        };
        let settled = Antichain::from_elem(TDataTime::open(31));
        let view = TimedView::read(&[settled.borrow(), settled.borrow()]);
        let mut capped = fresh();
        capped.clean(&view.with_live(&SettledView::scalar(12)));
        assert!(capped.store.get_mut(&key).is_some(), "the key stays while the question at 12 can read it");
        assert_eq!(capped.family.holds(&mut capped.store, &key, 12, &mut capped.obs), Some(true));
        // Once the question at 12 is answered and the owed set starts at 16,
        // the beta at 1 is out of reach of every question left; the one at 5
        // is not until the visit reaches it past 16.
        capped.clean(&view.with_live(&SettledView::scalar(16)));
        assert!(capped.store.get_mut(&key).is_some(), "the beta at 5 reaches 15");
        assert_eq!(capped.family.holds(&mut capped.store, &key, 15, &mut capped.obs), Some(true));
        assert_eq!(capped.family.holds(&mut capped.store, &key, 16, &mut capped.obs), Some(false));
        let mut uncapped = fresh();
        uncapped.clean(&view);
        assert!(uncapped.store.get_mut(&key).is_none(), "settled to 30, both betas are out of reach of 30");
        assert_eq!(uncapped.family.holds(&mut uncapped.store, &key, 30, &mut uncapped.obs), Some(false));
    }

    /// ONCE [0,10], ts = tp, key 7 with betas at 15 and 18, the time input
    /// and the operand settled through 30. The sink owes 0 (live on the
    /// asker) and everything from 40 on: no owed question reads the key, so
    /// it goes. The question at 0 reads nothing at or above 15, and one at 40
    /// or later reads timestamps from 30 on.
    #[test]
    fn an_owed_time_point_below_a_key_holds_nothing() {
        let interval = TimeInterval::new(0, TS::new(10));
        let key = vec![Int(7)];
        let mut hooks = Hooks::new(Once::asked(interval), OnceKeys::of(interval));
        for tp in 0..=30 {
            hooks.time(TimeMessage::point(tp, tp));
            if tp == 15 || tp == 18 {
                hooks.fact(Port::Alpha, &key, tp);
            }
        }
        let settled = Antichain::from_elem(TDataTime::open(31));
        let view = TimedView::read(&[settled.borrow(), settled.borrow()]);
        let owed = SettledView::read(&[Antichain::from(vec![TDataTime::TimePoint(0), TDataTime::open(40)]).borrow()]);
        hooks.clean(&view.with_live(&owed));
        assert!(hooks.store.get_mut(&key).is_none(), "no owed question reads the betas at 15 and 18");
    }

    /// The same key, with the sink owing the waiting question at 22 alone:
    /// the window of the beta at 15 ([4, 26]) holds 22, so the key stays, and
    /// ONCE holds at 22 (22 - 10 <= 18). Uncapped, the visit drops both betas
    /// and the anti-join would emit a wrong verdict at 22.
    #[test]
    fn a_waiting_question_keeps_the_betas_it_reads() {
        let interval = TimeInterval::new(0, TS::new(10));
        let key = vec![Int(7)];
        let fresh = || {
            let mut hooks = Hooks::new(Once::asked(interval), OnceKeys::of(interval));
            for tp in 0..=30 {
                hooks.time(TimeMessage::point(tp, tp));
                if tp == 15 || tp == 18 {
                    hooks.fact(Port::Alpha, &key, tp);
                }
            }
            hooks
        };
        let settled = Antichain::from_elem(TDataTime::open(31));
        let view = TimedView::read(&[settled.borrow(), settled.borrow()]);
        let owed = SettledView::read(&[Antichain::from_elem(TDataTime::TimePoint(22)).borrow()]);
        let mut capped = fresh();
        capped.clean(&view.with_live(&owed));
        assert!(capped.store.get_mut(&key).is_some(), "the question at 22 reads the beta at 18");
        assert_eq!(capped.family.holds(&mut capped.store, &key, 22, &mut capped.obs), Some(true));
        let mut uncapped = fresh();
        uncapped.clean(&view);
        assert!(uncapped.store.get_mut(&key).is_none(), "settled to 30, the visit drops both betas");
    }
}
