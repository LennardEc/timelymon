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

use std::cmp::max;
use std::ops::Range;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, OverlapFreeSequencesPast,
};
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::once_due::{self, OnceDue};
use crate::operators::past_temporal::past_operators::insert_once_record;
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
}

impl Once {
    pub(crate) fn new(interval: TimeInterval, clock_bump: bool) -> Self {
        Once { interval, clock_bump }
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
        init_overlap_free_past_once(self.interval)
    }

    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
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
        cx.put(key.clone(), verdicts);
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
            cx.put(key.clone(), verdicts);
            return;
        };
        let before = once_due::mark(state.as_ref());
        let verdicts = state.insert_betas(&ranges, cx.obs);
        match entry {
            Entry::New => due.file(key.clone(), state.as_ref(), cx.obs),
            // An older beta can arrive after the key was filed.
            Entry::Existing => due.touched(key, before, state.as_ref(), cx.obs),
        }
        cx.put(key.clone(), verdicts);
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
