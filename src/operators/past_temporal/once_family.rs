//! ONCE as a `Family` of `TemporalOp`.
//!
//! The interval decides the rest. A bounded window's time message sweeps the
//! band its selector names (`once_message_selector`), and its keys are filed
//! under due windows (`OnceDue`). An unbounded one reaches up to the
//! message's last time point at every key, and each key's clock is bumped to
//! the highest time point named so far before its first beta goes in (see the
//! note above `once_infinite`); it has no due windows.

use std::cmp::max;
use std::ops::Range;

use crate::core::high_water::{HighWater, TimeInput};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, OverlapFreeSequencesPast,
};
use crate::operators::framework::{emitted, DueVisits, Emitted, Family};
use crate::operators::past_temporal::once_due::{self, OnceDue};
use crate::operators::past_temporal::past_operators::insert_once_record;
use crate::operators::past_temporal::past_shared_functionalities::once_message_selector;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{get_last_elem, TDataTime, TransmissionRange, Valuation};

pub(crate) struct Once {
    interval: TimeInterval,
    /// An unbounded window's clock: the time points the time messages named.
    clock: Option<HighWater<TimeInput>>,
}

impl Once {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        Once { interval, clock: interval.is_infinite().then(HighWater::default) }
    }
}

impl Family for Once {
    type State = Box<dyn OverlapFreeSequencesPast>;
    type Swept = Range<usize>;
    type Due = Option<OnceDue>;
    /// The settled set of the time input and the data input.
    const INPUTS: InputSet = InputSet::ALPHA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_past_once(self.interval)
    }

    fn on_time_message(&mut self, m: &TimeMessage) {
        if let Some(clock) = &mut self.clock {
            clock.name_range(m.lo, m.hi);
        }
    }

    /// A bounded window: the time points the message's timestamps bound. An
    /// unbounded one: up to the message's last time point.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.interval.is_infinite() {
            Some(m.hi..m.hi)
        } else {
            once_message_selector(m, self.interval, obs)
        }
    }

    fn on_date(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        _m: &TimeMessage,
        band: Range<usize>,
        due: &mut Self::Due,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        let Some(due) = due else {
            return emitted(key, state.update(obs, band));
        };
        let before = once_due::mark(state.as_ref());
        let verdicts = state.update(obs, band);
        // Placing a parked beta can start a run ahead of the key's first.
        due.touched(key, before, state.as_ref(), obs);
        emitted(key, verdicts)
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

    fn on_fact(
        &self,
        _port: Port,
        key: &Valuation,
        _tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        due: &mut Self::Due,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        if let Some(clock) = &self.clock {
            state.set_max_tp(max(clock.highest().unwrap_or(0), get_last_elem(&ranges)));
        }
        let Some(due) = due else {
            return emitted(key, insert_once_record(state.as_mut(), self.interval, &ranges, obs));
        };
        let before = once_due::mark(state.as_ref());
        let verdicts = state.insert_betas(&ranges, obs);
        match entry {
            Entry::New => due.file(key.clone(), state.as_ref(), obs),
            // An older beta can arrive after the key was filed.
            Entry::Existing => due.touched(key, before, state.as_ref(), obs),
        }
        emitted(key, verdicts)
    }
}

/// A bounded ONCE's due windows; an unbounded one has none.
impl DueVisits<Box<dyn OverlapFreeSequencesPast>> for Option<OnceDue> {
    fn register_time(&mut self, time: &TDataTime) {
        if let Some(due) = self {
            due.register_time(time);
        }
    }

    fn dated(
        &mut self,
        ts: usize,
        store: &mut KeyedStore<Valuation, Box<dyn OverlapFreeSequencesPast>>,
        obs: &mut ObservationSequence,
    ) {
        if let Some(due) = self {
            due.dated(ts, store, obs);
        }
    }

    fn clean(
        &mut self,
        view: &TimedView,
        store: &mut KeyedStore<Valuation, Box<dyn OverlapFreeSequencesPast>>,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        if let Some(due) = self {
            due.clean(view, store, obs);
        }
        Vec::new()
    }
}
