//! ONCE as a `Family` of `TemporalOp`.
//!
//! A time message sweeps the band its selector names (`once_message_selector`:
//! for an unbounded window, every key up to the message's last time point;
//! inside a LETPAST definition, `once_message_selector_in_letpast`, without the
//! time points next to a timestamp). A bounded window's keys are filed under
//! due windows (`OnceDue`); an unbounded one has none. With `clock_bump` (the
//! unbounded ONCE, and the ONCE aggregation), each key's clock is raised to
//! the highest time point the time messages named before a record goes in
//! (see the note above `once_infinite`).

use std::cmp::max;
use std::ops::Range;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, OverlapFreeSequencesPast,
};
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::once_due::{self, OnceDue};
use crate::operators::past_temporal::past_operators::insert_once_record;
use crate::operators::past_temporal::past_shared_functionalities::{once_message_selector, once_message_selector_in_letpast};
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{get_last_elem, TDataTime, TransmissionRange, Valuation};

pub(crate) struct Once {
    interval: TimeInterval,
    clock_bump: bool,
    /// Whether a sweep also reaches the time points without a timestamp next
    /// to one; not inside a LETPAST definition.
    undated_neighbours: bool,
}

impl Once {
    pub(crate) fn new(interval: TimeInterval, clock_bump: bool) -> Self {
        Once { interval, clock_bump, undated_neighbours: true }
    }

    /// The ONCE aggregation's family inside a LETPAST definition.
    pub(crate) fn in_letpast(interval: TimeInterval) -> Self {
        Once { interval, clock_bump: true, undated_neighbours: false }
    }
}

type OnceState = Box<dyn OverlapFreeSequencesPast>;

impl Family for Once {
    type State = OnceState;
    type Due = Option<OnceDue>;
    type Swept = Range<usize>;
    /// The settled set of the time input and the data input.
    const INPUTS: InputSet = InputSet::ALPHA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_past_once(self.interval)
    }

    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.undated_neighbours {
            once_message_selector(m, self.interval, obs)
        } else {
            once_message_selector_in_letpast(m, self.interval, obs)
        }
    }

    fn on_date<K: Sink>(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        _m: &TimeMessage,
        band: Range<usize>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        let Some(due) = cx.due.as_mut() else {
            let verdicts = state.update(cx.obs, band);
            cx.put(key.clone(), verdicts);
            return;
        };
        let before = once_due::mark(state.as_ref());
        let verdicts = state.update(cx.obs, band);
        // Placing a parked beta can start a run ahead of the key's first.
        due.touched(key, before, state.as_ref(), cx.obs);
        cx.put(key.clone(), verdicts);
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
        let Some(due) = cx.due.as_mut() else {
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

/// A bounded ONCE's due windows; an unbounded one has none.
impl DueVisits<OnceState> for Option<OnceDue> {
    fn register_time(&mut self, time: &TDataTime) {
        if let Some(due) = self {
            due.register_time(time);
        }
    }

    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, OnceState>, obs: &mut ObservationSequence) {
        if let Some(due) = self {
            due.dated(ts, store, obs);
        }
    }

    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, OnceState>, obs: &mut ObservationSequence)
        -> Emitted {
        if let Some(due) = self {
            due.clean(view, store, obs);
        }
        Vec::new()
    }
}
