//! SINCE as a `Family` of `TemporalOp`.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! sweeps the band its selector names (`since_message_selector`) through
//! `insert_time_message`; a window starting at 0 and without an end has no
//! sweep. Keys are filed under due windows (`SinceDue`): a new key at its
//! state; an existing one lowered when an alpha below its first moves its
//! window down, when a beta's own subscriber moves it, and, for [a,b] and
//! [a,*), when an output moves a run's lowest point down.

use std::borrow::Cow;
use std::ops::Range;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
    init_overlap_free_partial_since, OverlapFreePartialSequencesPast,
};
use crate::operators::due_windows::reach::moved_down;
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::past_shared_functionalities::since_message_selector;
use crate::operators::past_temporal::since_due::SinceDue;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct Since {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
    /// [a,b] and [a,*): an output can move a run's lowest point down, and with
    /// it the key's due window.
    lowers: bool,
    /// The verdicts go to a sink that takes them in order
    /// (`Sink::order_sensitive`): a [0,b] key visits its subscribers in the
    /// map's order.
    order_sensitive: bool,
}

impl Since {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection, order_sensitive: bool) -> Self {
        Since { interval, rhs_key, lowers: interval.get_start() > 0, order_sensitive }
    }

    /// Lowers `key`'s window for each tuple of `emitted` that holds somewhere.
    fn lower_by(&self, key: &Valuation, state: &SinceState, emitted: &Emitted, due: &mut SinceDue, obs: &mut ObservationSequence) {
        for (tuple, verdicts) in emitted {
            if !verdicts.is_empty() {
                due.lower(key, &state.due_state(Some(tuple)), obs);
            }
        }
    }
}

type SinceState = Box<dyn OverlapFreePartialSequencesPast>;

impl Family for Since {
    type State = SinceState;
    type Due = SinceDue;
    type Swept = (Valuation, Vec<Range<usize>>);
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_partial_since(self.interval, self.order_sensitive)
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
    }

    /// SINCE [0,*) has no sweep.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.interval.is_infinite() && self.interval.get_start() == 0 {
            return None;
        }
        since_message_selector(m, self.interval, obs)
    }

    fn on_date<K: Sink>(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        let emitted = state.insert_time_message(cx.obs, band, m);
        if self.lowers {
            self.lower_by(key, state, &emitted, cx.due, cx.obs);
        }
        cx.put_all(emitted);
    }

    fn sweep(
        &self,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        obs: &mut ObservationSequence,
    ) -> Vec<Self::Swept> {
        state.insert_time_message(obs, band, m)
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
        match port {
            // insert_alpha can raise subscriber seqs and the ceiling. A new key
            // is filed; an alpha below an existing key's first one moves its
            // window down.
            Port::Alpha => {
                let first_alpha = state.first_alpha();
                let emitted = state.insert_alpha(ranges, cx.obs);
                if self.lowers && entry == Entry::Existing {
                    self.lower_by(key, state, &emitted, cx.due, cx.obs);
                }
                if entry == Entry::New {
                    cx.due.file(key.clone(), &state.due_state(None), cx.obs);
                } else if moved_down(first_alpha, state.first_alpha()) {
                    cx.due.lower(key, &state.due_state(None), cx.obs);
                }
                cx.put_all(emitted);
            }
            // insert_betas folds the ceiling (a new seq, parked entries). A new
            // key is filed; a beta moves an existing key's window down by its
            // own subscriber's items alone, which no other subscriber's insert
            // moves.
            Port::Beta => {
                let verdicts = state.insert_betas(tuple, &ranges, cx.obs);
                match entry {
                    Entry::New => cx.due.file(key.clone(), &state.due_state(None), cx.obs),
                    Entry::Existing => cx.due.lower(key, &state.due_state(Some(tuple)), cx.obs),
                }
                cx.put(tuple.clone(), verdicts);
            }
        }
    }
}

impl DueVisits<SinceState> for SinceDue {
    fn register_time(&mut self, time: &TDataTime) {
        SinceDue::register_time(self, time);
    }

    /// A window whose end waited for this date.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, SinceState>, obs: &mut ObservationSequence) {
        SinceDue::dated(self, ts, store, obs);
    }

    /// The keys whose due window the settled set of the inputs, the time
    /// input's included, covers.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, SinceState>, obs: &mut ObservationSequence)
        -> Emitted {
        SinceDue::clean(self, view, store, obs);
        Vec::new()
    }
}
