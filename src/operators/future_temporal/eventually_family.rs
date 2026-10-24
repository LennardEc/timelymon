//! EVENTUALLY (bounded) as a `Family` of `TemporalOp`.
//!
//! A time message sweeps the band its selector names
//! (`eventually_message_selector`). Keys are filed under due windows: a new
//! key under its first run's window, and an existing one lowered when an
//! insert or an update moves its window marks (`window_marks`). Only [a,b]
//! parks betas, and its history keeps the dates its parked betas at time
//! points without a timestamp read (`ParkedReads`, see `eventually_due`).

use std::ops::Range;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
    init_overlap_free_future_eventually, OverlapFreeSequencesFuture,
};
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::{DueWindows, OpenHistory};
use crate::operators::framework::{emitted, DueVisits, Emitted, Family};
use crate::operators::future_temporal::eventually_due::{file_or_lower, window_marks};
use crate::operators::future_temporal::future_shared_functionalities::eventually_message_selector;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct Eventually {
    interval: TimeInterval,
    /// Only [a,b] parks betas.
    parks: bool,
}

impl Eventually {
    pub(crate) fn new(interval: TimeInterval) -> Self {
        Eventually { interval, parks: interval.get_start() > 0 }
    }

    /// The due windows of a bounded EVENTUALLY.
    pub(crate) fn due(&self) -> DueWindows<OpenHistory> {
        DueWindows::new(DueClean::new(self.interval), OpenHistory::new(HistoryCut::new(self.interval)))
    }
}

impl Family for Eventually {
    type State = Box<dyn OverlapFreeSequencesFuture>;
    type Swept = Range<usize>;
    type Due = DueWindows<OpenHistory>;
    /// The settled set of the time input and the data input.
    const INPUTS: InputSet = InputSet::ALPHA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_future_eventually(self.interval)
    }

    /// The time points without a timestamp next to the message's: their betas
    /// can be placed now.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        eventually_message_selector(m, self.interval, obs)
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
        let marks = window_marks(state.as_ref());
        let verdicts = state.update(obs, band);
        // An update can place a parked beta ahead of the key's first run: the
        // key moves to its window.
        if window_marks(state.as_ref()) != marks {
            file_or_lower(due.agenda(), key, false, state.as_ref(), obs);
        }
        if self.parks {
            due.history_mut().parked.note(key, state.as_ref(), obs);
        }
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
        let marks = window_marks(state.as_ref());
        let verdicts = state.insert_betas(&ranges, obs);
        // A new key is filed under its first run's window; an older beta can
        // arrive after the key was filed and lowers it.
        if entry == Entry::New || window_marks(state.as_ref()) != marks {
            file_or_lower(due.agenda(), key, entry == Entry::New, state.as_ref(), obs);
        }
        if self.parks {
            due.history_mut().parked.note(key, state.as_ref(), obs);
        }
        emitted(key, verdicts)
    }
}

impl DueVisits<Box<dyn OverlapFreeSequencesFuture>> for DueWindows<OpenHistory> {
    fn register_time(&mut self, time: &TDataTime) {
        DueWindows::register_time(self, time);
    }

    /// A window end waiting for this timestamp can be known now.
    fn dated(
        &mut self,
        ts: usize,
        store: &mut KeyedStore<Valuation, Box<dyn OverlapFreeSequencesFuture>>,
        obs: &mut ObservationSequence,
    ) {
        DueWindows::dated(self, ts, store, obs);
    }

    /// A slot is a time point, never a timestamp, so the truncation of the
    /// timestamps by time point cannot orphan it.
    fn clean(
        &mut self,
        view: &TimedView,
        store: &mut KeyedStore<Valuation, Box<dyn OverlapFreeSequencesFuture>>,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        DueWindows::clean(self, view, store, obs);
        debug_assert_eq!(self.len(), store.len(), "due windows: key count desync");
        Vec::new()
    }
}
