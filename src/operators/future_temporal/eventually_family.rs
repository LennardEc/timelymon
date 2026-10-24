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
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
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

    /// After an insert or an update of `key`'s state, whose window marks were
    /// `marks`: a new key is filed under its first run's window, an existing
    /// one whose marks moved is lowered; [a,b] notes where its parked betas
    /// read.
    fn refile(
        &self,
        key: &Valuation,
        state: &EventuallyState,
        is_new: bool,
        marks: Option<usize>,
        due: &mut DueWindows<OpenHistory>,
        obs: &mut ObservationSequence,
    ) {
        if is_new || window_marks(state.as_ref()) != marks {
            file_or_lower(due.agenda(), key, is_new, state.as_ref(), obs);
        }
        if self.parks {
            due.history_mut().parked.note(key, state.as_ref(), obs);
        }
    }
}

type EventuallyState = Box<dyn OverlapFreeSequencesFuture>;

impl Family for Eventually {
    type State = EventuallyState;
    type Due = DueWindows<OpenHistory>;
    type Swept = Range<usize>;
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

    /// An update can place a parked beta ahead of the key's first run: the key
    /// moves to its window.
    fn on_date<K: Sink>(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        _m: &TimeMessage,
        band: Range<usize>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        let marks = window_marks(state.as_ref());
        let verdicts = state.update(cx.obs, band);
        self.refile(key, state, false, marks, cx.due, cx.obs);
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
        let verdicts = state.insert_betas(&ranges, cx.obs);
        self.refile(key, state, entry == Entry::New, marks, cx.due, cx.obs);
        cx.put(key.clone(), verdicts);
    }
}

impl DueVisits<EventuallyState> for DueWindows<OpenHistory> {
    fn register_time(&mut self, time: &TDataTime) {
        DueWindows::register_time(self, time);
    }

    /// A window end waiting for this timestamp can be known now.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, EventuallyState>, obs: &mut ObservationSequence) {
        DueWindows::dated(self, ts, store, obs);
    }

    /// A slot is a time point, never a timestamp, so the truncation of the
    /// timestamps by time point cannot orphan it.
    fn clean(
        &mut self,
        view: &TimedView,
        store: &mut KeyedStore<Valuation, EventuallyState>,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        DueWindows::clean(self, view, store, obs);
        debug_assert_eq!(self.len(), store.len(), "due windows: key count desync");
        Vec::new()
    }
}
