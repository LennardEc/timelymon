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
//! a > 0 sweeps the keys of its agenda at every time message (the band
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
    /// point 0; nothing goes once nothing is live. Under the identity lookup
    /// (tp = ts) the history holds no timestamps, and the store no agenda.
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
                    store.walk_through(usize::MAX, Stale::Abort, |_, state| unread = unread.min(state.reads_from()));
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
