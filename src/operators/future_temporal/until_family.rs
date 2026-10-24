//! UNTIL (bounded) as a `Family` of `TemporalOp`.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! sweeps the band its selector names (`until_message_selector`) through
//! `insert_time_message`. The due visit converts a parked beta whose outcome
//! is final as the end-of-stream flush would (`TakingResolved`), and its
//! verdicts go out in the activation of the visit, before the flush
//! (`VisitOrder::BeforeFlush`); at the end of the stream the parked betas left
//! are converted against the final timestamps (`on_eos`).

use std::borrow::Cow;
use std::ops::Range;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::OverlapFreePartialSequencesFuture;
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::DueWindows;
use crate::operators::framework::{emitted, DueVisits, Emitted, Family};
use crate::operators::future_temporal::future_operators::{flushing_until_key, TakingResolved};
use crate::operators::future_temporal::future_shared_functionalities::until_message_selector;
use crate::operators::future_temporal::until_due::{file_or_lower_alpha, file_or_lower_beta};
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct Until {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
}

impl Until {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection) -> Self {
        Until { interval, rhs_key }
    }

    /// The due windows of a bounded UNTIL: every key filed under its due
    /// window; after each pass the history below what is still read goes.
    pub(crate) fn due(&self) -> UntilDue {
        UntilDue { windows: DueWindows::new(DueClean::new(self.interval), HistoryCut::new(self.interval)) }
    }
}

/// UNTIL's due windows, whose visit takes the verdicts it converts.
pub(crate) struct UntilDue {
    windows: DueWindows<Option<HistoryCut>>,
}

type UntilState = Box<dyn OverlapFreePartialSequencesFuture>;

impl Family for Until {
    type State = UntilState;
    type Due = UntilDue;
    type Swept = (Valuation, Vec<Range<usize>>);
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    /// A key converts the parked betas left at the end of the stream, so a
    /// due-window visit converts a parked beta whose outcome is final instead
    /// of dropping it.
    fn new_state(&self) -> Self::State {
        flushing_until_key(self.interval)
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
    }

    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        until_message_selector(m, self.interval, obs)
    }

    fn on_date(
        &self,
        _key: &Valuation,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        _due: &mut Self::Due,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        state.insert_time_message(obs, band, m)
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

    fn on_fact(
        &self,
        port: Port,
        key: &Valuation,
        tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        due: &mut Self::Due,
        obs: &mut ObservationSequence,
    ) -> Emitted {
        match port {
            // An alpha can flip emptiness disjuncts and unpark; the key is
            // refiled at the window its alphas move it to.
            Port::Alpha => {
                let first_alpha = state.first_alpha();
                let arrived = ranges.iter().map(|r| r.start()).min();
                let verdicts = state.insert_alpha(ranges, obs);
                let new = entry == Entry::New;
                file_or_lower_alpha(due.windows.agenda(), key, state.as_ref(), new, first_alpha, arrived, obs);
                verdicts
            }
            // A beta folds the time-point ceiling.
            Port::Beta => {
                let verdicts = state.insert_betas(tuple, &ranges, obs);
                file_or_lower_beta(due.windows.agenda(), key, tuple, state.as_ref(), entry == Entry::New, obs);
                emitted(tuple, verdicts)
            }
        }
    }

    /// Converts the still-parked betas against the final observation sequence,
    /// in the map's order, mirroring until_agg's release_all flush. The store
    /// refiles each key whose slot the flush moved.
    fn on_eos(&self, store: &mut KeyedStore<Valuation, Self::State>, obs: &mut ObservationSequence) -> Emitted {
        let mut out = Vec::new();
        store.for_each_mut(|_, state| out.extend(state.flush_parked(obs)));
        out
    }
}

impl DueVisits<UntilState> for UntilDue {
    fn register_time(&mut self, time: &TDataTime) {
        self.windows.register_time(time);
    }

    /// The timestamp can make the end of a window known.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, UntilState>, obs: &mut ObservationSequence) {
        self.windows.dated(ts, store, obs);
    }

    /// A visit converts a parked beta whose outcome is final as the
    /// end-of-stream flush would; its verdicts go out with this activation's,
    /// under the owed set the downgrade replaces.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, UntilState>, obs: &mut ObservationSequence)
        -> Emitted {
        let mut resolved = Vec::new();
        self.windows.clean(view, &mut TakingResolved { keys: store, resolved: &mut resolved }, obs);
        debug_assert_eq!(self.windows.len(), store.len(), "due index desync");
        resolved
    }
}
