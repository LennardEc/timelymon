//! UNTIL as a `Family` of `TemporalOp`, over a window with an end or without
//! one (a window without an end from 0 has no sweep).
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
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
    init_overlap_free_partial_future, OverlapFreePartialSequencesFuture,
};
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::DueWindows;
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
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
    /// The keys convert their parked betas (UNTIL; its aggregation's keep
    /// them): at a due visit whose outcome is final, and at the end of the
    /// stream.
    flushes: bool,
}

impl Until {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection, flushes: bool) -> Self {
        Until { interval, rhs_key, flushes }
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

    /// A flushing key converts the parked betas left at the end of the stream,
    /// so a due-window visit converts a parked beta whose outcome is final
    /// instead of dropping it.
    fn new_state(&self) -> Self::State {
        if self.flushes {
            flushing_until_key(self.interval)
        } else {
            init_overlap_free_partial_future(self.interval)
        }
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
    }

    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        if self.interval.is_infinite() && self.interval.get_start() == 0 {
            return None;
        }
        until_message_selector(m, self.interval, obs)
    }

    fn on_date<K: Sink>(
        &self,
        _key: &Valuation,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        let emitted = state.insert_time_message(cx.obs, band, m);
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
        let agenda = cx.due.windows.agenda();
        match port {
            // An alpha can flip emptiness disjuncts and unpark; the key is
            // refiled at the window its alphas move it to.
            Port::Alpha => {
                let first_alpha = state.first_alpha();
                let arrived = ranges.iter().map(|r| r.start()).min();
                let emitted = state.insert_alpha(ranges, cx.obs);
                let new = entry == Entry::New;
                file_or_lower_alpha(agenda, key, state.as_ref(), new, first_alpha, arrived, cx.obs);
                cx.put_all(emitted);
            }
            // A beta folds the time-point ceiling.
            Port::Beta => {
                let verdicts = state.insert_betas(tuple, &ranges, cx.obs);
                file_or_lower_beta(agenda, key, tuple, state.as_ref(), entry == Entry::New, cx.obs);
                cx.put(tuple.clone(), verdicts);
            }
        }
    }

    /// Converts the still-parked betas against the final observation sequence,
    /// in the map's order, mirroring until_agg's release_all flush. The store
    /// refiles each key whose slot the flush moved.
    fn on_eos<K: Sink>(&self, store: &mut KeyedStore<Valuation, Self::State>, cx: &mut Cx<'_, Self::Due, K>) {
        if !self.flushes {
            return;
        }
        store.for_each_mut(|_, state| {
            let emitted = state.flush_parked(cx.obs);
            cx.put_all(emitted);
        });
    }

    /// The lowest gap over the keys at `tp` (`settled_gap`): a key with a
    /// smaller gap can still produce verdicts above it, so only the minimum is
    /// safe. A key that stores no alpha has its last gap at `tp`, which is
    /// settled with everything below it, and with no keyed state at all,
    /// nothing below `tp` can be satisfied anymore. `None` while a key has no
    /// gap yet.
    fn settled_gap(&self, store: &mut KeyedStore<Valuation, Self::State>, tp: usize) -> Option<usize> {
        let mut lowest: Option<usize> = None;
        for (_, state) in store.iter_mut() {
            let gap = state.settled_gap(tp)?;
            lowest = Some(lowest.map_or(gap, |l| l.min(gap)));
        }
        lowest.or(Some(tp))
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
