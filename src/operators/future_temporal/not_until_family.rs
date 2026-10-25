//! NOT UNTIL as a `Family` of `TemporalOp`, over a window with an end or
//! without one.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! reaches no key: the operator resolves its pending betas after every
//! activation's input (`resolve`), walking the agenda (the keys with a pending
//! beta, each at its earliest) up to the left operand's settled cut, whose eos
//! is the highest time point the data records hold. An alpha changes no
//! subscriber, so it cannot move its key's slot. A later beta can re-derive a
//! position an earlier one already gave, so every verdict passes the key's
//! dedup records first (`NotUntilDue`); an unbounded window re-derives
//! positions back to the key's last alpha and keeps its records.

use std::borrow::Cow;
use std::ops::Range;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    init_overlap_free_future_neg_until, OverlapFreePartialSequencesFuture,
};
use crate::operators::due_clean::{DueClean, HistoryCut};
use crate::operators::due_windows::DueWindows;
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::future_temporal::future_operators::dedup_new_ranges;
use crate::operators::future_temporal::until_due::dedup_window;
use crate::operators::quantifiers::dedup_store::{AmortisedWalk, DedupStore};
use crate::operators::skipped_sweep::SweepState;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::state::agenda::{AgendaSlot, Banded, Stale};
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct NotUntil {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
}

impl NotUntil {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotUntil { interval, rhs_key }
    }

    /// The due windows of NOT UNTIL, paced by one timestamp (the operator
    /// resolves its pending betas at every activation, so dead state costs
    /// time), with its dedup records.
    pub(crate) fn due(&self) -> NotUntilDue {
        NotUntilDue {
            windows: DueWindows::new(DueClean::new(self.interval).swept(), HistoryCut::new(self.interval)),
            emitted: DedupStore::with_policy(AmortisedWalk::default()),
            b: (!self.interval.is_infinite()).then(|| self.interval.get_raw_end()),
        }
    }
}

/// NOT UNTIL's due windows and the records of what each tuple was emitted at
/// (Finding 15: a later beta re-derives positions an earlier one certified,
/// and verdicts are a set per time point). A record is dropped once its own
/// window is settled, by a walk over all records that runs once as many
/// intervals were added as the last one kept.
pub(crate) struct NotUntilDue {
    windows: DueWindows<Option<HistoryCut>>,
    emitted: DedupStore<AmortisedWalk>,
    /// The window's end; an unbounded window keeps its records.
    b: Option<usize>,
}

impl NotUntilDue {
    /// The positions of `verdicts` not yet emitted for `tuple`, recorded now.
    fn dedup(&mut self, tuple: &Valuation, verdicts: Vec<Range<usize>>) -> Vec<Range<usize>> {
        dedup_new_ranges(&mut self.emitted, tuple, verdicts)
    }
}

type NotUntilState = Box<dyn OverlapFreePartialSequencesFuture>;

/// A NOT UNTIL key is never swept, so it rejects no band.
impl Banded for dyn OverlapFreePartialSequencesFuture {
    fn band_reject(&self, _lo: usize, _hi: usize) -> bool {
        false
    }
}

/// A NOT UNTIL key is never swept; were it, the check would compare its slot
/// and every subscriber's extent.
impl SweepState for NotUntilState {
    type State = (Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), subscribers)
    }
}

impl Family for NotUntil {
    type State = NotUntilState;
    type Due = NotUntilDue;
    type Swept = ();
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_future_neg_until(self.interval)
    }

    fn moves_slot(&self, port: Port) -> bool {
        port == Port::Beta
    }

    fn store_key<'t>(&self, port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        match port {
            Port::Alpha => Cow::Borrowed(tuple),
            Port::Beta => Cow::Owned(self.rhs_key.gather(tuple)),
        }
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
            // A new key is filed under its window; an existing key now holds a
            // presence that the betas above it read.
            Port::Alpha => {
                let arrived = state.insert_alphas(&ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.windows.file(key.clone(), state.key_window(cx.obs));
                } else if let Some(window) = arrived.and_then(|tp| state.alpha_window(tp, cx.obs)) {
                    cx.due.windows.lower(key, window);
                }
            }
            // A new key is filed under its window; an older beta can arrive
            // after a key was filed, and a beta serves the positions before
            // it: lower by the subscriber's window.
            Port::Beta => {
                let verdicts = state.insert_betas(tuple, &ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.windows.file(key.clone(), state.key_window(cx.obs));
                } else if let Some(window) = state.subscriber_window(tuple, cx.obs) {
                    cx.due.windows.lower(key, window);
                }
                let verdicts = cx.due.dedup(tuple, verdicts);
                cx.put(tuple.clone(), verdicts);
            }
        }
    }

    /// `compute_sats` admits an entry only when its position is settled on
    /// the alpha plane, per record; the walk visits the keys anchored below
    /// the open tail, so a key above a straggler stretch is considered at all.
    fn resolve<K: Sink>(&self, store: &mut KeyedStore<Valuation, Self::State>, cx: &mut Cx<'_, Self::Due, K>) {
        let ports = cx.ports;
        let cut = ports[0].cut(cx.clocks.data.highest().unwrap_or(0) + 1);
        store.walk_through(cut.scan_end(), Stale::Drop, |_, state| {
            for (tuple, verdicts) in state.compute_sats(&cut, cx.obs) {
                let verdicts = cx.due.dedup(&tuple, verdicts);
                cx.put(tuple, verdicts);
            }
        });
    }

    /// An unbounded window, once the right input can deliver no more betas
    /// (`HeldRead::BetasDrained`): only the stored betas derive verdicts, none
    /// at or below the last alpha of its key up to `read`, up to which
    /// everything is settled, so that alpha is final. A key that stores a
    /// beta and no alpha up to `read` holds the capability where it is
    /// (`None`); a key that stores none holds back nothing.
    fn settled_gap(&self, store: &mut KeyedStore<Valuation, Self::State>, read: usize) -> Option<usize> {
        let mut bound = Some(read + 1);
        for (_, state) in store.iter_mut().filter(|(_, state)| state.slot().is_some()) {
            bound = bound.zip(state.has_gap(read)).map(|(bound, gap)| bound.min(gap));
            if bound.is_none() {
                break;
            }
        }
        bound
    }
}

impl DueVisits<NotUntilState> for NotUntilDue {
    fn register_time(&mut self, time: &TDataTime) {
        self.windows.register_time(time);
    }

    /// The timestamp can make the end of a window known.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, NotUntilState>, obs: &mut ObservationSequence) {
        self.windows.dated(ts, store, obs);
    }

    /// The keys whose due window the settled set covers. After a pass, each
    /// record is dropped once its own window (`dedup_window`) is settled: no
    /// beta still to come derives a position of it again; below the pruned
    /// history every such beta has arrived.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, NotUntilState>, obs: &mut ObservationSequence)
        -> Emitted {
        if let Some(cut) = self.windows.clean(view, store, obs) {
            if let Some(b) = self.b.filter(|_| self.emitted.walk_due()) {
                let pruned_below = self.windows.history().as_ref().map_or(0, |p| p.pruned_below);
                self.emitted
                    .walk(|first, last| last >= pruned_below && !dedup_window(obs, first, last, b).settled_in(&cut));
            }
        }
        Vec::new()
    }
}
