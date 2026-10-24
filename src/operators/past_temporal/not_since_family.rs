//! NOT SINCE as a `Family` of `TemporalOp`.
//!
//! A key is the alpha's tuple; a beta is stored under the columns it shares
//! with the alpha (`rhs_key`) and emits for its own tuple. A time message
//! reaches no key: the operator resolves its pending betas after every
//! activation's input (`resolve`), by walking the agenda, which files the keys
//! with a pending subscriber at their earliest pending time point, up to the
//! left operand's settled cut. A key with no pending subscriber emits nothing
//! and stays out of the agenda. An alpha changes no subscriber, so it cannot
//! move its key's slot. [0,*) reads no timestamp: its time points stay
//! unnamed.

use std::borrow::Cow;

use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
    init_overlap_free_partial_neg_since, OverlapFreePartialSequencesPast,
};
use crate::operators::framework::{Cx, DueVisits, Emitted, Family, Sink};
use crate::operators::past_temporal::since_due::SinceDue;
use crate::operators::skipped_sweep::SweepState;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::settled::TimedView;
use crate::state::agenda::{Banded, Stale};
use crate::state::store::{Entry, KeyedStore};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct NotSince {
    interval: TimeInterval,
    /// The key of a beta: its columns the alpha shares, in their order; a
    /// position past the tuple is left out.
    rhs_key: Projection,
    /// [a,b] and [a,*): resolving a pending beta can move a run's lowest
    /// output down, and with it the key's due window.
    lowers: bool,
}

impl NotSince {
    pub(crate) fn new(interval: TimeInterval, rhs_key: Projection) -> Self {
        NotSince { interval, rhs_key, lowers: interval.get_start() > 0 }
    }
}

type NotSinceState = Box<dyn OverlapFreePartialSequencesPast>;

/// A NOT SINCE key is never swept, so it rejects no band.
impl Banded for dyn OverlapFreePartialSequencesPast {
    fn band_reject(&self, _lo: usize, _hi: usize) -> bool {
        false
    }
}

/// A NOT SINCE key is never swept; were it, the check would compare its slot
/// and every subscriber's extent.
impl SweepState for NotSinceState {
    type State = (Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), subscribers)
    }
}

impl Family for NotSince {
    type State = NotSinceState;
    type Due = SinceDue;
    type Swept = ();
    /// The settled set of the time input and both data inputs.
    const INPUTS: InputSet = InputSet::DATA;

    fn new_state(&self) -> Self::State {
        init_overlap_free_partial_neg_since(self.interval)
    }

    fn reads_timestamps(&self) -> bool {
        !(self.interval.is_infinite() && self.interval.get_start() == 0)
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
            // A new key is filed. An alpha ends every run below it, which is
            // dead once it is settled: the key's window ends there at the
            // latest.
            Port::Alpha => {
                let first_alpha = state.insert_alphas(&ranges, cx.obs);
                if entry == Entry::New {
                    cx.due.file(key.clone(), &state.due_state(None), cx.obs);
                } else if let Some(first) = first_alpha {
                    cx.due.alpha_arrived(key, &state.due_state(None), first, cx.obs);
                }
            }
            // A new subscriber can lower the key's earliest pending time point,
            // or give a key its first. A new key is filed; a beta moves an
            // existing key's window down by its own subscriber's items alone.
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

    /// The pending betas the left operand's settled set lets go, per record:
    /// `compute_sats` asks the cut for a bound per satisfaction entry,
    /// relative to that entry's own evidence window, so a gap holds back
    /// exactly the records whose window crosses it. The cut's eos is the
    /// highest time point any input named. The walk reads the agenda in place
    /// up to the cut's scan end and refiles the keys whose slot moved; a stale
    /// entry (the clean-up dropped the key) leaves the agenda. [a,b], [a,*): a
    /// run whose lowest output moved down moves the key's window with it.
    fn resolve<K: Sink>(&self, store: &mut KeyedStore<Valuation, Self::State>, cx: &mut Cx<'_, Self::Due, K>) {
        let ports = cx.ports;
        let cut = ports[0].cut(cx.clocks.all.highest().unwrap_or(0) + 1);
        store.walk_through(cut.scan_end(), Stale::Drop, |key, state| {
            let mut lowered = Vec::new();
            for (tuple, verdicts) in state.compute_sats(&cut, cx.obs) {
                if !verdicts.is_empty() && self.lowers {
                    lowered.push(tuple.clone());
                }
                cx.put(tuple, verdicts);
            }
            for tuple in lowered {
                cx.due.lower(key, &state.due_state(Some(&tuple)), cx.obs);
            }
        });
    }
}

impl DueVisits<NotSinceState> for SinceDue {
    fn register_time(&mut self, time: &TDataTime) {
        SinceDue::register_time(self, time);
    }

    /// A window whose end waited for this timestamp.
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, NotSinceState>, obs: &mut ObservationSequence) {
        SinceDue::dated(self, ts, store, obs);
    }

    /// After the resolve has answered every pending beta it can: the keys
    /// whose due window the settled set of the inputs, the time input's
    /// included, covers. A visit drains subscribers and parked betas, which
    /// moves the key's earliest pending time point, and a removed key leaves
    /// the agenda.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, NotSinceState>, obs: &mut ObservationSequence)
        -> Emitted {
        SinceDue::clean(self, view, store, obs);
        Vec::new()
    }
}
