//! The parts of a temporal operator that differ per family: a key's state and
//! the hooks the time path and the data path call, the due windows, the sink.

use std::borrow::Cow;
use std::fmt::Debug;
use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::skipped_sweep::SweepState;
use crate::operators::start_rule::StartRule;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::output::OutputStage;
use crate::progress::settled::TimedView;
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Banded;
use crate::state::store::{Entry, KeyedStore};
use crate::types::{TDataTime, TransmissionRange, Valuation};

/// Verdicts: per tuple, the time points it holds at. A hook returns the
/// non-empty ones only (an empty list stages nothing).
pub(crate) type Emitted = Vec<(Valuation, Vec<Range<usize>>)>;

/// The verdicts of `tuple`, if any.
pub(crate) fn emitted(tuple: &Valuation, verdicts: Vec<Range<usize>>) -> Emitted {
    if verdicts.is_empty() {
        Vec::new()
    } else {
        vec![(tuple.clone(), verdicts)]
    }
}

/// A temporal operator's family: what its keys hold and what a time message
/// and a fact do to a key. The hooks take the family by reference and the due
/// windows apart, so a key's state, the family and its due windows can be
/// borrowed together.
pub(crate) trait Family {
    /// A key's state.
    type State: Banded + SweepState;
    /// The family's due windows, or `()`.
    type Due: DueVisits<Self::State>;
    /// What a sweep alone returns, which the tp = ts check expects empty.
    type Swept: Debug;
    /// The data inputs whose settled set, with the time input's, the due
    /// visit and the progress read.
    const INPUTS: InputSet;

    /// The state of a key's first fact.
    fn new_state(&self) -> Self::State;

    /// The key a fact on `port` is stored under: the fact itself unless the
    /// family keys a port by some of its columns.
    fn store_key<'t>(&self, _port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        Cow::Borrowed(tuple)
    }

    /// A time message arrived, before any key sees it.
    fn on_time_message(&mut self, _m: &TimeMessage) {}

    /// The time points whose keys `m` can change, or `None`.
    fn band(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>>;

    /// The sweep of `m` over one key, over `band`: its verdicts. Files the
    /// key's moved window with `due`.
    fn on_date(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        due: &mut Self::Due,
        obs: &mut ObservationSequence,
    ) -> Emitted;

    /// The sweep alone, which the tp = ts check runs and expects to change
    /// nothing.
    fn sweep(
        &self,
        state: &mut Self::State,
        m: &TimeMessage,
        band: Range<usize>,
        obs: &mut ObservationSequence,
    ) -> Vec<Self::Swept>;

    /// A fact `tuple` on `port` at `ranges` goes into the state of its key
    /// `key`: its verdicts. Files a new key, or a moved window, with `due`.
    #[allow(clippy::too_many_arguments)]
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
    ) -> Emitted;

    /// The end of the stream, while the operator still holds capabilities
    /// (`EosGate::WhileHeld`): what the keys still owe.
    fn on_eos(&self, _store: &mut KeyedStore<Valuation, Self::State>, _obs: &mut ObservationSequence) -> Emitted {
        Vec::new()
    }
}

/// A family's due windows, as the operator drives them: every message's time,
/// the timestamps, and the visit at the end of an activation.
pub(crate) trait DueVisits<S> {
    fn register_time(&mut self, time: &TDataTime);
    fn dated(&mut self, ts: usize, store: &mut KeyedStore<Valuation, S>, obs: &mut ObservationSequence);
    /// Visits the keys whose window the inputs' settled set (`view`) covers:
    /// the verdicts the visits converted.
    fn clean(&mut self, view: &TimedView, store: &mut KeyedStore<Valuation, S>, obs: &mut ObservationSequence)
        -> Emitted;
}

/// No due windows: nothing is filed and nothing visited.
impl<S> DueVisits<S> for () {
    fn register_time(&mut self, _time: &TDataTime) {}
    fn dated(&mut self, _ts: usize, _store: &mut KeyedStore<Valuation, S>, _obs: &mut ObservationSequence) {}
    fn clean(
        &mut self,
        _view: &TimedView,
        _store: &mut KeyedStore<Valuation, S>,
        _obs: &mut ObservationSequence,
    ) -> Emitted {
        Vec::new()
    }
}

/// Where a key's verdicts go.
pub(crate) trait Sink {
    fn put(&mut self, stage: &mut OutputStage, obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>);
    /// After the activation's input, before the flush: what the sink held
    /// and can now release.
    fn release(&mut self, _stage: &mut OutputStage, _obs: &ObservationSequence, _time: AntichainRef<'_, TDataTime>) {}
    /// After the downgrade, with the capabilities still held.
    fn check_held<'a>(&self, _held: impl Iterator<Item = &'a TDataTime>) {}
}

/// Verdicts go out as they are: staged for the flush.
pub(crate) struct Verdicts;

impl Sink for Verdicts {
    fn put(&mut self, stage: &mut OutputStage, _obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        stage.push_ranges(tuple, verdicts);
    }
}

/// tp = ts: a verdict below the trace's lowest known time point waits until
/// that time point joins the trace (`StartRule`); otherwise verdicts go out as
/// they are.
pub(crate) struct FromStart {
    start: StartRule,
}

impl FromStart {
    pub(crate) fn new() -> Self {
        FromStart { start: StartRule::new() }
    }
}

impl Sink for FromStart {
    fn put(&mut self, stage: &mut OutputStage, obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        let verdicts = self.start.admit(&tuple, verdicts, obs.trace_domain());
        if !verdicts.is_empty() {
            stage.push_ranges(tuple, verdicts);
        }
    }

    /// The held verdicts whose time points joined the trace.
    fn release(&mut self, stage: &mut OutputStage, obs: &ObservationSequence, time: AntichainRef<'_, TDataTime>) {
        self.start.resolve(obs.trace_domain(), time, |tuple, verdicts| stage.push_ranges(tuple, verdicts));
    }

    /// Test builds: the held verdicts can still go out.
    fn check_held<'a>(&self, held: impl Iterator<Item = &'a TDataTime>) {
        self.start.check_held_covered(held);
    }
}
