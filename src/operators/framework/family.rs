//! The parts of a temporal operator that differ per family: a key's state and
//! the hooks the activation calls, the due windows, the sink; and the context
//! the hooks reach the operator's shared state through.

use std::borrow::Cow;
use std::fmt::Debug;
use std::ops::Range;

use timely::dataflow::operators::CapabilitySet;
use timely::progress::frontier::AntichainRef;

use crate::core::high_water::{AllInputs, DataInputs, HighWater, TimeInput};
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::skipped_sweep::SweepState;
use crate::operators::start_rule::StartRule;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::frontiers::{InputSet, Port};
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Banded;
use crate::state::store::{Entry, KeyedStore};
use crate::types::{TDataTime, TransmissionRange, Valuation};

/// Verdicts: per tuple, the time points it holds at.
pub(crate) type Emitted = Vec<(Valuation, Vec<Range<usize>>)>;

/// The time points the inputs named so far: the time input's; every
/// input's (a data message names the first time point of its stamp); and the
/// data records' (every time point a record holds).
#[derive(Default)]
pub(crate) struct Clocks {
    pub time: HighWater<TimeInput>,
    pub all: HighWater<AllInputs>,
    pub data: HighWater<DataInputs>,
    /// The time input's settled set alone, reread at the end of every
    /// activation before `resolve`.
    pub time_view: SettledView,
}

/// What a hook reaches besides its key's state: the operator's shared state,
/// as plain borrows.
pub(crate) struct Cx<'a, D, K: Sink> {
    pub obs: &'a mut ObservationSequence,
    pub due: &'a mut D,
    pub clocks: &'a Clocks,
    /// Each data input's settled set, reread at the end of the activation
    /// before `resolve`.
    pub ports: &'a [SettledView],
    sink: &'a mut K,
    stage: &'a mut OutputStage,
    /// Whether the verdicts come from a sweep (`Sink::put_swept`).
    swept: bool,
}

impl<'a, D, K: Sink> Cx<'a, D, K> {
    pub(crate) fn new(
        obs: &'a mut ObservationSequence,
        due: &'a mut D,
        clocks: &'a Clocks,
        ports: &'a [SettledView],
        sink: &'a mut K,
        stage: &'a mut OutputStage,
    ) -> Self {
        Cx { obs, due, clocks, ports, sink, stage, swept: false }
    }

    /// The context of a sweep, whose verdicts go in as a sweep's.
    pub(crate) fn swept(mut self) -> Self {
        self.swept = true;
        self
    }

    /// The verdicts of `tuple` go to the sink; an empty list stages nothing.
    /// A borrowed tuple is copied only when there is a verdict to stage.
    pub(crate) fn put<'t>(&mut self, tuple: impl Into<Cow<'t, [Constant]>>, verdicts: Vec<Range<usize>>) {
        if verdicts.is_empty() {
            return;
        }
        let tuple = tuple.into().into_owned();
        if self.swept {
            self.sink.put_swept(self.stage, self.obs, tuple, verdicts);
        } else {
            self.sink.put(self.stage, self.obs, tuple, verdicts);
        }
    }

    pub(crate) fn put_all(&mut self, emitted: Emitted) {
        for (tuple, verdicts) in emitted {
            self.put(tuple, verdicts);
        }
    }

    /// Whether the sink takes the verdicts in order (`Sink::order_sensitive`).
    pub(crate) fn order_sensitive(&self) -> bool {
        self.sink.order_sensitive()
    }

    /// A sweep's walk over the keys ended (`Sink::end_walk`).
    pub(crate) fn end_walk(self) {
        self.sink.end_walk();
    }

    /// Where `tuple` holds now goes to a sink that reads membership.
    pub(crate) fn membership(&mut self, tuple: &Valuation, holding: Holding) {
        self.sink.put_membership(tuple, holding);
    }

    /// Stretches `tuple` holds on besides those told before go to a sink that
    /// reads membership.
    pub(crate) fn add_membership(&mut self, tuple: &Valuation, holding: Holding) {
        self.sink.add_membership(tuple, holding);
    }

    /// The sink's owed set (`Sink::owed`), lent beside the observation
    /// sequence, for a family that forgets what no time point the sink still
    /// owes reads: a sink that reads membership or asks knows it.
    pub(crate) fn owed_and_obs(&mut self) -> (&SettledView, &mut ObservationSequence) {
        let owed = self.sink.owed().expect("a sink that reads membership or asks knows where it may still emit");
        (owed, &mut *self.obs)
    }
}

/// A temporal operator's family: what its keys hold and what the activation
/// does to them. A family reaches its keys from a time message (a sweep:
/// `band` and `on_date`, or `on_band` when the sweep reads the band alone),
/// from the frontiers (`resolve`), or both; each defaults to nothing.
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

    /// Whether the family reads timestamps. One that does not leaves them
    /// unnamed: its time path names the time points alone, and neither dates
    /// its due windows nor sweeps.
    fn reads_timestamps(&self) -> bool {
        true
    }

    /// Whether a fact on `port` can move its key's slot. One that cannot
    /// leaves a key the store holds at its slot and a new key without one, so
    /// the store reads no slot (`upsert_keeping_slot`).
    fn moves_slot(&self, _port: Port) -> bool {
        true
    }

    /// The key a fact on `port` is stored under: the fact itself unless the
    /// family keys a port by some of its columns.
    fn store_key<'t>(&self, _port: Port, tuple: &'t Valuation) -> Cow<'t, Valuation> {
        Cow::Borrowed(tuple)
    }

    /// Whether a key's sweep reads its band and the observation sequence
    /// alone, never the time message (`on_band`): then the messages of an
    /// activation can be swept once, over the hull of their bands
    /// (`SweepMode::Activation`). SINCE and UNTIL read the alpha run at the
    /// message's own time point.
    const SWEEPS_BAND_ALONE: bool = false;

    /// The time points whose keys `m` can change, or `None` (no sweep).
    fn band(&self, _m: &TimeMessage, _obs: &mut ObservationSequence) -> Option<Range<usize>> {
        None
    }

    /// The sweep of `m` over one key, over `band`: by default the sweep of
    /// the band alone (`on_band`).
    fn on_date<K: Sink>(
        &self,
        key: &Valuation,
        state: &mut Self::State,
        _m: &TimeMessage,
        band: Range<usize>,
        cx: &mut Cx<'_, Self::Due, K>,
    ) {
        self.on_band(key, state, band, cx);
    }

    /// The sweep of a band over one key, which reads the band and the
    /// observation sequence alone: that of one message's band, or of the hull
    /// of an activation's (`SWEEPS_BAND_ALONE`).
    fn on_band<K: Sink>(
        &self,
        _key: &Valuation,
        _state: &mut Self::State,
        _band: Range<usize>,
        _cx: &mut Cx<'_, Self::Due, K>,
    ) {
    }

    /// Test, debug and checks builds, under `WalkRule::Filed`: the key `key`,
    /// which the agenda left out of the sweep over `band`, would have changed
    /// nothing the sweep does. By default nothing is checked.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_left_out(&self, _key: &Valuation, _state: &mut Self::State, _band: Range<usize>, _obs: &mut ObservationSequence) {}

    /// The sweep alone, which the tp = ts check runs and expects to change
    /// nothing.
    fn sweep(
        &self,
        _state: &mut Self::State,
        _m: &TimeMessage,
        _band: Range<usize>,
        _obs: &mut ObservationSequence,
    ) -> Vec<Self::Swept> {
        Vec::new()
    }

    /// A fact `tuple` on `port` at `ranges` goes into the state of its key
    /// `key`.
    #[allow(clippy::too_many_arguments)]
    fn on_fact<K: Sink>(
        &self,
        port: Port,
        key: &Valuation,
        tuple: &Valuation,
        state: &mut Self::State,
        entry: Entry,
        ranges: Vec<TransmissionRange>,
        cx: &mut Cx<'_, Self::Due, K>,
    );

    /// After the activation's input: the keys the frontiers reach.
    fn resolve<K: Sink>(&self, _store: &mut KeyedStore<Valuation, Self::State>, _cx: &mut Cx<'_, Self::Due, K>) {}

    /// The end of the stream, while the operator still holds capabilities
    /// (`EosGate::WhileHeld`): what the keys still owe.
    fn on_eos<K: Sink>(&self, _store: &mut KeyedStore<Valuation, Self::State>, _cx: &mut Cx<'_, Self::Due, K>) {}

    /// For a progress that holds its capability and advances it
    /// (`HeldProgress::advancing`): the lowest time point at or above which
    /// the keys can still emit, read at `tp`, below which everything is
    /// settled; `None` when a key cannot tell yet.
    fn settled_gap(&self, _store: &mut KeyedStore<Valuation, Self::State>, tp: usize) -> Option<usize> {
        Some(tp)
    }

    /// For a sink that asks (`Sink::asks`): whether `tuple` holds at `tp`, a
    /// time point the sink's rule found final; `None` while the family cannot
    /// tell (a timestamp it reads is missing). A family that cannot answer
    /// leaves every question open, which can make verdicts late, never wrong.
    fn holds(&self, _store: &mut KeyedStore<Valuation, Self::State>, _tuple: &Valuation, _tp: usize, _obs: &mut ObservationSequence) -> Option<bool> {
        None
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
    /// A verdict of a sweep, which a sink may take in a batch until the walk
    /// ends (`end_walk`).
    fn put_swept(&mut self, stage: &mut OutputStage, obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        self.put(stage, obs, tuple, verdicts);
    }
    /// A sweep's walk over the keys ended.
    fn end_walk(&mut self) {}
    /// Whether the order the verdicts come in matters (SUM, AVG): a sweep then
    /// visits every key in the map's order.
    fn order_sensitive(&self) -> bool {
        false
    }
    /// After the activation's input, before the flush: what the sink held and
    /// can now release, by the time input's frontier `time`, the inputs'
    /// settled set `view` and the clocks.
    fn release(
        &mut self,
        _stage: &mut OutputStage,
        _obs: &mut ObservationSequence,
        _time: AntichainRef<'_, TDataTime>,
        _view: &TimedView,
        _clocks: &Clocks,
    ) {
    }
    /// The end of the stream (`EosGate`): what the sink still holds.
    fn on_eos(&mut self, _stage: &mut OutputStage) {}
    /// Everything held up to `bound` goes out (`Progress::held_release`).
    fn release_to(&mut self, _stage: &mut OutputStage, _bound: usize) {}
    /// The lowest time point the sink still holds a verdict at, which the
    /// progress keeps owed: by default the lowest time point of its owed set
    /// (`owed`), if it knows one.
    fn pending_floor(&self) -> Option<usize> {
        self.owed().and_then(SettledView::floor)
    }
    /// The stretches the sink's release passed in this activation, taken out
    /// (`Entitlement::Released`).
    fn take_released(&mut self) -> Vec<Run> {
        Vec::new()
    }
    /// After the downgrade, with the capabilities still held.
    fn check_held(&self, _caps: &CapabilitySet<TDataTime>) {}
    /// Whether the sink reads where a tuple holds (`put_membership`) instead
    /// of its verdicts: the family then visits a key only where one of its
    /// tuples can start or stop holding.
    fn reads_membership(&self) -> bool {
        false
    }
    /// Where `tuple` holds now. Where the sink no longer owes anything
    /// (`owed`) its membership is final and was given before.
    fn put_membership(&mut self, _tuple: &Valuation, _holding: Holding) {}
    /// Stretches `tuple` holds on besides those it was told, final: what a
    /// family that tells each one once adds (NOT UNTIL's reaches).
    fn add_membership(&mut self, _tuple: &Valuation, _holding: Holding) {}
    /// Before the release: the lowest time point at which the family may still
    /// change a membership it gave (its agenda's lowest slot), and the highest
    /// floor any input shows.
    fn bound_membership(&mut self, _hold: Option<usize>, _seen: Option<usize>) {}
    /// Where the sink may still emit, as a live set, for a sink that knows it
    /// as a set: an asked join, and a sink that reads membership, whose set
    /// is the open tail from what it released. Nothing it emits lies outside
    /// the set, and the set only shrinks, so its family may forget what no
    /// time point in it reads.
    fn owed(&self) -> Option<&SettledView> {
        None
    }
    /// A fact of the input the sink asks with (`TemporalOp::on_probe`), at
    /// the time points of `ranges`.
    fn put_probe(&mut self, _tuple: Valuation, _ranges: Vec<TransmissionRange>) {}
    /// Before the release: the frontier of the input the sink asks with.
    fn bound_probe(&mut self, _frontier: AntichainRef<'_, TDataTime>) {}
    /// Whether the sink asks the family where a tuple holds (`answer`).
    fn asks(&self) -> bool {
        false
    }
    /// After the release: the questions it let go, answered by `holds`
    /// (`Family::holds`), which gives `None` while it cannot tell.
    fn answer(&mut self, _stage: &mut OutputStage, _holds: &mut dyn FnMut(&Valuation, usize) -> Option<bool>) {}
}

/// Where a tuple holds: stretches `[start, stop)`, a stop of `None` for one
/// that has not stopped.
pub(crate) type Holding = Vec<(usize, Option<usize>)>;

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
    fn release(
        &mut self,
        stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        time: AntichainRef<'_, TDataTime>,
        _view: &TimedView,
        _clocks: &Clocks,
    ) {
        self.start.resolve(obs.trace_domain(), time, |tuple, verdicts| stage.push_ranges(tuple, verdicts));
    }

    /// Test builds: the held verdicts can still go out.
    fn check_held(&self, caps: &CapabilitySet<TDataTime>) {
        self.start.check_held_covered(caps.iter().map(|c| c.time()));
    }
}
