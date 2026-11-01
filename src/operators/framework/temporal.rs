//! `TemporalOp`: an activation of a temporal operator, in its fixed order.

use std::ops::Range;

use timely::dataflow::operators::{Capability, InputCapability};
use timely::progress::frontier::AntichainRef;

use super::{
    Clocks, Cx, DatedOrder, DueVisits, EndPath, EosGate, Family, Progress, Sink, SweepMode, TimePath, VisitOrder,
    WalkRule,
};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_operators::name_record;
use crate::operators::past_temporal::past_operators::cut_above;
use crate::operators::skipped_sweep::check_skipped_sweep;
use crate::operators::temporal_shared_functions::band_hull;
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, Port};
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Stale;
use crate::state::store::KeyedStore;
use crate::types::{TDataTime, TransmissionType, Valuation};

/// A temporal operator: its family's keys, its due windows, its staged
/// verdicts and its progress, and what every operator reads (the timestamps,
/// the inputs' clocks, their settled set), driven in the order of the module
/// doc.
pub(crate) struct TemporalOp<F: Family, K: Sink, P: Progress> {
    /// The operator's name, for the debug checks.
    name: &'static str,
    family: F,
    path: TimePath,
    end: EndPath,
    obs: ObservationSequence,
    /// Every key's state, and the agenda if the time path keeps one.
    store: KeyedStore<Valuation, F::State>,
    due: F::Due,
    clocks: Clocks,
    /// Each data input's settled set, reread at the end of every activation
    /// before `resolve`.
    ports: Vec<SettledView>,
    /// The inputs' settled set (the time input's and the family's data
    /// inputs'), reread at the end of every activation before the sink's
    /// release, for it, the due visit and the progress.
    view: TimedView,
    sink: K,
    stage: OutputStage,
    progress: P,
    /// The time messages of the activation not swept yet
    /// (`SweepMode::Activation`).
    pending: PendingSweep,
}

/// The time messages an activation named and has not swept yet
/// (`SweepMode::Activation`): the hull of their bands, each read as its
/// message named its timestamp, and the highest timestamp they named, which
/// the due windows learn once.
#[derive(Default)]
pub(crate) struct PendingSweep {
    band: Option<Range<usize>>,
    ts: Option<usize>,
}

impl PendingSweep {
    /// A message whose highest timestamp is `ts` and whose band is `band`
    /// (`None`: it selects none).
    pub(crate) fn add(&mut self, band: Option<Range<usize>>, ts: usize) {
        self.band = band_hull(self.band.take(), band);
        self.ts = Some(self.ts.map_or(ts, |seen| seen.max(ts)));
    }

    /// What is pending, taken out: the hull of the bands (`None`: no message
    /// selected one) and the highest timestamp; `None` when no message is
    /// pending.
    pub(crate) fn take(&mut self) -> Option<(Option<Range<usize>>, usize)> {
        let ts = self.ts.take()?;
        Some((self.band.take(), ts))
    }
}

impl<F: Family, K: Sink, P: Progress> TemporalOp<F, K, P> {
    pub(crate) fn new(
        name: &'static str,
        family: F,
        due: F::Due,
        path: TimePath,
        end: EndPath,
        obs: ObservationSequence,
        sink: K,
        progress: P,
    ) -> Self {
        assert!(
            path.sweep != SweepMode::Activation || F::SWEEPS_BAND_ALONE,
            "{name}: a family whose sweep reads its time message is swept one message at a time"
        );
        TemporalOp {
            name,
            family,
            path,
            end,
            obs,
            store: KeyedStore::new(path.agenda),
            due,
            clocks: Clocks::default(),
            ports: Vec::new(),
            view: TimedView::new(),
            sink,
            stage: OutputStage::with_capacity(8),
            progress,
            pending: PendingSweep::default(),
        }
    }

    /// The time path: a time message at `time` (`None` when it names no time
    /// point) names its time points and, if the family reads them, their
    /// timestamps, then reaches the keys it can change. The timestamp enters
    /// the observation sequence before anything reads it. Under
    /// `SweepMode::Activation` the message only adds its band, read right
    /// after it named its timestamp, to the activation's pending sweep
    /// (`sweep_pending`).
    pub(crate) fn on_time(&mut self, time: &TDataTime, message: Option<TimeMessage>) {
        self.due.register_time(time);
        let Some(m) = message else {
            return;
        };
        self.progress.on_time(m.lo, m.hi);
        self.clocks.time.name_range(m.lo, m.hi);
        self.clocks.all.name_range(m.lo, m.hi);
        if !self.family.reads_timestamps() {
            return;
        }
        self.obs.name(&m);
        if self.path.sweep == SweepMode::Activation {
            let band = self.family.band(&m, &mut self.obs);
            self.pending.add(band, m.ts_hi());
            return;
        }
        // A timestamp can make window ends known.
        if self.path.dated == DatedOrder::BeforeWalk {
            self.due.dated(m.ts_hi(), &mut self.store, &mut self.obs);
        }
        self.sweep(&m);
        if self.path.dated == DatedOrder::AfterWalk {
            self.due.dated(m.ts_hi(), &mut self.store, &mut self.obs);
        }
    }

    /// The sweep of a time message over the keys of its band.
    fn sweep(&mut self, m: &TimeMessage) {
        if self.path.sweep == (SweepMode::Identity { check: false }) {
            return;
        }
        let Some(band) = self.family.band(m, &mut self.obs) else {
            return;
        };
        let TemporalOp { name, family, path, obs, store, due, clocks, ports, sink, stage, .. } = self;
        if path.sweep == (SweepMode::Identity { check: true }) {
            check_skipped_sweep(name, m, store.iter_mut(), |state| family.sweep(state, m, band.clone(), obs));
            return;
        }
        walk(name, family, *path, store, band, Some(m), Cx::new(obs, due, clocks, ports, sink, stage).swept());
    }

    /// The sweep of the activation's time messages (`SweepMode::Activation`),
    /// once, before the activation's first fact, its first probe fact or its
    /// end, whichever comes first: the due windows learn the highest timestamp
    /// the messages named, before or after the walk over the keys of the hull
    /// of their bands. Every message has named its timestamp by then, so each
    /// key's update reads them all, and every message's band lies in the
    /// hull: the keys emit at least what the sweeps one message at a time
    /// would have (a parked beta whose timestamp one message bounds without
    /// selecting it can be placed at once), each verdict once, and a parked
    /// beta is placed before the activation's due visit. A due window filed
    /// before the walk only schedules a visit, which computes the window
    /// again; a key whose window the walk moves down is lowered by its family.
    fn sweep_pending(&mut self) {
        let Some((band, ts)) = self.pending.take() else {
            return;
        };
        if self.path.dated == DatedOrder::BeforeWalk {
            self.due.dated(ts, &mut self.store, &mut self.obs);
        }
        if let Some(band) = band {
            let TemporalOp { name, family, path, obs, store, due, clocks, ports, sink, stage, .. } = self;
            walk(name, family, *path, store, band, None, Cx::new(obs, due, clocks, ports, sink, stage).swept());
        }
        if self.path.dated == DatedOrder::AfterWalk {
            self.due.dated(ts, &mut self.store, &mut self.obs);
        }
    }

    /// The data path: the facts of a message on `port` go into their keys.
    pub(crate) fn on_data(
        &mut self,
        port: Port,
        message: &InputCapability<TDataTime>,
        facts: impl Iterator<Item = TransmissionType>,
    ) {
        self.sweep_pending();
        self.due.register_time(message.time());
        let Some((lo, _)) = message.time().bounds() else {
            return;
        };
        self.clocks.all.name(lo);
        self.progress.on_message(port, message);
        let TemporalOp { family, obs, store, due, clocks, ports, sink, stage, .. } = self;
        let moves_slot = family.moves_slot(port);
        for (tuple, ranges) in facts {
            name_record(&mut clocks.data, &ranges);
            let mut cx = Cx::new(obs, due, clocks, ports, sink, stage);
            let key = family.store_key(port, &tuple);
            // The store files a new key at its slot, and refiles an existing
            // one whose slot the insert moved.
            let insert = |state: &mut F::State, entry| family.on_fact(port, &key, &tuple, state, entry, ranges, &mut cx);
            if moves_slot {
                store.upsert(&key, || family.new_state(), insert);
            } else {
                store.upsert_keeping_slot(&key, || family.new_state(), insert);
            }
        }
    }

    /// The probe path: the facts of a message on the input the sink asks with
    /// go to the sink as they are; the family's keys never see them.
    pub(crate) fn on_probe(&mut self, message: &InputCapability<TDataTime>, facts: impl Iterator<Item = TransmissionType>) {
        self.sweep_pending();
        let Some((lo, _)) = message.time().bounds() else {
            return;
        };
        self.clocks.all.name(lo);
        for (tuple, ranges) in facts {
            name_record(&mut self.clocks.data, &ranges);
            self.sink.put_probe(tuple, ranges);
        }
    }

    /// Before `end_activation`: the frontier of the input the sink asks with.
    pub(crate) fn probe_frontier(&mut self, frontier: AntichainRef<'_, TDataTime>) {
        self.sink.bound_probe(frontier);
    }

    /// The end of an activation: the keys the frontiers reach, what the sink
    /// releases, the ceiling cut, the flush and the due visit (in the
    /// operator's order), the end of the stream, the downgrade last, and the
    /// checks.
    pub(crate) fn end_activation<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        // The activation's time messages reach the keys before the ports and
        // the time input's settled set are reread, as each message's own
        // sweep would.
        self.sweep_pending();
        self.ports.resize_with(data.len(), SettledView::new);
        for (view, frontier) in self.ports.iter_mut().zip(data) {
            view.reread([frontier.clone()]);
        }
        self.clocks.time_view.reread([time.clone()]);
        {
            let TemporalOp { family, obs, store, due, clocks, ports, sink, stage, .. } = self;
            family.resolve(store, &mut Cx::new(obs, due, clocks, ports, sink, stage));
        }
        self.view.reread(Frontiers { time, data }, F::INPUTS);
        // A sink that reads membership releases below the lowest time point
        // where the family may still change one, and learns how far the
        // inputs' floors reached.
        if self.sink.reads_membership() {
            let seen = self.ports.iter().map(SettledView::floor).chain([self.clocks.time_view.floor()]).flatten().max();
            self.sink.bound_membership(self.store.lowest_slot(), seen);
        }
        self.sink.release(&mut self.stage, &mut self.obs, time, &self.view, &self.clocks);
        // A sink that asks has its questions answered off the keys.
        if self.sink.asks() {
            let TemporalOp { family, obs, store, sink, stage, .. } = self;
            sink.answer(stage, &mut |tuple, tp| family.holds(store, tuple, tp, obs));
        }
        // A held capability's operator releases up to the keys' gap when it
        // rose (`HeldRead::Released`).
        let bound = {
            let TemporalOp { family, store, progress, view, .. } = self;
            progress.held_release(view, |tp| family.settled_gap(store, tp))
        };
        if let Some(bound) = bound {
            self.sink.release_to(&mut self.stage, bound);
        }
        // An aggregation on the LETPAST cycle releases its lowest parked
        // position once final (`LetPastProgress`).
        if let Some(bound) = self.progress.cycle_release(time.clone(), data, self.sink.pending_floor(), &mut self.obs) {
            self.sink.release_to(&mut self.stage, bound);
        }
        if self.end.visit == VisitOrder::BeforeFlush {
            self.visit();
        }
        // An operator emits only at time points that exist: once the time
        // domain is closed, none above its ceiling.
        if self.end.cut_at_ceiling && !self.stage.is_empty() {
            if let Some(ceiling) = time_domain_ceiling(time, || self.obs.highest_resolved_tp()) {
                self.stage.retain(|_, ranges| cut_above(ranges, ceiling));
            }
        }
        self.progress.flush(&mut self.stage, &mut give);
        if self.end.visit == VisitOrder::AfterFlush {
            self.visit();
        }
        // A held capability advances before the end of the stream, whose
        // flush goes out under it.
        {
            let TemporalOp { family, store, progress, view, ports, .. } = self;
            progress.advance(view, ports, |tp| family.settled_gap(store, tp));
        }
        // The end of the stream: what the keys still owe goes out under the
        // capabilities the previous activation's owed set left, before the
        // downgrade.
        let eos = match self.end.eos {
            EosGate::Never => false,
            EosGate::WhileHeld => self.view.at_top() && self.progress.holds(),
            EosGate::Always => self.view.at_top(),
        };
        if eos {
            let TemporalOp { family, obs, store, due, clocks, ports, sink, stage, .. } = self;
            family.on_eos(store, &mut Cx::new(obs, due, clocks, ports, sink, stage));
            self.sink.on_eos(&mut self.stage);
            self.progress.flush(&mut self.stage, &mut give);
        }
        let (pending, released) = (self.sink.pending_floor(), self.sink.take_released());
        self.progress.publish(time, data, &self.view, &self.clocks, pending, self.sink.owed(), released, &mut self.obs);
        // Activation-end check: the agenda files each key at its slot.
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.store.check_coherent(self.name);
        self.sink.check_held(self.progress.held());
    }

    /// The due visit: the keys whose due window the settled set covers; the
    /// agenda follows each visited key's slot. The verdicts a visit converts
    /// are staged. A family whose sink asks keeps what a question can still
    /// read: its due windows count as settled only what the sink no longer
    /// owes (`Sink::owed`, which only shrinks), so a key goes only once no
    /// question still owed can read it.
    fn visit(&mut self) {
        let capped;
        let view = if self.sink.asks() {
            capped = self.view.with_live(self.sink.owed().expect("a sink that asks knows where it may still emit"));
            &capped
        } else {
            &self.view
        };
        let converted = self.due.clean(view, &mut self.store, &mut self.obs);
        let TemporalOp { obs, due, clocks, ports, sink, stage, .. } = self;
        Cx::new(obs, due, clocks, ports, sink, stage).put_all(converted);
    }
}

/// One sweep's walk over the keys of `band`, by the time path's walk rule:
/// the sweep of the time message `m` at each key (`Family::on_date`), or for
/// the sweep of an activation's messages (`m` is `None`) the sweep of the
/// band alone (`Family::on_band`). A band from 0 (unless the agenda files
/// only the keys a message can change), a store without an agenda, or a sink
/// that takes the verdicts in order visits every key in the map's order;
/// otherwise the keys the agenda files at the band's start or above. Both
/// pass over the keys whose state rejects the band, which a sweep leaves as
/// it is. Test, debug and checks builds check, under `WalkRule::Filed`, that
/// a key the agenda leaves out would have changed nothing the walk does. The
/// sweep of an activation runs that check once, against the hull: a key that
/// one message's band would have left out but the hull covers is not
/// checked against that band.
pub(crate) fn walk<F: Family, K: Sink>(
    name: &'static str,
    family: &F,
    path: TimePath,
    store: &mut KeyedStore<Valuation, F::State>,
    band: Range<usize>,
    m: Option<&TimeMessage>,
    mut cx: Cx<'_, F::Due, K>,
) {
    let every_key = (band.start == 0 && path.walk != WalkRule::Filed) || !path.agenda || cx.order_sensitive();
    {
        let visit = |key: &Valuation, state: &mut F::State| match m {
            Some(m) => family.on_date(key, state, m, band.clone(), &mut cx),
            None => family.on_band(key, state, band.clone(), &mut cx),
        };
        match path.walk {
            WalkRule::FullAtZero | WalkRule::Filed if every_key => store.walk_all(band.start, band.end, visit),
            WalkRule::FullAtZero | WalkRule::Filed => store.walk_band(band.start, band.end, Stale::Abort, name, visit),
            WalkRule::FullAlways => store.for_each_mut(visit),
        }
    }
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    if path.walk == WalkRule::Filed {
        for (key, state) in store.iter_mut() {
            if crate::state::agenda::Banded::band_reject(state, band.start, band.end) {
                family.check_left_out(key, state, band.clone(), cx.obs);
            }
        }
    }
    cx.end_walk();
}

#[cfg(test)]
mod sweep_mode_tests {
    use super::Family;
    use crate::operators::future_temporal::eventually_family::Eventually;
    use crate::operators::future_temporal::not_until_family::NotUntil;
    use crate::operators::future_temporal::until_family::Until;
    use crate::operators::past_temporal::not_since_family::NotSince;
    use crate::operators::past_temporal::once_family::Once;
    use crate::operators::past_temporal::since_family::Since;

    /// ONCE and EVENTUALLY sweep a band alone and can sweep an activation
    /// once; SINCE and UNTIL read the alpha run at the message's own time
    /// point, and NOT SINCE and NOT UNTIL never sweep, so `TemporalOp::new`
    /// refuses `SweepMode::Activation` for them.
    #[test]
    fn only_the_families_whose_sweep_reads_its_band_alone_sweep_per_activation() {
        assert!(<Once as Family>::SWEEPS_BAND_ALONE);
        assert!(<Eventually as Family>::SWEEPS_BAND_ALONE);
        assert!(!<Since as Family>::SWEEPS_BAND_ALONE);
        assert!(!<Until as Family>::SWEEPS_BAND_ALONE);
        assert!(!<NotSince as Family>::SWEEPS_BAND_ALONE);
        assert!(!<NotUntil as Family>::SWEEPS_BAND_ALONE);
    }
}
