//! Test support: a family driven through its hooks one input at a time, in
//! the order an activation of [`super::TemporalOp`] takes them, with every
//! position it put (`Puts`). A time message names its timestamp, wakes the keys the
//! due windows hold for it, then walks the agenda's keys from the start of
//! its band, as a sink that takes its verdicts in no order walks them
//! (`temporal::walk` under `WalkRule::Filed`). The time messages of an
//! activation (`activation`) name their timestamps and fold their bands into
//! a `PendingSweep`, then wake the keys for the highest timestamp and walk
//! once over the hull, as under `SweepMode::Activation`. The store keeps an
//! agenda, and the timestamps are those the time messages give.

use std::collections::BTreeMap;
use std::ops::Range;

use super::temporal::{walk, PendingSweep};
use super::{Clocks, Cx, DatedOrder, DueVisits, Family, Sink, SweepMode, TimePath, WalkRule};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::future_temporal::future_operators::name_record;
use crate::progress::frontiers::Port;
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::progress::time_message::TimeMessage;
use crate::state::store::KeyedStore;
use crate::types::{TransmissionRange, Valuation};

pub(crate) struct Hooks<F: Family> {
    pub family: F,
    pub due: F::Due,
    pub store: KeyedStore<Valuation, F::State>,
    pub obs: ObservationSequence,
    pub clocks: Clocks,
    stage: OutputStage,
    pub put: Puts,
}

/// Every position a family put, by tuple, with how often it was put.
#[derive(Default)]
pub(crate) struct Puts(pub BTreeMap<(Valuation, usize), usize>);

impl Sink for Puts {
    fn put(&mut self, _: &mut OutputStage, _: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        for tp in verdicts.into_iter().flatten() {
            *self.0.entry((tuple.clone(), tp)).or_default() += 1;
        }
    }
}

impl<F: Family> Hooks<F> {
    pub(crate) fn new(family: F, due: F::Due) -> Self {
        Hooks {
            family,
            due,
            store: KeyedStore::new(true),
            obs: ObservationSequence::init(),
            clocks: Clocks::default(),
            stage: OutputStage::default(),
            put: Puts::default(),
        }
    }

    /// The fact `tuple` at `tp` on `port`, as the data path takes it.
    pub(crate) fn fact(&mut self, port: Port, tuple: &Valuation, tp: usize) {
        let ranges = vec![TransmissionRange::Single(tp)];
        name_record(&mut self.clocks.data, &ranges);
        self.clocks.all.name(tp);
        let Hooks { family, due, store, obs, clocks, stage, put } = self;
        let mut cx = Cx::new(obs, due, clocks, &[], put, stage);
        let key = family.store_key(port, tuple);
        let insert = |state: &mut F::State, entry| family.on_fact(port, &key, tuple, state, entry, ranges, &mut cx);
        if family.moves_slot(port) {
            store.upsert(&key, || family.new_state(), insert);
        } else {
            store.upsert_keeping_slot(&key, || family.new_state(), insert);
        }
    }

    /// The time message `m`.
    pub(crate) fn time(&mut self, m: TimeMessage) {
        self.name(&m);
        self.due.dated(m.ts_hi(), &mut self.store, &mut self.obs);
        if let Some(band) = self.family.band(&m, &mut self.obs) {
            self.walk(band, Some(&m));
        }
    }

    /// The time messages `ms` of one activation, swept once over the hull of
    /// their bands (`SweepMode::Activation`).
    pub(crate) fn activation(&mut self, ms: &[TimeMessage]) {
        let mut pending = PendingSweep::default();
        for m in ms {
            self.name(m);
            pending.add(self.family.band(m, &mut self.obs), m.ts_hi());
        }
        let Some((band, ts)) = pending.take() else {
            return;
        };
        self.due.dated(ts, &mut self.store, &mut self.obs);
        if let Some(band) = band {
            self.walk(band, None);
        }
    }

    /// `m` names its time points and its timestamp.
    fn name(&mut self, m: &TimeMessage) {
        self.clocks.time.name_range(m.lo, m.hi);
        self.clocks.all.name_range(m.lo, m.hi);
        self.obs.name(m);
    }

    /// The walk over the keys the agenda files in `band`, of the message `m`
    /// or of an activation (`None`).
    fn walk(&mut self, band: Range<usize>, m: Option<&TimeMessage>) {
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::Filed, agenda: true };
        let Hooks { family, due, store, obs, clocks, stage, put } = self;
        walk("hooks", family, path, store, band, m, Cx::new(obs, due, clocks, &[], put, stage).swept());
    }

    /// The resolve, with each data input's settled set `ports` and the time
    /// input's `time`.
    pub(crate) fn resolve(&mut self, ports: &[SettledView], time: SettledView) {
        self.clocks.time_view = time;
        let Hooks { family, due, store, obs, clocks, stage, put } = self;
        family.resolve(store, &mut Cx::new(obs, due, clocks, ports, put, stage));
    }

    /// The due visit, with the inputs' settled set `view`.
    pub(crate) fn clean(&mut self, view: &TimedView) {
        let Hooks { due, store, obs, clocks, stage, put, .. } = self;
        let converted = due.clean(view, store, obs);
        Cx::new(obs, due, clocks, &[], put, stage).put_all(converted);
    }
}
