//! Test support: a family driven through its hooks one input at a time, in
//! the order an activation of [`super::TemporalOp`] takes them, with every
//! position it put (`Puts`). A time message names its timestamp, wakes the keys the
//! due windows hold for it, then walks the agenda's keys from the start of
//! its band, as a sink that takes its verdicts in no order walks them. The
//! store keeps an agenda, and the timestamps are those the time messages give.

use std::collections::BTreeMap;
use std::ops::Range;

use super::{Clocks, Cx, DueVisits, Family, Sink};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::future_temporal::future_operators::name_record;
use crate::progress::frontiers::Port;
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Stale;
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
        self.clocks.time.name_range(m.lo, m.hi);
        self.clocks.all.name_range(m.lo, m.hi);
        self.obs.name(&m);
        self.due.dated(m.ts_hi(), &mut self.store, &mut self.obs);
        let Hooks { family, due, store, obs, clocks, stage, put } = self;
        if let Some(band) = family.band(&m, obs) {
            let mut cx = Cx::new(obs, due, clocks, &[], put, stage).swept();
            store.walk_band(band.start, band.end, Stale::Abort, "hooks", |key, state| family.on_date(key, state, &m, band.clone(), &mut cx));
        }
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
