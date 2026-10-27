//! `Aggregate`: the sink of a temporal aggregation, whose verdicts are terms
//! that go into their group's aggregate, released once final.

use std::ops::Range;

use timely::dataflow::operators::CapabilitySet;
use timely::progress::frontier::AntichainRef;

use super::{Clocks, Sink};
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::core::projection::Projection;
use crate::core::run::Run;
use crate::operators::aggregation::table::{AggregationTable, Erosion};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::operators::start_rule::StartRule;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::{TimedView, TopRule};
use crate::types::{TDataTime, Valuation};

/// Where an aggregate's window lies, which decides when it is final.
#[derive(Clone, Copy)]
pub(crate) enum AggregateWindow {
    /// A past window: final once its positions are settled, by the prefix,
    /// and above a live time point by `erosion` (a bounded window only, which
    /// does not reach back forever). The erosion's cut ends at the time
    /// input's end of stream.
    Past { erosion: Option<Erosion> },
    /// A bounded future window ending at `b`: final once the whole window is
    /// settled. The erosion's cut ends at the time input's end of stream, and
    /// the prefix pass releases strictly below `safe_cut_off(tp, b)` (a later
    /// beta with a tied timestamp still reaches its window's edge).
    Future { b: usize },
    /// A future window without an end: a beta at any later time point can
    /// still reach any position, so nothing is final before the end of the
    /// stream.
    Unbounded,
    /// A past window on the LETPAST cycle: the progress decides what is final
    /// (`LetPastProgress`), and the sink releases nothing of its own.
    Cycle,
}

/// A verdict of tuple `t` at a time point puts `t`'s term into the aggregate of
/// `t`'s group there. Before the flush, what is final goes out: the erosion
/// over the settled stretches above a live time point, then the prefix pass
/// up to the highest time point the time input named.
pub(crate) struct Aggregate {
    table: AggregationTable,
    /// The group of a tuple: its group-by columns, in their order.
    group_key: Projection,
    /// The term's column.
    term_index: usize,
    /// SUM and AVG fold their terms in the order they come.
    order_sensitive: bool,
    window: AggregateWindow,
    /// A sweep's terms go in unmerged and each touched group is merged once
    /// at the walk's end (ONCE's, whose walk reaches many keys of a group).
    batched: bool,
    /// tp = ts, a future window: a verdict lies at or before its beta, so a
    /// term below the trace's lowest known time point waits (`StartRule`).
    start: Option<StartRule>,
    scalar: NotificatorWithMemory,
    /// The stretches the erosion released in this activation.
    released: Vec<Run>,
}

impl Aggregate {
    pub(crate) fn new(
        agg_f: AggFunc,
        group_key: Projection,
        term_index: usize,
        window: AggregateWindow,
        batched: bool,
        start: Option<StartRule>,
    ) -> Self {
        Aggregate {
            table: AggregationTable::new(agg_f),
            group_key,
            term_index,
            order_sensitive: matches!(agg_f, AggFunc::Sum | AggFunc::Avg),
            window,
            batched,
            start,
            scalar: NotificatorWithMemory::init(),
            released: Vec::new(),
        }
    }

    fn insert(&mut self, tuple: &Valuation, verdicts: Vec<Range<usize>>) {
        let term = tuple[self.term_index].clone();
        self.table.insert(self.group_key.gather(tuple), term, verdicts);
    }
}

impl Sink for Aggregate {
    fn put(&mut self, _stage: &mut OutputStage, obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        let verdicts = match &mut self.start {
            Some(start) => start.admit(&tuple, verdicts, obs.trace_domain()),
            None => verdicts,
        };
        if !verdicts.is_empty() {
            self.insert(&tuple, verdicts);
        }
    }

    fn put_swept(&mut self, stage: &mut OutputStage, obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        if !self.batched {
            return self.put(stage, obs, tuple, verdicts);
        }
        let term = tuple[self.term_index].clone();
        self.table.insert_batched(self.group_key.gather(&tuple), term, verdicts);
    }

    /// Every key of a group added its term in the walk: each touched group is
    /// merged once, not after every key.
    fn end_walk(&mut self) {
        if self.batched {
            self.table.finish_batch();
        }
    }

    fn order_sensitive(&self) -> bool {
        self.order_sensitive
    }

    /// The held terms whose time points joined the trace go in first. The
    /// erosion releases what the prefix pass cannot reach above a live time
    /// point. Everything released goes out in the activation's partitioned
    /// flush.
    fn release(
        &mut self,
        stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        time: AntichainRef<'_, TDataTime>,
        view: &TimedView,
        clocks: &Clocks,
    ) {
        if let Some(start) = &mut self.start {
            let mut joined = Vec::new();
            start.resolve(obs.trace_domain(), time, |tuple, verdicts| joined.push((tuple, verdicts)));
            for (tuple, verdicts) in joined {
                self.insert(&tuple, verdicts);
            }
        }
        if let AggregateWindow::Unbounded | AggregateWindow::Cycle = self.window {
            return;
        }
        match self.window {
            AggregateWindow::Past { erosion: Some(erosion) } => {
                self.table.release_eroded(view.cut(clocks.time.eos()).settled_stretches(), erosion, obs, stage, |_| {});
            }
            AggregateWindow::Past { erosion: None } | AggregateWindow::Unbounded | AggregateWindow::Cycle => {}
            AggregateWindow::Future { b } => {
                let released = &mut self.released;
                let stretches = view.cut(clocks.time.eos()).settled_stretches();
                self.table.release_eroded(stretches, Erosion::Future { b }, obs, stage, |run| released.push(run));
            }
        }
        if let Some(highest) = clocks.time.highest() {
            self.scalar.register_time_point(highest);
        }
        let Some(tp) = self.scalar.highest_tp(view.prefix(TopRule::Block)) else {
            return;
        };
        match self.window {
            AggregateWindow::Past { .. } => self.table.release(tp, stage),
            AggregateWindow::Unbounded | AggregateWindow::Cycle => {}
            AggregateWindow::Future { b } => {
                if let Some(a) = safe_cut_off(tp, b, obs).filter(|a| *a > 0) {
                    self.table.release(a - 1, stage);
                }
            }
        }
    }

    /// Every aggregate still held goes out.
    fn on_eos(&mut self, stage: &mut OutputStage) {
        self.table.release_all(stage);
    }

    /// The aggregates up to `bound` go out.
    fn release_to(&mut self, stage: &mut OutputStage, bound: usize) {
        self.table.release(bound, stage);
    }

    fn pending_floor(&self) -> Option<usize> {
        self.table.lowest_pending()
    }

    fn take_released(&mut self) -> Vec<Run> {
        std::mem::take(&mut self.released)
    }

    /// Test and checks builds: every parked aggregate lies under a capability
    /// of the operator, and (test builds) every held term can still go in.
    fn check_held(&self, caps: &CapabilitySet<TDataTime>) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        crate::types::check_parked_covered(caps, self.table.pending_spans());
        if let Some(start) = &self.start {
            start.check_held_covered(caps.iter().map(|c| c.time()));
        }
    }
}
