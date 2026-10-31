//! `Aggregate`: the sink of a temporal aggregation, whose verdicts are terms
//! that go into their group's aggregate, released once final.

use std::ops::Range;

use timely::dataflow::operators::CapabilitySet;
use timely::progress::frontier::AntichainRef;

use super::final_rule::{FinalRule, PendingWindow};
use super::{Clocks, Sink};
use crate::core::projection::Projection;
use crate::core::run::Run;
use crate::operators::aggregation::table::AggregationTable;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::start_rule::StartRule;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::TimedView;
use crate::types::{TDataTime, Valuation};

/// A verdict of tuple `t` at a time point puts `t`'s term into the aggregate of
/// `t`'s group there. Before the flush, what is final (`FinalRule`) goes out:
/// the erosion over the settled stretches above a live time point, then the
/// prefix up to the highest time point the time input named.
pub(crate) struct Aggregate {
    table: AggregationTable,
    /// The group of a tuple: its group-by columns, in their order.
    group_key: Projection,
    /// The term's column.
    term_index: usize,
    /// SUM and AVG fold their terms in the order they come.
    order_sensitive: bool,
    /// When an aggregate is final.
    rule: FinalRule,
    /// A sweep's terms go in unmerged and each touched group is merged once
    /// at the walk's end (ONCE's, whose walk reaches many keys of a group).
    batched: bool,
    /// tp = ts, a future window: a verdict lies at or before its beta, so a
    /// term below the trace's lowest known time point waits (`StartRule`).
    start: Option<StartRule>,
    /// The stretches the erosion of a future window released in this
    /// activation.
    released: Vec<Run>,
}

impl Aggregate {
    pub(crate) fn new(
        agg_f: AggFunc,
        group_key: Projection,
        term_index: usize,
        window: PendingWindow,
        batched: bool,
        start: Option<StartRule>,
    ) -> Self {
        Aggregate {
            table: AggregationTable::new(agg_f),
            group_key,
            term_index,
            order_sensitive: matches!(agg_f, AggFunc::Sum | AggFunc::Avg),
            rule: FinalRule::new(window),
            batched,
            start,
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
        let Aggregate { table, rule, released, .. } = self;
        let future = matches!(rule.window(), PendingWindow::Future { .. });
        let prefix = rule.step(obs, view, clocks, |run| {
            table.release_range(run.lo, run.hi, stage);
            if future {
                released.push(run);
            }
        });
        if let Some(tp) = prefix {
            table.release(tp, stage);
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
