//! `Aggregate`: the sink of a temporal aggregation, whose verdicts are terms
//! that go into their group's aggregate, released once final.

use std::ops::Range;

use timely::dataflow::operators::CapabilitySet;
use timely::progress::frontier::AntichainRef;

use super::{Clocks, Sink};
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::core::projection::Projection;
use crate::operators::aggregation::table::{AggregationTable, Erosion};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::{TimedView, TopRule, EOS_UNBOUNDED};
use crate::types::{TDataTime, Valuation};

/// A verdict of tuple `t` at a time point puts `t`'s term into the aggregate of
/// `t`'s group there. An aggregate is released once its window is settled,
/// by two passes before the flush: the erosion over the settled stretches
/// above a live time point (a bounded window only, which does not reach back
/// forever), and the scalar pass over the settled prefix, up to the highest
/// time point the time input named.
pub(crate) struct Aggregate {
    table: AggregationTable,
    /// The group of a tuple: its group-by columns, in their order.
    group_key: Projection,
    /// The term's column.
    term_index: usize,
    /// SUM and AVG fold their terms in the order they come.
    order_sensitive: bool,
    erosion: Option<Erosion>,
    /// A sweep's terms go in unmerged and each touched group is merged once
    /// at the walk's end (ONCE's, whose walk reaches many keys of a group).
    batched: bool,
    scalar: NotificatorWithMemory,
}

impl Aggregate {
    pub(crate) fn new(
        agg_f: AggFunc,
        group_key: Projection,
        term_index: usize,
        erosion: Option<Erosion>,
        batched: bool,
    ) -> Self {
        Aggregate {
            table: AggregationTable::new(agg_f),
            group_key,
            term_index,
            order_sensitive: matches!(agg_f, AggFunc::Sum | AggFunc::Avg),
            erosion,
            batched,
            scalar: NotificatorWithMemory::init(),
        }
    }
}

impl Sink for Aggregate {
    fn put(&mut self, _stage: &mut OutputStage, _obs: &ObservationSequence, tuple: Valuation, verdicts: Vec<Range<usize>>) {
        let term = tuple[self.term_index].clone();
        self.table.insert(self.group_key.gather(&tuple), term, verdicts);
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

    /// The erosion releases what the prefix pass cannot reach above a live
    /// time point; the cut has no end of stream. Both passes go out in the
    /// activation's one partitioned flush.
    fn release(
        &mut self,
        stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        _time: AntichainRef<'_, TDataTime>,
        view: &TimedView,
        clocks: &Clocks,
    ) {
        if let Some(erosion) = self.erosion {
            self.table.release_eroded(view.cut(EOS_UNBOUNDED).settled_stretches(), erosion, obs, stage, |_| {});
        }
        if let Some(highest) = clocks.time.highest() {
            self.scalar.register_time_point(highest);
        }
        if let Some(tp) = self.scalar.highest_tp(view.prefix(TopRule::Block)) {
            self.table.release(tp, stage);
        }
    }

    fn pending_floor(&self) -> Option<usize> {
        self.table.lowest_pending()
    }

    /// Test and checks builds: every parked aggregate lies under a
    /// capability of the operator.
    fn check_held(&self, _caps: &CapabilitySet<TDataTime>) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        crate::types::check_parked_covered(_caps, self.table.pending_spans());
    }
}
