//! `Join` and `Union`: a conjunction of operands that share variables, and a
//! disjunction, as types.
//!
//! Both hold no capability: each arriving tuple goes out at once under the
//! capability of the message that carried it, joined with the other side
//! (a join) or deduplicated against what was sent before (a union). An
//! activation takes the left operand's messages, reads both inputs'
//! frontiers, cleans the left side below what both have settled, then takes
//! the right operand's messages and cleans the right side. A join's store is
//! the part that differs (`JoinStash`): each side's tuples split into the
//! shared key and the other columns (`KeyedJoin`), or the whole tuple as the
//! key when the operands' attributes match (`PairedJoin`). A union reorders
//! the right operand's tuples into the left operand's column order unless the
//! attributes match.

use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::core::projection::{OutOfRange, Projection};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::SatisfactionSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::relational::relational_operators::JoinWithSide::{self, Lhs, Rhs};
use crate::operators::relational::relational_operators::{
    insert_into_nested_stash, insert_into_shallow_stash, join_with_stash, join_with_stash_equal_key,
};
use crate::progress::settled::{SettledView, TopRule};
use crate::types::{OperatorOptions, TDataTime, TransmissionRange, TransmissionType, Valuation};

type Shallow = HashMap<Valuation, Box<dyn SatisfactionSequence>>;
type Nested = HashMap<Valuation, Shallow>;

/// The store of a join: both sides' tuples.
pub(crate) trait JoinStash {
    /// The tuple `tuple` at `ranges` arrives on `side`: what it adds to its
    /// side, joined with the other side.
    fn insert(
        &mut self,
        side: JoinWithSide,
        tuple: Valuation,
        ranges: Vec<TransmissionRange>,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionType>;

    /// `side` cleaned at `tp`.
    fn clean(&mut self, side: JoinWithSide, tp: usize, cleaner: &mut RelationalStateCleaner);
}

/// Each side's tuples by the shared key, then by the other columns.
pub(crate) struct KeyedJoin {
    lhs: Nested,
    rhs: Nested,
    lhs_split: Projection,
    rhs_split: Projection,
    lhs_key_indices: Vec<usize>,
}

impl KeyedJoin {
    /// The store of a join whose operands share the columns at
    /// `lhs_key_indices` of the left one and `rhs_key_indices` of the right.
    pub(crate) fn new(lhs_key_indices: Vec<usize>, lhs_len: usize, rhs_key_indices: Vec<usize>, rhs_len: usize) -> Self {
        KeyedJoin {
            lhs: HashMap::with_capacity_and_hasher(8, Default::default()),
            rhs: HashMap::with_capacity_and_hasher(8, Default::default()),
            lhs_split: Projection::new(lhs_key_indices.clone(), lhs_len, OutOfRange::Skip),
            rhs_split: Projection::new(rhs_key_indices, rhs_len, OutOfRange::Skip),
            lhs_key_indices,
        }
    }
}

impl JoinStash for KeyedJoin {
    fn insert(
        &mut self,
        side: JoinWithSide,
        tuple: Valuation,
        ranges: Vec<TransmissionRange>,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionType> {
        let (split, own, other) = match side {
            Lhs => (&self.lhs_split, &mut self.lhs, &mut self.rhs),
            Rhs => (&self.rhs_split, &mut self.rhs, &mut self.lhs),
        };
        let (key, non_key) = split.split(&tuple);
        let added = insert_into_nested_stash(key.clone(), non_key.clone(), ranges, own, cleaner);
        if added.is_empty() {
            return Vec::new();
        }
        join_with_stash(key, non_key, added, &self.lhs_key_indices, side, other)
    }

    fn clean(&mut self, side: JoinWithSide, tp: usize, cleaner: &mut RelationalStateCleaner) {
        let own = match side {
            Lhs => &mut self.lhs,
            Rhs => &mut self.rhs,
        };
        own.retain(|_, inner_map| {
            inner_map.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, cleaner));
            !inner_map.is_empty()
        });
    }
}

/// Each side's tuples by the whole tuple: the operands' attributes match.
pub(crate) struct PairedJoin {
    lhs: Shallow,
    rhs: Shallow,
}

impl PairedJoin {
    pub(crate) fn new() -> Self {
        PairedJoin {
            lhs: HashMap::with_capacity_and_hasher(8, Default::default()),
            rhs: HashMap::with_capacity_and_hasher(8, Default::default()),
        }
    }
}

impl JoinStash for PairedJoin {
    fn insert(
        &mut self,
        side: JoinWithSide,
        tuple: Valuation,
        ranges: Vec<TransmissionRange>,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionType> {
        let (own, other) = match side {
            Lhs => (&mut self.lhs, &mut self.rhs),
            Rhs => (&mut self.rhs, &mut self.lhs),
        };
        let added = insert_into_shallow_stash(tuple.clone(), ranges, own, cleaner);
        join_with_stash_equal_key(tuple, added, other)
    }

    fn clean(&mut self, side: JoinWithSide, tp: usize, cleaner: &mut RelationalStateCleaner) {
        let own = match side {
            Lhs => &mut self.lhs,
            Rhs => &mut self.rhs,
        };
        own.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, cleaner));
    }
}

/// The clean-up of a relational operator that holds no capability: a
/// statistics trigger per side, and both inputs' frontiers.
struct Cleaning<const N: usize> {
    cleaners: [RelationalStateCleaner; N],
    data: SettledView,
}

impl<const N: usize> Cleaning<N> {
    fn new(option: &OperatorOptions) -> Self {
        let cleaner = || RelationalStateCleaner::init(option.get_relational_clean_up(), option.get_clean_up_step());
        Cleaning { cleaners: std::array::from_fn(|_| cleaner()), data: SettledView::new() }
    }

    /// Cleaner `i`'s cut, if its trigger fires; `clean` cleans there, and the
    /// trigger adapts.
    fn clean(&mut self, i: usize, clean: impl FnOnce(usize, &mut RelationalStateCleaner)) {
        if let Some(tp) = self.cleaners[i].highest_tp_to_clean_up(self.data.prefix(TopRule::Block)) {
            clean(tp, &mut self.cleaners[i]);
            self.cleaners[i].dynamic_adapting();
        }
    }
}

/// `lhs AND rhs` with shared variables, over the store `stash`.
pub(crate) fn join_stream<'scope, St: JoinStash + 'static>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
    mut stash: St,
    option: OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    lhs.binary_frontier(rhs, Pipeline, Pipeline, "Join", move |_, _| {
        let mut cleaning: Cleaning<2> = Cleaning::new(&option);
        move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
            lhs_input.for_each_time(|time, data| {
                for (tuple, ranges) in data.flat_map(|d| d.drain(..)) {
                    let mut joined = stash.insert(Lhs, tuple, ranges, &mut cleaning.cleaners[0]);
                    if !joined.is_empty() {
                        output.session(&time).give_container(&mut joined);
                    }
                }
                cleaning.cleaners[0].register_time(time.time().clone());
            });
            cleaning.data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);
            cleaning.clean(0, |tp, cleaner| stash.clean(Lhs, tp, cleaner));
            rhs_input.for_each_time(|time, data| {
                for (tuple, ranges) in data.flat_map(|d| d.drain(..)) {
                    let mut joined = stash.insert(Rhs, tuple, ranges, &mut cleaning.cleaners[1]);
                    if !joined.is_empty() {
                        output.session(&time).give_container(&mut joined);
                    }
                }
                cleaning.cleaners[1].register_time(time.time().clone());
            });
            cleaning.clean(1, |tp, cleaner| stash.clean(Rhs, tp, cleaner));
        }
    })
}

/// `lhs OR rhs`: each tuple goes out once per time point, in the left
/// operand's column order (`to_lhs_order`, `None` when the operands'
/// attributes match). Both sides share one store and one clean-up, which
/// runs once both inputs' messages are in.
pub(crate) fn union_stream<'scope>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
    to_lhs_order: Option<Projection>,
    option: OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    let mut stash: Shallow = HashMap::with_capacity_and_hasher(8, Default::default());
    lhs.binary_frontier(rhs, Pipeline, Pipeline, "Union", move |_, _| {
        let mut cleaning: Cleaning<1> = Cleaning::new(&option);
        move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
            lhs_input.for_each_time(|time, data| {
                for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                    let res = insert_into_shallow_stash(tuple.clone(), sats, &mut stash, &mut cleaning.cleaners[0]);
                    if !res.is_empty() {
                        output.session(&time).give((tuple, res))
                    }
                }
                cleaning.cleaners[0].register_time(time.time().clone());
            });
            rhs_input.for_each_time(|time, data| {
                for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                    let tuple = match &to_lhs_order {
                        Some(order) => order.gather(&tuple),
                        None => tuple,
                    };
                    let res = insert_into_shallow_stash(tuple.clone(), sats, &mut stash, &mut cleaning.cleaners[0]);
                    if !res.is_empty() {
                        output.session(&time).give((tuple, res))
                    }
                }
                cleaning.cleaners[0].register_time(time.time().clone());
            });
            cleaning.data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);
            cleaning.clean(0, |tp, cleaner| stash.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, cleaner)));
        }
    })
}
