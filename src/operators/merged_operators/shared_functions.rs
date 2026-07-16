use std::collections::{HashMap};
use std::ops::Range;
use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually_multi, init_overlap_free_future_next_multi};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once_multi, init_overlap_free_past_prev_multi};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::TruncationFunction;

use crate::operators::future_temporal::future_shared_functionalities::{eventually_relevant_range_0_b_special, eventually_relevant_range_a_b_special, eventually_relevant_range_a_inf_special};
use crate::operators::merged_operators::merged_relational_operators::operator_interfaces::future_ops::{init_eventually_merged_connectives, init_future_anti_join_alpha, init_future_anti_join_beta};
use crate::operators::merged_operators::merged_relational_operators::operator_interfaces::past_ops::{init_once_merged_connectives, init_past_anti_join_alpha, init_past_anti_join_beta};
use crate::operators::merged_operators::merged_relational_operators::operator_interfaces::relational_ops::{init_anti_alpha_base_merged_connectives, init_anti_beta_base_merged_connectives, init_base_merged_connectives};
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_types::{AlphaSequenceConstructor, BetaSequenceConstructor, MergedTemporalOperator, RelevantRangeFunction, SequenceConstructor, SequenceConstructorConnective};
use crate::operators::merged_operators::types::{CleanUpMode, StateCleaner, TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence};
use crate::operators::past_temporal::past_shared_functionalities::{once_relevant_range_0_a_inf_special, once_relevant_range_0_b_special, once_relevant_range_a_b_special};
use crate::timeunits::TimeInterval;
use crate::TS;
use crate::types::{flatten_transmission_ranges, MultiTemporal, OperatorOptions, TransmissionRange, Valuation};

pub fn init_temporal(
    operator: MergedTemporalOperator,
    interval: TimeInterval,
) -> (
    HashMap<Valuation, Box<dyn MultiTemporal>>,
    TimeInterval,
    SequenceConstructor,
    RelevantRangeFunction,
    TruncationFunction,
) {
    (
        HashMap::new(),
        interval,
        constructor_temporal(operator.clone()),
        init_relevant_range_function(operator, interval),
        place_holder_truncate,
    )
}

pub fn place_holder_truncate(
    v: Vec<TransmissionRange>,
    _interval: TimeInterval,
    _obs: &mut ObservationSequence,
) -> Vec<usize> {
    flatten_transmission_ranges(v)
}

pub fn init_relevant_range_function(
    operator: MergedTemporalOperator,
    interval: TimeInterval,
) -> RelevantRangeFunction {
    match operator {
        MergedTemporalOperator::Eventually => {
            if interval.get_start() == 0 {
                eventually_relevant_range_0_b_special
            } else {
                eventually_relevant_range_a_b_special
            }
        }
        MergedTemporalOperator::Once => {
            if interval.is_infinite() {
                once_relevant_range_0_a_inf_special
            } else {
                if interval.get_start() == 0 {
                    once_relevant_range_0_b_special
                } else {
                    once_relevant_range_a_b_special
                }
            }
        }
        MergedTemporalOperator::Next | MergedTemporalOperator::Prev => {
            |_, _, _, tp| Some((if tp > 0 { tp - 1 } else { 0 })..tp + 1)
        }
    }
}

pub fn constructor_temporal(operator: MergedTemporalOperator) -> SequenceConstructor {
    match operator {
        MergedTemporalOperator::Eventually => init_overlap_free_future_eventually_multi,
        MergedTemporalOperator::Next => init_overlap_free_future_next_multi,
        MergedTemporalOperator::Once => init_overlap_free_past_once_multi,
        MergedTemporalOperator::Prev => init_overlap_free_past_prev_multi,
    }
}

pub fn operator_typ_to_state_cleaner(
    operator_typ: OperatorTyp,
    options: OperatorOptions,
) -> StateCleaner {
    match operator_typ {
        OperatorTyp::FutureOp(_) => {
            let cleaner = TemporalStateCleanerSpecial::init(
                options.get_future_temporal_clean_up(),
                options.get_clean_up_step(),
            );
            StateCleaner::TemporalCleaner(cleaner, CleanUpMode::Future)
        }
        OperatorTyp::PastOp(_) => {
            let cleaner = TemporalStateCleanerSpecial::init(
                options.get_past_temporal_clean_up(),
                options.get_clean_up_step(),
            );
            StateCleaner::TemporalCleaner(cleaner, CleanUpMode::Past)
        }
        OperatorTyp::BaseOp => {
            let cleaner = RelationalStateCleaner::init(
                options.get_relational_clean_up(),
                options.get_clean_up_step(),
            );
            StateCleaner::RelationalCleaner(cleaner)
        }
    }
}

pub fn constructor_connective(operator: OperatorTyp) -> SequenceConstructorConnective {
    match operator {
        OperatorTyp::FutureOp(_) => init_eventually_merged_connectives,
        OperatorTyp::PastOp(_) => init_once_merged_connectives,
        OperatorTyp::BaseOp => init_base_merged_connectives,
    }
}

fn get_interval_connective(operator: OperatorTyp) -> TimeInterval {
    match operator {
        OperatorTyp::FutureOp(interval) => interval,
        OperatorTyp::PastOp(interval) => interval,
        OperatorTyp::BaseOp => TimeInterval::new(0, TS::FINITE(0)),
    }
}

fn default_base_op(
    _ts: usize,
    _interval: TimeInterval,
    _obs: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    None
}

pub fn init_relevant_range_connective(operator: OperatorTyp) -> RelevantRangeFunction {
    match operator {
        OperatorTyp::FutureOp(interval) => {
            if interval.is_infinite() {
                // T1-mirror fix: the bounded _special variants compute the
                // window as [ts + a, ts + get_raw_end()], and get_raw_end()
                // maps INFINITY to 0 — for EVENTUALLY[a,*) the queried window
                // was [ts + a, ts] (inverted -> empty tp..tp), so out-of-order
                // time repair never fired. Route to the [a,*) lower-bound
                // range, mirroring eventually_infinite / eventually_agg.
                eventually_relevant_range_a_inf_special
            } else if interval.get_start() == 0 {
                eventually_relevant_range_0_b_special
            } else {
                eventually_relevant_range_a_b_special
            }
        }
        OperatorTyp::PastOp(interval) => {
            if interval.is_infinite() {
                once_relevant_range_0_a_inf_special
            } else {
                if interval.get_start() == 0 {
                    once_relevant_range_0_b_special
                } else {
                    once_relevant_range_a_b_special
                }
            }
        }
        OperatorTyp::BaseOp => default_base_op,
    }
}

pub type MergedConnectiveNestedStash =
    HashMap<Valuation, HashMap<Valuation, Box<dyn TemporalSatisfactionSequence>>>;
pub type MergedConnectiveStash = HashMap<Valuation, Box<dyn TemporalSatisfactionSequence>>;

pub fn unfold_operator_typ_nested(
    operator: OperatorTyp,
) -> (
    MergedConnectiveNestedStash,
    TimeInterval,
    SequenceConstructorConnective,
    RelevantRangeFunction,
) {
    (
        HashMap::new(),
        get_interval_connective(operator.clone()),
        constructor_connective(operator.clone()),
        init_relevant_range_connective(operator),
    )
}

pub fn unfold_operator_typ(
    operator: OperatorTyp,
) -> (
    MergedConnectiveStash,
    TimeInterval,
    SequenceConstructorConnective,
    RelevantRangeFunction,
) {
    (
        HashMap::new(),
        get_interval_connective(operator.clone()),
        constructor_connective(operator.clone()),
        init_relevant_range_connective(operator),
    )
}

pub type MergedConnectiveAlpha = HashMap<Valuation, Box<dyn TemporalAntiJoinAlpha>>;
pub type MergedConnectiveBeta = HashMap<Valuation, Box<dyn TemporalAntiJoinBeta>>;

fn anti_join_alpha_constructor(operator: OperatorTyp) -> AlphaSequenceConstructor {
    match operator {
        OperatorTyp::FutureOp(_) => init_future_anti_join_alpha,
        OperatorTyp::PastOp(_) => init_past_anti_join_alpha,
        OperatorTyp::BaseOp => init_anti_alpha_base_merged_connectives,
    }
}

fn anti_join_beta_constructor(operator: OperatorTyp) -> BetaSequenceConstructor {
    match operator {
        OperatorTyp::FutureOp(_) => init_future_anti_join_beta,
        OperatorTyp::PastOp(_) => init_past_anti_join_beta,
        OperatorTyp::BaseOp => init_anti_beta_base_merged_connectives,
    }
}

pub fn unfold_anti_join_alpha(
    operator: OperatorTyp,
) -> (
    MergedConnectiveAlpha,
    TimeInterval,
    AlphaSequenceConstructor,
    RelevantRangeFunction,
) {
    (
        HashMap::new(),
        get_interval_connective(operator.clone()),
        anti_join_alpha_constructor(operator.clone()),
        init_relevant_range_connective(operator),
    )
}

pub fn unfold_anti_join_beta(
    operator: OperatorTyp,
) -> (
    MergedConnectiveBeta,
    TimeInterval,
    BetaSequenceConstructor,
    RelevantRangeFunction,
) {
    (
        HashMap::new(),
        get_interval_connective(operator.clone()),
        anti_join_beta_constructor(operator.clone()),
        init_relevant_range_connective(operator),
    )
}

#[cfg(test)]
mod merged_relevant_range_routing_tests {
    use super::*;
    use crate::operators::data_structures::observation_sequence::TimeSeq;
    use crate::operators::future_temporal::future_shared_functionalities::eventually_relevant_range_a_inf;

    fn obs_identity(n: usize) -> ObservationSequence {
        let mut o = ObservationSequence::init();
        for i in 0..=n {
            o.insert(i, i);
        }
        o
    }

    // T1-mirror regression: FutureOp [1,*) previously routed to the bounded
    // range fn, whose window [ts+1, ts+get_raw_end()=ts+0] is inverted, so the
    // returned range was always the EMPTY tp..tp and OOO time repair never
    // ran on the merged connectives' infinite EVENTUALLY sides.
    #[test]
    fn infinite_future_side_gets_a_nonempty_repair_range() {
        let interval = TimeInterval::new(1, TS::INFINITY);
        let f = init_relevant_range_connective(OperatorTyp::FutureOp(interval));
        let mut o = obs_identity(6);
        let r = f(0, interval, &mut o, 0).expect("a_inf ranges are always Some");
        assert!(
            !r.is_empty(),
            "infinite EVENTUALLY side must get a real repair range, got {:?}",
            r
        );
        // ...and it is exactly the live operators' [a,*) range on the same
        // knowledge (future_operators.rs eventually_infinite/eventually_agg).
        let mut o2 = obs_identity(6);
        assert_eq!(Some(r), eventually_relevant_range_a_inf(0 + 1, &mut o2, 0));
    }

    #[test]
    fn bounded_future_side_routing_unchanged() {
        let interval = TimeInterval::new(0, TS::FINITE(3));
        let f = init_relevant_range_connective(OperatorTyp::FutureOp(interval));
        let mut o = obs_identity(6);
        let mut o2 = obs_identity(6);
        assert_eq!(
            f(2, interval, &mut o, 2),
            eventually_relevant_range_0_b_special(2, interval, &mut o2, 2)
        );
    }
}
