use std::collections::{HashMap};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually_multi, init_overlap_free_future_next_multi};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once_multi, init_overlap_free_past_once_sats, init_overlap_free_past_prev_multi};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::TruncationFunction;

use crate::operators::future_temporal::future_shared_functionalities::{eventually_relevant_range_0_b_special, eventually_relevant_range_a_b_special};
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_types::{MergedTemporalOperator, RelevantRangeFunction, SequenceConstructor, SequenceConstructorConnective};
use crate::operators::merged_operators::types::TemporalSatisfactionSequence;
use crate::operators::past_temporal::past_shared_functionalities::{once_relevant_range_0_a_inf_special, once_relevant_range_0_b_special, once_relevant_range_a_b_special};
use crate::timeunits::TimeInterval;
use crate::types::{flatten_transmission_ranges, MultiTemporal, TransmissionRange, Valuation};

pub fn init_temporal(operator: MergedTemporalOperator, interval: TimeInterval) -> (HashMap<Valuation, Box<dyn MultiTemporal>>, TimeInterval, SequenceConstructor, RelevantRangeFunction, TruncationFunction) {
    (HashMap::new(), interval, constructor_temporal(operator.clone()), init_relevant_range_function(operator, interval), place_holder_truncate)
}

pub fn place_holder_truncate(v: Vec<TransmissionRange>, _interval: TimeInterval, _obs: &mut ObservationSequence) -> Vec<usize> {
    flatten_transmission_ranges(v)
}

pub fn init_relevant_range_function(operator: MergedTemporalOperator, interval: TimeInterval) -> RelevantRangeFunction {
    match operator {
        MergedTemporalOperator::Eventually => if interval.get_raw_start() == 0 { eventually_relevant_range_0_b_special } else { eventually_relevant_range_a_b_special },
        MergedTemporalOperator::Once => if interval.is_infinite() { once_relevant_range_0_a_inf_special } else { if interval.get_raw_start() == 0 { once_relevant_range_0_b_special } else { once_relevant_range_a_b_special } }
        MergedTemporalOperator::Next | MergedTemporalOperator::Prev => |_,_,_,tp| { Some((if tp > 0 { tp-1 } else { 0 })..tp+1) }
    }
}

pub fn constructor_temporal(operator: MergedTemporalOperator) -> SequenceConstructor {
    match operator {
        MergedTemporalOperator::Eventually => init_overlap_free_future_eventually_multi,
        MergedTemporalOperator::Next => init_overlap_free_future_next_multi,
        MergedTemporalOperator::Once => init_overlap_free_past_once_multi,
        MergedTemporalOperator::Prev => init_overlap_free_past_prev_multi
    }
}



pub fn init_connective(operator: MergedTemporalOperator, interval: TimeInterval) -> (HashMap<Valuation, HashMap<Valuation, Box<dyn TemporalSatisfactionSequence>>>, TimeInterval, SequenceConstructorConnective, RelevantRangeFunction) {
    (HashMap::new(), interval, constructor_connective(operator.clone()), init_relevant_range_function(operator, interval))
}

pub fn constructor_connective(operator: MergedTemporalOperator) -> SequenceConstructorConnective {
    match operator {
        MergedTemporalOperator::Eventually => init_overlap_free_future_eventually_sats,
        _ => init_overlap_free_past_once_sats,
    }
}



pub type MergedConnectiveStash = HashMap<Valuation, HashMap<Valuation, Box<dyn TemporalSatisfactionSequence>>>;



pub fn unfold_operator_typ(operator: OperatorTyp) -> (MergedConnectiveStash, TimeInterval, SequenceConstructorConnective, RelevantRangeFunction) {



    let () = match operator {
        OperatorTyp::FutureOp(_) => {}
        OperatorTyp::PastOp(_) => {}
        OperatorTyp::BaseOp => {}
    };
    //(HashMap::new())
    todo!()
}
