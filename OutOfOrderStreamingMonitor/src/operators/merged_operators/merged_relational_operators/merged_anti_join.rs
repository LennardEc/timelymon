use std::collections::HashMap;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::NoneElapsed;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::relational::relational_operators::common_bound_variables;
use crate::types::{OperatorOptions, TDataTime, Valuation};
use crate::types::TDataTime::Top;

pub trait MergedAntiJoinOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_anti_join_operator(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);

    fn merged_anti_join_operator_eq_attrs(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedAntiJoinOperator<G> for MonitorStream<G> {
    fn merged_anti_join_operator(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        let lhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> = HashMap::new();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);
        let mut beta_frontier = NoneElapsed;


        todo!()
    }

    fn merged_anti_join_operator_eq_attrs(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        todo!()
    }
}

