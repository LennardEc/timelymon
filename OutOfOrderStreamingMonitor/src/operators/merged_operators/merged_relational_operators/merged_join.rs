use std::collections::HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::common_bound_variables;
use crate::types::{OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::Top;

pub trait MergedJoinOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_connective_operator_both_sides(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedJoinOperator<G> for MonitorStream<G> {
    fn merged_connective_operator_both_sides(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>) {
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Connective Temporal Temporal",move |capability, _| {
            let mut cap = Some(capability);
            let top_chain = Antichain::from_elem(Top);

            let mut obs_seq = ObservationSequence::init();
            let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

            let mut highest_tp = 0usize;


        });

        (new_attrs, output_stream)
    }
}