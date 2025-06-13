use timely::Container;
use timely::dataflow::{Scope};
use timely::dataflow::operators::{Map};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::types::{TDataTime};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::parser::formula_syntax_tree::Constant;

pub trait QuantifierOperators<G: Scope<Timestamp = TDataTime>> {
    fn projection(&self, attrs: &Vec<String>, wanted_attrs: &Vec<String>) -> MonitorReturn<G>;
}

impl<G: Scope<Timestamp = TDataTime>> QuantifierOperators<G> for MonitorStream<G> {
    fn projection(&self, attrs: &Vec<String>, unwanted_vars: &Vec<String>) -> MonitorReturn<G> {
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);
        let stream = self.map(move |mut transmission_type| {
            transmission_type.into_iter()
                .map(|(tuple, range)|
                    (get_wanted_values(tuple, &indices), range)).collect()
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    indices.iter().map(|i| tuple[*i].clone()).collect()
}