use timely::dataflow::{Scope};
use timely::dataflow::operators::{Map};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::types::{TDataTime};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::parser::formula_syntax_tree::Constant;

pub trait QuantifierOperators<G: Scope<Timestamp = TDataTime>> {
    /// Project tuples by removing attributes listed in `unwanted_vars`.
    ///
    /// Inputs:
    /// - `attrs`: full attribute list for the tuples in the stream.
    /// - `unwanted_vars`: attributes to remove from each tuple.
    ///
    /// Returns a pair of (new attribute list, transformed stream).
    fn projection(&self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<G>;
}

impl<G: Scope<Timestamp = TDataTime>> QuantifierOperators<G> for MonitorStream<G> {
    fn projection(&self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<G> {
        let (indices, new_attrs) = get_wanted_indices(attrs, unwanted_vars);
        let stream = self.map(move |transmission_type| {
            transmission_type.into_iter()
                .map(|(tuple, range)|
                    (get_wanted_values(&tuple, &indices), range)).collect()
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}