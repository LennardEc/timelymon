use timely::dataflow::operators::vec::Map;
use timely::progress::Timestamp;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::TDataTime;

pub trait QuantifierOperators<'scope, T: Timestamp> {
    /// Project tuples by removing attributes listed in `unwanted_vars`.
    ///
    /// Inputs:
    /// - `attrs`: full attribute list for the tuples in the stream.
    /// - `unwanted_vars`: attributes to remove from each tuple.
    ///
    /// Returns a pair of (new attribute list, transformed stream).
    fn projection(self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<'scope, T>;
}

impl<'scope> QuantifierOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn projection(self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<'scope, TDataTime> {
        let (indices, new_attrs) = get_wanted_indices(attrs, unwanted_vars);
        let stream = self.map(move |transmission_type| {
            (get_wanted_values(&transmission_type.0, &indices) , transmission_type.1)
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}