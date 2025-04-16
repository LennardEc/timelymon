use timely::dataflow::{Scope};
use timely::dataflow::operators::{Map};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::types::{TDataTime};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::parser::formula_syntax_tree::Constant;

pub trait QuantifierOperators<G: Scope<Timestamp = TDataTime>> {
    fn projection(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        wanted_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> QuantifierOperators<G> for MonitorStream<G> {
    fn projection(&self, visitor: &mut usize, attrs: &Vec<String>, unwanted_vars: &Vec<String>, ) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);
        let stream = self.map(move |mut transmission_type| {
            transmission_type.iter_mut().for_each(|(tuple, _)| {
                get_wanted_values(tuple, &indices)
            });
            transmission_type

        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &mut Vec<Constant>, indices: &Vec<usize>) {
    let mut wanted_values = Vec::with_capacity(indices.len());
    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    tuple.clear();
    tuple.append(&mut wanted_values);

}