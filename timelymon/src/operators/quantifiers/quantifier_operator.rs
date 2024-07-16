use timely::dataflow::{Scope, Stream};
use timely::dataflow::operators::{Map};
use crate::types::{Valuation, TDataTime};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::parser::formula_syntax_tree::Constant;

pub trait QuantifierOperators<G: Scope<Timestamp = TDataTime>> {
    fn projection(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        wanted_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Valuation>);
}

impl<G: Scope<Timestamp = TDataTime>> QuantifierOperators<G> for Stream<G, Valuation> {
    fn projection(&self, visitor: &mut usize, attrs: &Vec<String>, unwanted_vars: &Vec<String>, ) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);
        let stream = self.map(move |tuple| {
            get_wanted_values(tuple, &indices)
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut wanted_values = Vec::with_capacity(indices.len());

    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    wanted_values
}