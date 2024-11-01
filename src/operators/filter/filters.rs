use timely::dataflow::Scope;
use timely::dataflow::operators::{Map, Filter};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::types::TDataTime;
use crate::parser::formula_syntax_tree::{Arg, Constant};

pub trait FilterOperators<G: Scope<Timestamp = TDataTime>> {
    fn stream_filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, MonitorStream<G>);

    fn stream_filter_neg(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, MonitorStream<G>);

    fn equality(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        target: &String,
        new_attr: &String,
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> FilterOperators<G> for MonitorStream<G> {
    fn stream_filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg, ) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                Filter::filter(self, move |tuple| variable_eq_value(tuple, x.clone(), &lhs_indices))
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                Filter::filter(self, move |tuple| variable_eq_variable(tuple, &rhs_indices, &lhs_indices))
            }
        };

        (attrs, output)
    }

    fn stream_filter_neg(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                Filter::filter(self, move |tuple| !variable_eq_value(tuple, x.clone(), &lhs_indices))
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                Filter::filter(self, move |tuple| !variable_eq_variable(tuple, &rhs_indices, &lhs_indices))
            }
        };

        (attrs, output)
    }

    fn equality(&self, visitor: &mut usize, attrs: &Vec<String>, target: &String, new_attr: &String, ) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut target_index = 0;
        for (ind, fv) in attrs.into_iter().enumerate() {
            if fv == target {
                target_index = ind;
            }
        }
        // add the new index at the end and find the index from where to copy
        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());
        let stream = self.map(move |mut tuple| {
            tuple.push(tuple[target_index].clone());
            tuple
        });

        (new_attrs, stream)
    }
}

fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = Vec::with_capacity(attrs.len());
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });
    indices
}

fn variable_eq_variable(tuple: &Vec<Constant>, val: &Vec<usize>, indices: &Vec<usize>) -> bool {
    // There is only one value in val
    if let Some(rhs) = tuple.get(val[0]) {
        for i in indices {
            if let Some(lhs) = tuple.get(*i) {
                if rhs != lhs {
                    return false
                }
            }
        }
        return true
    }
    return false
}

fn variable_eq_value(tuple: &Vec<Constant>, var: Constant, indices: &Vec<usize>) -> bool {
    for i in indices {
        if let Some(v) = tuple.get(*i) {
            if var != *v {
                return false
            }
        }
    }

    return true
}