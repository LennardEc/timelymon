use timely::dataflow::Scope;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::timely::dataflow::operators::Map;
use crate::types::TDataTime;
use crate::parser::formula_syntax_tree::{Arg, Constant};

pub trait FilterOperators<G: Scope<Timestamp = TDataTime>> {
    fn stream_filter(&self, attrs: Vec<String>, var: String, val: Arg, bin_op: String) -> MonitorReturn<G>;

    fn stream_filter_neg(&self, attrs: Vec<String>, var: String, val: Arg) -> MonitorReturn<G>;

    fn equality(&self, attrs: &Vec<String>, target: &String, new_attr: &String) -> MonitorReturn<G>;

    fn extend(&self, attrs: &mut Vec<String>, new_attr: &String, value: Constant) -> MonitorReturn<G>;
}

impl<G: Scope<Timestamp = TDataTime>> FilterOperators<G> for MonitorStream<G> {
    fn stream_filter(&self, attrs: Vec<String>, var: String, val: Arg, bin_op: String) -> MonitorReturn<G> {
        let bin_op_fn: fn(&Constant, &Constant) -> bool = match &*bin_op {
            "="  => |a, b| a == b,
            "<"  => |a, b| a < b,
            ">"  => |a, b| a > b,
            "<=" => |a, b| a <= b,
            ">=" => |a, b| a >= b,
            _ => unreachable!()
        };

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        variable_comp_value(val, &x, &lhs_indices, bin_op_fn)
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        variable_comp_variable(val, &rhs_indices, &lhs_indices, bin_op_fn)
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
        };

        (attrs, output)
    }

    fn stream_filter_neg(&self, attrs: Vec<String>, var: String, val: Arg) -> MonitorReturn<G> {
        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        !variable_eq_value(val, x.clone(), &lhs_indices)
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        !variable_eq_variable(val, &rhs_indices, &lhs_indices)
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
        };

        (attrs, output)
    }

    fn equality(&self, attrs: &Vec<String>, target: &String, new_attr: &String) -> MonitorReturn<G> {
        let mut target_index = 0;
        for (ind, fv) in attrs.into_iter().enumerate() {
            if fv == target { target_index = ind; break; }
        }

        // add the new index at the end and find the index from where to copy
        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            transmission_type.iter_mut().for_each(|(tuple, _)| { tuple.push(tuple[target_index].clone()); });
            transmission_type
        });
        (new_attrs, stream)
    }

    fn extend(&self, attrs: &mut Vec<String>, new_attr: &String, value: Constant) -> MonitorReturn<G> {
        attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            transmission_type.iter_mut().for_each(|(tuple, _)| { tuple.push(value.clone()); });
            transmission_type
        });
        (attrs.clone(), stream)
    }
}

// find all occurrences of variable in tuple
fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = Vec::with_capacity(attrs.len());
    attrs.iter().enumerate().for_each(|(i, attr)| { if *attr == var { indices.push(i); } });
    indices
}

fn variable_eq_value(tuple: &Vec<Constant>, var: Constant, indices: &Vec<usize>) -> bool {
    indices.into_iter().all(|i| var == tuple[*i])
}

fn variable_eq_variable(tuple: &Vec<Constant>, val: &Vec<usize>, indices: &Vec<usize>) -> bool {
    indices.into_iter().all(|i| tuple[*i] == tuple[val[0]])
}

fn variable_comp_variable(tuple: &Vec<Constant>, val: &Vec<usize>, indices: &Vec<usize>, bin_op: fn(&Constant, &Constant) -> bool ) -> bool {
    indices.into_iter().all(|i| bin_op(&tuple[*i], &tuple[val[0]]))
}

fn variable_comp_value(tuple: &Vec<Constant>, var: &Constant, indices: &Vec<usize>, bin_op: fn(&Constant, &Constant) -> bool) -> bool {
   indices.into_iter().all(|i| bin_op(&tuple[*i], var))
}