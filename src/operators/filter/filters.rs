use timely::dataflow::Scope;
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::timely::dataflow::operators::Map;
use crate::types::TDataTime;
use crate::parser::formula_syntax_tree::{Arg, Constant};

pub trait FilterOperators<G: Scope<Timestamp = TDataTime>> {
    fn stream_filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
        bin_op: String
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

    fn extend(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        new_attr: &String,
        value: Constant
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> FilterOperators<G> for MonitorStream<G> {
    fn stream_filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg, bin_op: String) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        println!("Filter => attrs {:?} => var {:?} => val {:?} => bin_op {:?}", attrs, var, val, bin_op);

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        variable_comp_value(val, x.clone(), &lhs_indices, bin_op.as_str())
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                self.flat_map(move |mut transmission_type| {
                    transmission_type.retain(|(val,_)| {
                        variable_comp_variable(val, &rhs_indices, &lhs_indices, bin_op.as_str())
                    });
                    if transmission_type.is_empty() { None } else { Some(transmission_type) }
                })
            }
        };

        (attrs, output)
    }

    fn stream_filter_neg(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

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

    fn equality(&self, visitor: &mut usize, attrs: &Vec<String>, target: &String, new_attr: &String) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut target_index = 0;
        for (ind, fv) in attrs.into_iter().enumerate() {
            if fv == target { target_index = ind;break; }
        }

        // add the new index at the end and find the index from where to copy
        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            for (tuple, _) in transmission_type.iter_mut() {
                tuple.push(tuple[target_index].clone());
            }
            transmission_type
        });

        (new_attrs, stream)
    }

    fn extend(&self, visitor: &mut usize, attrs: &Vec<String>, new_attr: &String, value: Constant) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            for (tuple, _) in transmission_type.iter_mut() {
                tuple.push(value.clone());
            }
            transmission_type
        });

        (new_attrs, stream)
    }
}

// find all occurrences of variable in tuple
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

fn variable_comp_variable(tuple: &Vec<Constant>, val: &Vec<usize>, indices: &Vec<usize>, bin_op: &str) -> bool {
    let neg_bin_op: fn(Constant, Constant) -> bool = match bin_op {
        "="  => |a, b| a == b,
        "<"  => |a, b| a < b,
        ">"  => |a, b| a > b,
        "<=" => |a, b| a <= b,
        ">=" => |a, b| a >= b,
        _ => unreachable!()
    };

    // There is only one value in val
    if let Some(rhs) = tuple.get(val[0]) {
        for i in indices {
            if let Some(lhs) = tuple.get(*i) {
                if neg_bin_op(lhs.clone(), rhs.clone()) { continue } else {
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

fn variable_comp_value(tuple: &Vec<Constant>, var: Constant, indices: &Vec<usize>, bin_op: &str) -> bool {
    // needs to return false for valuation that do not satisfy the equality
    // needs to return true  for valuation that satisfy the equality

    let neg_bin_op: fn(Constant, Constant) -> bool = match bin_op {
        "="  => |a, b| a == b,
        "<"  => |a, b| a < b,
        ">"  => |a, b| a > b,
        "<=" => |a, b| a <= b,
        ">=" => |a, b| a >= b,
        _ => unreachable!()
    };

    for i in indices {
        if let Some(v) = tuple.get(*i) {
            if neg_bin_op(v.clone(), var.clone()) { continue } else {
                return false
            }
        }
    }

    return true
}