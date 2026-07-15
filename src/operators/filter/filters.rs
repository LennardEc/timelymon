use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::types::TDataTime;
use timely::dataflow::operators::vec::{Filter, Map};
use timely::progress::Timestamp;

pub trait FilterOperators<'scope, T: Timestamp> {
    fn stream_filter(
        self,
        attrs: Vec<String>,
        var: String,
        val: Arg,
        bin_op: String,
    ) -> MonitorReturn<'scope, T>;

    fn stream_filter_neg(
        self,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> MonitorReturn<'scope, T>;

    fn equality(
        self,
        attrs: &Vec<String>,
        target: &String,
        new_attr: &String,
    ) -> MonitorReturn<'scope, T>;

    fn extend(
        self,
        attrs: &mut Vec<String>,
        new_attr: &String,
        value: Constant,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> FilterOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn stream_filter(
        self,
        attrs: Vec<String>,
        var: String,
        val: Arg,
        bin_op: String,
    ) -> MonitorReturn<'scope, TDataTime> {
        let bin_op_fn: fn(&Constant, &Constant) -> bool = match &*bin_op {
            "=" => |a, b| a == b,
            "<" => |a, b| a < b,
            ">" => |a, b| a > b,
            "<=" => |a, b| a <= b,
            ">=" => |a, b| a >= b,
            _ => unreachable!(),
        };

        let lhs_indices = get_var_indices(&attrs, var.clone());
        assert!(
            !lhs_indices.is_empty(),
            "Filter references column `{var}` which is missing from the input attributes {attrs:?}: the constraint would be silently dropped (`.all()` over no indices is vacuously true)"
        );
        let output = match val {
            Arg::Cst(x) => {
                self.filter(move |(val, _)| variable_comp_value(val, &x, &lhs_indices, bin_op_fn))
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x.clone());
                assert!(
                    !rhs_indices.is_empty(),
                    "Filter references column `{x}` which is missing from the input attributes {attrs:?}"
                );
                self.filter(move |(val, _)| {
                    variable_comp_variable(val, &rhs_indices, &lhs_indices, bin_op_fn)
                })
            }
        };

        (attrs, output)
    }

    fn stream_filter_neg(
        self,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> MonitorReturn<'scope, TDataTime> {
        let lhs_indices = get_var_indices(&attrs, var.clone());
        assert!(
            !lhs_indices.is_empty(),
            "Negated filter references column `{var}` which is missing from the input attributes {attrs:?}: the constraint would invert to `keep everything`"
        );
        let output = match val {
            Arg::Cst(x) => {
                self.filter(move |(val, _)| !variable_eq_value(val, x.clone(), &lhs_indices))
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x.clone());
                assert!(
                    !rhs_indices.is_empty(),
                    "Negated filter references column `{x}` which is missing from the input attributes {attrs:?}"
                );
                self.filter(move |(val, _)| !variable_eq_variable(val, &rhs_indices, &lhs_indices))
            }
        };

        (attrs, output)
    }

    fn equality(
        self,
        attrs: &Vec<String>,
        target: &String,
        new_attr: &String,
    ) -> MonitorReturn<'scope, TDataTime> {
        let target_index = attrs
            .iter()
            .position(|fv| fv == target)
            .expect("target attribute must exist");

        // add the new index at the end and find the index from where to copy
        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            transmission_type
                .0
                .push(transmission_type.0[target_index].clone());
            transmission_type
        });
        (new_attrs, stream)
    }

    fn extend(
        self,
        attrs: &mut Vec<String>,
        new_attr: &String,
        value: Constant,
    ) -> MonitorReturn<'scope, TDataTime> {
        attrs.push(new_attr.clone());
        let stream = self.map(move |mut transmission_type| {
            transmission_type.0.push(value.clone());
            transmission_type
        });
        (attrs.clone(), stream)
    }
}

// find all occurrences of variable in tuple
fn get_var_indices(attrs: &[String], var: String) -> Vec<usize> {
    let mut indices = Vec::with_capacity(attrs.len());
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });
    indices
}

fn variable_eq_value(tuple: &[Constant], var: Constant, indices: &Vec<usize>) -> bool {
    indices.into_iter().all(|i| var == tuple[*i])
}

fn variable_eq_variable(tuple: &[Constant], val: &Vec<usize>, indices: &Vec<usize>) -> bool {
    indices.into_iter().all(|i| tuple[*i] == tuple[val[0]])
}

fn variable_comp_variable(
    tuple: &[Constant],
    val: &Vec<usize>,
    indices: &Vec<usize>,
    bin_op: fn(&Constant, &Constant) -> bool,
) -> bool {
    indices
        .into_iter()
        .all(|i| bin_op(&tuple[*i], &tuple[val[0]]))
}

fn variable_comp_value(
    tuple: &[Constant],
    var: &Constant,
    indices: &Vec<usize>,
    bin_op: fn(&Constant, &Constant) -> bool,
) -> bool {
    indices.into_iter().all(|i| bin_op(&tuple[*i], var))
}
