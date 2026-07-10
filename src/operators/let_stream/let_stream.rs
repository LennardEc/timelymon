use crate::dataflow_constructor::dataflow_constructor::{assign_d_vars, split_fact, MonitorStream};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::types::{TDataTime, TransmissionType};
use crate::Expr;
use std::collections::HashSet;
use std::iter::zip;
use crate::operators::operator_templates::general_operators_template::unary_with_notify;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::operate::FrontierInterest;
use timely::progress::Timestamp;

pub trait LetBase<'scope, T: Timestamp> {
    fn let_base(
        stream: MonitorStream<'scope, T>,
        blue_print: Expr,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

impl<'scope> LetBase<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn let_base(
        stream: MonitorStream<'scope, TDataTime>,
        blue_print: Expr,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let pred_args = split_fact(&blue_print).1;
        let mut new_attrs = Vec::new();

        let mut has_seen = HashSet::new();
        for arg in pred_args.clone() {
            if let Arg::Var(a) = arg {
                if has_seen.insert(a.clone()) {
                    new_attrs.push(a.clone());
                }
            }
        }

        let out = unary_with_notify(
            stream,
            Pipeline,
            "Let base",
            FrontierInterest::Never,
            |_, _| {
                move |(input, _input_frontier), output| {
                    input.for_each_time(|time, data| {
                        let mut buf: Vec<TransmissionType> = Vec::with_capacity(8);
                        for (val, data) in data.flat_map(|d| d.drain(..)) {
                            if let Some(val) = assign_d_vars(&pred_args, val) {
                                buf.push((val, data));
                            }
                        }
                        output.session(&time).give_container(&mut buf);
                    });
                }
            },
        );

        (new_attrs, out)
    }
}

pub fn reorder_attributes(transmission_type: &mut TransmissionType, indices: &Vec<usize>) {
    let mut keys = vec![Constant::Int(0); indices.len()];
    for (elem, index) in zip(transmission_type.0.clone(), indices) {
        keys[*index] = elem.clone();
    }

    transmission_type.0.clear();
    transmission_type.0.append(&mut keys);
}
