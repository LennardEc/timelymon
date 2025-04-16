use std::collections::HashSet;
use std::iter::zip;
use timely::dataflow::{Scope};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Operator};
use crate::{Expr};
use crate::dataflow_constructor::dataflow_constructor::{assign_d_vars, MonitorStream, new_split_fact};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::types::{TDataTime, TransmissionType};

pub trait LetBase<G: Scope<Timestamp = TDataTime>> {
    fn let_base(stream: &MonitorStream<G>, blue_print: Expr) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> LetBase<G> for MonitorStream<G> {
    fn let_base(stream: &MonitorStream<G>, blue_print: Expr) -> (Vec<String>, MonitorStream<G>) {
        let pred_args = new_split_fact(&blue_print).1;
        let mut new_attrs = Vec::new();

        let mut has_seen = HashSet::new();
        for arg in pred_args.clone() {
            if let Arg::Var(a) = arg {
                if has_seen.insert(a.clone()) {
                    new_attrs.push(a.clone());
                }
            }
        }

        let out = stream.unary_frontier(Pipeline, "Let base", |_, _| {
            let mut transmission_data = Vec::new();
            move |input, output| {
                input.for_each(|time, data| {
                    data.swap(&mut transmission_data);
                    let mut buf : TransmissionType = Vec::with_capacity(8);
                    for transmission_type in transmission_data.drain(..) {
                        for (val, data) in transmission_type {
                            if let Some(val) = assign_d_vars(pred_args.clone(), val.clone()) {
                                buf.push((val, data));
                            }
                        }
                    }
                    output.session(&time).give_container(&mut vec![buf.clone()]);
                    buf.clear();
                });
            }
        });

        (new_attrs, out)
    }
}

pub fn reorder_attributes(transmission_type: &mut TransmissionType, indices: &Vec<usize>){
    for (elem, _) in transmission_type.iter_mut() {
        let mut keys = vec![Constant::Int(0); indices.len()];
        for (elem, index) in zip(elem.clone(), indices) {
            keys[*index] = elem.clone();
        }

        elem.clear();
        elem.append(&mut keys);
    }
}
