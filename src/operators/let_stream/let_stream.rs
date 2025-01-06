use std::collections::HashSet;
use std::iter::zip;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Operator};
use crate::{Expr};
use crate::dataflow_constructor::dataflow_constructor::{assign_d_vars, MonitorStream, new_split_fact};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::types::{TDataTime, Valuation};

pub trait LetBase<G: Scope<Timestamp = TDataTime>> {
    fn let_base(stream: &MonitorStream<G>, blue_print: Expr) -> (Vec<String>, Stream<G, Valuation>);
}

impl<G: Scope<Timestamp = TDataTime>> LetBase<G> for Stream<G, Valuation> {
    fn let_base(stream: &MonitorStream<G>, blue_print: Expr) -> (Vec<String>, Stream<G, Valuation>) {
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
            move |input, output| {
                input.for_each(|time, datas| {
                    //if let TDataTime::Top = time.time() {output.session(&time).give(vec![]); return;}

                    let mut buf = Vec::with_capacity(8);
                    for data in datas.iter() {
                        if let Some(val) = assign_d_vars(pred_args.clone(), data.clone()) {
                            buf.push(val);
                        }
                    }
                    output.session(&time).give_container(&mut buf);
                    buf.clear();
                });

                println!("LET BASE {:?}", input.frontier().frontier());
            }
        });

        (new_attrs, out)
    }
}

pub fn reorder_attributes(tuple: &Valuation, indices: &Vec<usize>) -> Valuation {
    let mut keys = vec![Constant::Int(0); indices.len()];
    for (elem, index) in zip(tuple, indices) {
        keys[*index] = elem.clone();
    }
    keys
}
