use std::collections::{HashMap, HashSet};
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use crate::{Expr};
use crate::dataflow_constructor::dataflow_constructor::{assign_d_vars, MonitorStream, new_split_fact};
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{TDataTime, Valuation};
use crate::types::TDataTime::TimePoint;

pub trait LetBase<G: Scope<Timestamp = TDataTime>> {
    fn let_base(stream: MonitorStream<G>, blue_print: Expr) -> Stream<G, Valuation>;
}

impl<G: Scope<Timestamp = TDataTime>> LetBase<G> for Stream<G, Valuation> {
    fn let_base(stream: MonitorStream<G>, blue_print: Expr) -> MonitorStream<G> {
        let f_args = new_split_fact(&blue_print).1;

        let out = stream.unary_frontier(Pipeline, "Let base", |_,_| {
            let mut dedup : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();
            let mut notifier = FrontierNotificator::new();

            move |input, output| {
                input.for_each(|time, datas| {
                   if let TimePoint(tp) = time.time() {
                       let mut buf = Vec::with_capacity(8);
                       for data in datas.iter() {
                           if let Some(val) = assign_d_vars(f_args.clone(), data.clone()) {
                               if dedup.contains_key(tp) {
                                   if dedup.entry(*tp).or_default().insert(val.clone()) {
                                       buf.push(val);
                                   }
                               } else {
                                   dedup.entry(*tp).or_insert_with(|| HashSet::new()).insert(val.clone());
                                   buf.push(val);
                               }
                           }
                       }
                       output.session(&time).give_vec(&mut buf);
                       buf.clear();
                   } else { output.session(&time).give(vec![]); }
                });

                notifier.for_each(&[input.frontier()], |time, _info| {
                    if let TimePoint(tp) = time.time() {
                        let _ = dedup.remove(&tp);
                    }
                });
            }
        });

        out
    }
}
