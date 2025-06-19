use std::collections::{HashMap};

use timely::dataflow::{operators::Operator, Scope};
use timely::dataflow::channels::pact::{Exchange, Pipeline};

use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_sequence::{AggregationSeqs, decide_default};
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::{TDataTime, TransmissionRange, Valuation};


pub trait AggregationOperators<G: Scope<Timestamp = TDataTime>> {
    fn aggregation(&self, time_stream: TimeStream<G>, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, group_by: Vec<String>, term_type: Constant) -> MonitorReturn<G>;
    fn aggregation_special(&self, time_stream: TimeStream<G>, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, term_type: Constant) -> MonitorReturn<G>;
}


impl<G: Scope<Timestamp = TDataTime>> AggregationOperators<G> for MonitorStream<G> {
    fn aggregation(&self, time_stream: TimeStream<G>, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, group_by: Vec<String>, term_type: Constant) -> MonitorReturn<G> {
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term).unwrap();

        let mut aggreg: HashMap<Valuation, AggregationSeqs> = if group_by.is_empty() {
            let default = decide_default(term_type, agg_f.clone());
            HashMap::from([(vec![], AggregationSeqs::init(default, agg_f.clone()))])
        } else {
            HashMap::new()
        };

        let mut new_attrs = split_keys(attrs, &group_by_indices).0;
        new_attrs.insert(0, var);

        let output = self.binary_notify(
            &time_stream, Pipeline, Pipeline,"Aggregation", None,
            move |input, time_input, output, notificator | {
                time_input.for_each(|time, _| { notificator.notify_at(time.delayed(&time.time())); });

                input.for_each(|time, data| {
                    for transmission in data.drain(..) {
                        for (tuple, range) in transmission.into_iter() {
                            let group_key = reorder_agg_attributes(&tuple, &group_by_indices);
                            let cst = tuple[term_index].clone();
                            aggreg.entry(group_key)
                                .or_insert(AggregationSeqs::init(cst.clone(), agg_f.clone()))
                                .range_insert(cst, range);
                        };
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::new();
                        for (tup, agg) in aggreg.iter_mut() {
                            agg.release(tp, tup.clone(), &mut res);
                        }
                        let send_result = res.drain().collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&cap).give(send_result);
                    }
                }
            }
        );
        (new_attrs, output)
    }

    fn aggregation_special(&self, time_stream: TimeStream<G>, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, term_type: Constant) -> MonitorReturn<G> {
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let default = decide_default(term_type, agg_f.clone());
        let mut aggreg = AggregationSeqs::init(default, agg_f.clone());

        let exchange = Exchange::new(|_| 0u64);
        let exchange1 = Exchange::new(|_| 0u64);

        let output = self.binary_notify(
            &time_stream, exchange, exchange1,"Aggregation Special", None,
            move |input, time_input, output, notificator | {
                time_input.for_each(|time, _| { notificator.notify_at(time.delayed(&time.time())); });

                input.for_each(|time, data| {
                    for transmission in data.drain(..) {
                        for (tuple, range) in transmission.into_iter() {
                            aggreg.range_insert(tuple[term_index].clone(), range);
                        };
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::new();
                        aggreg.release(tp, vec![], &mut res);
                        let send_result = res.drain().collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&cap).give(send_result);
                    }
                }
            }
        );
        (vec![var], output)
    }
}

pub(crate) fn get_group_by_indices(attrs: &Vec<String>, group_by: &Vec<String>) -> Vec<usize> {
    let mut indices = vec![];
    for g in group_by {
        for (i, a) in attrs.iter().enumerate() {
            if *g == *a { indices.push(i); }
        }
    }
    indices
}

pub(crate) fn get_term_index(attrs: &Vec<String>, term: String) -> Option<usize> {
    attrs.iter().position(|x| *x == term)
}

pub(crate) fn reorder_agg_attributes(tuple: &Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut keys = Vec::with_capacity(indices.len());
    indices.iter().for_each(|i| {
        if let Some(elem) = tuple.get(*i) {
            keys.push((*elem).clone());
        }
    });
    keys
}