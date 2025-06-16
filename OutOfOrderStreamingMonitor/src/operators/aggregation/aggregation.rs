use std::collections::{HashMap};

use timely::dataflow::{operators::Operator, Scope};
use timely::dataflow::channels::pact::{Pipeline};

use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::data_structures::aggregations::aggregation::AggregationLogic;
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic;
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::{flatten_transmission_ranges, TDataTime, TransmissionRange, TransmissionType};


pub trait AggregationOperators<G: Scope<Timestamp = TDataTime>> {
    fn aggregation(&self, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, group_by: Vec<String>, ) -> MonitorReturn<G>;
}


impl<G: Scope<Timestamp = TDataTime>> AggregationOperators<G> for MonitorStream<G> {
    fn aggregation(&self, attrs: Vec<String>, var: String, agg_f: AggFunc, term: String, group_by: Vec<String>) -> MonitorReturn<G> {
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term).unwrap();

        let mut new_attrs = split_keys(attrs, &group_by_indices).0;
        new_attrs.insert(0, var);

        let mut tp_to_aggregations: HashMap<usize, HashMap<Vec<Constant>, Box<dyn AggregationLogic>>> = HashMap::new();
        let output = self.unary_notify(Pipeline, "aggregation", None, move |input, output, notificator | {
                input.for_each(|time, data| {
                    for transmission in data.drain(..) {
                        for (tuple, range) in transmission.iter() {
                            let group_key = reorder_agg_attributes(tuple, &group_by_indices);
                            for tp in flatten_transmission_ranges(range.clone()) {
                                let tp_entry = tp_to_aggregations.entry(tp).or_default();
                                match tp_entry.get_mut(&group_key) {
                                    Some(aux) => { aux.add(&tuple, term_index); },
                                    None => { tp_entry.insert(group_key.clone(), init_aggregation_logic(agg_f.clone(), tuple, term_index)); },
                                }
                            }
                        };
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut session = output.session(&cap);
                        if let Some(mut groupings) = tp_to_aggregations.remove(&tp) {
                            let mut res_agg: TransmissionType = Vec::with_capacity(groupings.len());
                            for (group_key, aux) in groupings.iter_mut() {
                                let mut group_res = vec![aux.extract()];
                                group_res.append(&mut group_key.clone());
                                res_agg.push((group_key.clone(), vec![TransmissionRange::Single(tp)]));
                            }
                            session.give(res_agg);
                        } else if group_by_indices.is_empty() {
                            session.give(vec![(vec![Constant::Int(0)], vec![TransmissionRange::Single(tp)])]);
                        }
                    }
                }
            }
        );
        (new_attrs, output)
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