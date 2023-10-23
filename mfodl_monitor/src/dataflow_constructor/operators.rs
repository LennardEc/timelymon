#![allow(dead_code)]

use std::cmp::max;
use std::collections::{BTreeSet, HashMap, HashSet, BTreeMap};
// use std::fmt::{Formatter};

use timely::dataflow::channels::pact::{ParallelizationContract, Pipeline};
use std::ops::Bound::{Excluded, Included};
use timely::dataflow::channels::pact::Exchange as PactExchange;

use timely::dataflow::operators::{Operator, Map, Capability, FrontierNotificator, Filter, Exchange, Notificator};

use timely::dataflow::{Scope, Stream};

use constants::calculate_hash;
use dataflow_constructor::types::{FlowValues, FlowValues::Data as Data, FlowValues::MetaData as MetaData, Record as Record};

use dataflow_constructor::satisfaction_ds::{Intervals, NaiveSatisfactionDs, SatisfactionDs};
use parser::formula_syntax_tree::{Arg, Constant};
use ::timely::order::Product;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::{FrontieredInputHandle, OperatorInfo, OutputHandle};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timeunits::TimeInterval;

// We need to use Record instead of D, because we need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Operators<G: Scope<Timestamp = usize>> {
    fn join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn union(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn anti_join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn projection(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        wanted_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn since(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn until(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn neg_filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn distribute(
        &self,
        visitor: &mut usize,
        side: bool,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn exhaust(&self, visitor: &mut usize, fv: Vec<String>, out: i32) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn equality(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        target: &String,
        new_attr: &String,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn next(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn prev(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn once(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn eventually(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, (usize, Record)>);
}

impl<G: Scope<Timestamp = usize>> Operators<G>
    for Stream<G, (usize, Record)>
{
    fn join(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        // keys to join on
        let (new_attrs, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables1(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts = HashMap::new();
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        // Key distribution for internal partition
        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact, "Join", None,
            move |lhs_input, rhs_input, output, notificator| {
                lhs_input.for_each(|time, data| {
                    let time_point = time.time().clone();

                    data.swap(&mut vector1);
                    for (ts, rec) in vector1.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                //println!("------------LHS Input {}  @{} ({})", ind.clone(), time.inner.clone(), tuple[0].clone());
                                let (key, non_key) = split_keys(tuple, &lhs_key_indices);

                                save_keyed_tuple(&key, &non_key, *time, &mut lhs_stash);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                join_with_other(key, non_key, *time, &rhs_stash, true).into_iter().for_each(|t| {
                                    output.session(&time).give((ts, Data(true, t)))
                                });
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.time().clone();

                    data.swap(&mut vector2);
                    for (ts, rec) in vector2.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                //println!("------------RHS Input {}  @{} ({})", ind.clone(), time.inner.clone(), tuple[0].clone());
                                let (key, non_key) = split_keys(tuple, &rhs_key_indices);

                                save_keyed_tuple(&key, &non_key, *time, &mut rhs_stash);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                join_with_other(key, non_key, *time, &lhs_stash, false).into_iter().for_each(|t| {
                                    output.session(&time).give((ts, Data(true, t)))
                                });
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = *cap.0;
                    lhs_stash.remove(&timepoint).unwrap_or_default();
                    rhs_stash.remove(&timepoint).unwrap_or_default();
                    tp_to_ts.remove(&timepoint).unwrap_or_default();
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn union(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let (new_attr_order, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut acc_data = HashMap::new();
        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact, "Union", None,
            move |lhs_input, rhs_input, output, notificator| {
                lhs_input.for_each(|time, data| {
                    data.swap(&mut vector1);
                    for (ts, rec) in vector1.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                let ordered_tuple = reorder_attributes(tuple, &lhs_key_indices);
                                let entry = acc_data.entry(time.time().clone()).or_insert_with(||HashSet::with_capacity(8));
                                // Output data only if it is new.
                                if !entry.contains(&ordered_tuple) {
                                    output.session(&time).give((ts, Data(true, ordered_tuple.clone())));
                                    entry.insert(ordered_tuple);
                                }
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut vector2);
                    for (ts, rec) in vector2.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
                                let entry = acc_data.entry(time.time().clone()).or_insert_with(||HashSet::with_capacity(8));
                                // Output data only if it is new.
                                if !entry.contains(&ordered_tuple) {
                                    output.session(&time).give((ts, Data(true, ordered_tuple.clone())));
                                    entry.insert(ordered_tuple);
                                }
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = *cap.0;
                    acc_data.remove(&timepoint).unwrap_or_default();
                }
            },
        );

        (new_attr_order.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let (new_var_order, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts = HashMap::new();
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();


        let output_stream = self.binary_notify(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Anti Join",
            None,
            move |lhs_input, rhs_input, output, notificator| {
                lhs_input.for_each(|time, data| {
                    let time_point = time.time().clone();
                    data.swap(&mut vector1);
                    for (ts, rec) in vector1.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                save_tuple(tuple, *time, &mut lhs_stash);
                            }
                            // (FALSE AND NOT P)
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };

                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.time().clone();
                    data.swap(&mut vector2);
                    for (ts, rec) in vector2.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                save_tuple(tuple, *time, &mut rhs_stash);
                            }
                            // out put false for example (P AND NOT TRUE)
                            _ => output.session(&time).give((ts, rec)),
                        }
                    };
                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = cap.0.clone();

                    let lhs = lhs_stash.remove(&timepoint).unwrap_or_default();
                    let rhs = rhs_stash.remove(&timepoint).unwrap_or_default();

                    let ts = tp_to_ts.entry(*timepoint.time()).or_default();

                    if !lhs.is_empty() && !rhs.is_empty(){
                        for x in anti_join_difference(lhs, rhs, lhs_key_indices.clone(), rhs_key_indices.clone()) {
                            output.session(&cap.0).give((ts.clone(), Data(true, x)))
                        }
                    } else if rhs.is_empty() {
                        for x in lhs {
                            output.session(&cap.0).give((ts.clone(), Data(true, x)))
                        }
                    }

                    tp_to_ts.remove(&timepoint).unwrap_or_default();
                }
            },
        );

        (new_var_order.clone(), output_stream)
    }

    fn projection(&self, visitor: &mut usize, attrs: &Vec<String>, unwanted_vars: &Vec<String>, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);

        let stream = self.map(move |(ts, rec)| {
            match rec {
                Data(t, tuple) => (ts, Data(t, get_wanted_values(tuple, &indices))),
                // forward metadata unchanged
                _ => (ts, rec),
            }
        });

        (new_attrs, stream)
    }

    fn since(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool,) -> (Vec<String>, Stream<G, (usize, Record)>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let worker_index = self.scope().index().clone();

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, NaiveSatisfactionDs> = HashMap::with_capacity(8);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        // the if clause removes duplicates, the else clause doesn't
        let output_stream = if !deduplication {
            self.binary_frontier(
                &rhs_stream,
                Pipeline,
                Pipeline,
                "Since",
                move |_cap, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();
                    let mut vector2 = Vec::new();

                    move |lhs_input, rhs_input, output| {
                        lhs_input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_alpha(*tp, ts, &mut time_table,  tuple, &mut alphas, interval, true).iter().for_each( |(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    // empty ts
                                    MetaData(flag, is_true) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is_true)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        rhs_input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector2);
                            for (ts, rec) in vector2.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_beta(*tp, ts, &mut time_table,  tuple, rhs_index_location.clone(), &mut alphas, interval, true, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        // send result at respective time point
                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                            let tp = time.time();
                            alphas.iter_mut().for_each(|(_, ds)| {
                                ds.safe_remove_subscriber(&mut time_table, interval, *tp);
                            });
                            capas.remove(&tp);
                            unique_res.remove(&tp).unwrap_or_default();
                            unique_beta.remove(&tp).unwrap_or_default();
                        });
                    }
                },
            )
        } else {
            self.binary_frontier(
                &rhs_stream,
                Pipeline,
                Pipeline,
                "Since",
                move |_cap, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();
                    let mut vector2 = Vec::new();

                    move |lhs_input, rhs_input, output| {
                        lhs_input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_alpha(*tp, ts, &mut time_table,  tuple, &mut alphas, interval, true).iter().for_each( |(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is_true) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is_true)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        rhs_input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector2);
                            for (ts, rec) in vector2.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_beta(*tp, ts, &mut time_table,  tuple, rhs_index_location.clone(), &mut alphas, interval, true, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        // send result at respective time point
                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                            let tp = time.time();
                            alphas.iter_mut().for_each(|(_, ds)| { ds.safe_remove_subscriber(&mut time_table, interval, *tp); });
                            capas.remove(&tp);
                            unique_beta.remove(&tp).unwrap_or_default();
                        });
                    }
                },
            )
        };

        (rhs_attrs.clone(), output_stream)
    }

    fn until(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool,) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let worker_index = self.scope().index().clone();

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, NaiveSatisfactionDs> = HashMap::with_capacity(8);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        // saving all capabilities keys for faster access
        let mut sorted_capas: BTreeMap<usize, usize> = BTreeMap::new();
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();

        let mut end_of_stream_lhs = false;
        let mut end_of_stream_tp_lhs = 0;
        let mut end_of_stream_rhs = false;
        let mut end_of_stream_tp_rhs = 0;

        let output_stream = if !deduplication {
            self.binary_frontier(
                &rhs_stream,
                Pipeline,
                Pipeline,
                "Until",
                |_capability, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();
                    let mut vector2 = Vec::new();

                    move |lhs_input, rhs_input, output| {
                        lhs_input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_alpha(tp, ts, &mut time_table,  tuple, &mut alphas, interval, false).iter().for_each( |(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    // empty ts
                                    MetaData(flag, is_true) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                        } else {
                                            end_of_stream_lhs = true;
                                            end_of_stream_tp_lhs = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is_true)))
                                        }
                                    }
                                }
                            };


                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        rhs_input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector2);
                            for (ts, rec) in vector2.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_beta(tp, ts, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, false, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                        } else {
                                            end_of_stream_rhs = true;
                                            end_of_stream_tp_rhs = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };

                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        results.iter_mut().for_each( |(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        // manage releasing of time points
                        notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                                let current_tp = time.time();
                                alphas.iter_mut().for_each(|(_, ds)| {
                                    ds.safe_remove_subscriber(&mut time_table, interval, *current_tp);
                                });

                                let current_ts = *time_table.entry(*current_tp).or_default();
                                let b = match interval.get_end() {
                                    None => 0,
                                    Some(b) => b,
                                };

                                if !(b > current_ts) {
                                    let cut_off = current_ts - b;
                                    let mut to_remove = Vec::new();
                                    for (_, key_tp) in sorted_capas.range((Included(0usize), Excluded(cut_off))) {
                                        if let Some(_) = capas.get(&key_tp) {
                                            to_remove.push(*key_tp);
                                        }
                                    }

                                    for t in to_remove {
                                        capas.remove(&t);
                                        sorted_capas.remove(&t).unwrap_or_default();
                                        unique_res.remove(&t).unwrap_or_default();
                                        unique_beta.remove(&t).unwrap_or_default();
                                    }
                                }

                                if end_of_stream_lhs
                                    && end_of_stream_rhs
                                    && *current_tp == end_of_stream_tp_lhs
                                    && *current_tp == end_of_stream_tp_rhs
                                {
                                    capas.clear();
                                }
                            },
                        );
                    }
                },
            )
        } else {
            self.binary_frontier(
                &rhs_stream,
                Pipeline,
                Pipeline,
                "Until",
                |_capability, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();
                    let mut vector2 = Vec::new();

                    move |lhs_input, rhs_input, output| {
                        lhs_input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_alpha(tp, ts, &mut time_table,  tuple, &mut alphas, interval, false).iter().for_each( |(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is_true) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                        } else {
                                            end_of_stream_lhs = true;
                                            end_of_stream_tp_lhs = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is_true)))
                                        }
                                    }
                                }
                            };


                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        rhs_input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector2);
                            for (ts, rec) in vector2.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        process_beta(tp, ts, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, false, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                        } else {
                                            end_of_stream_rhs = true;
                                            end_of_stream_tp_rhs = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };

                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        results.iter_mut().for_each( |(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        // manage releasing of time points
                        notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                                let current_tp = time.time();
                                alphas.iter_mut().for_each(|(_, ds)| { ds.safe_remove_subscriber(&mut time_table, interval, *current_tp); });
                                let current_ts = *time_table.entry(*current_tp).or_default();
                                let b = match interval.get_end() {
                                    None => 0,
                                    Some(b) => b,
                                };

                                if !(b > current_ts) {
                                    let cut_off = current_ts - b;
                                    let mut to_remove = Vec::new();
                                    for (_, key_tp) in sorted_capas.range((Included(0usize), Excluded(cut_off))) {
                                        if let Some(_) = capas.get(&key_tp) {
                                            to_remove.push(*key_tp);
                                        }
                                    }

                                    for t in to_remove {
                                        capas.remove(&t);
                                        sorted_capas.remove(&t).unwrap_or_default();
                                        unique_beta.remove(&t).unwrap_or_default();
                                    }
                                }

                                if end_of_stream_lhs
                                    && end_of_stream_rhs
                                    && *current_tp == end_of_stream_tp_lhs
                                    && *current_tp == end_of_stream_tp_rhs
                                {
                                    capas.clear();
                                }
                            },
                        );
                    }
                },
            )
        };

        (rhs_attrs.clone(), output_stream)
    }

    fn filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                Filter::filter(self, move |(_ts, rec)| -> bool {match rec {
                    Data(_, tuple) => variable_eq_value(tuple, x.clone(), &lhs_indices),
                    _ => true,
                }})
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                Filter::filter(self, move |(_ts, rec)| match rec {
                    Data(_, tuple) => variable_eq_variable(tuple, &rhs_indices, &lhs_indices),
                    _ => true,
                })
            }
        };

        (attrs, output)
    }

    fn neg_filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let lhs_indices = get_var_indices(&attrs, var);
        let output = match val {
            Arg::Cst(x) => {
                Filter::filter(self, move |(_ts, rec)| match rec {
                    Data(_, tuple) => !variable_eq_value(tuple, x.clone(), &lhs_indices),
                    _ => true,
                })
            }
            Arg::Var(x) => {
                let rhs_indices = get_var_indices(&attrs, x);
                Filter::filter(self, move |(_ts, rec)| match rec {
                    Data(_, tuple) => !variable_eq_variable(tuple, &rhs_indices, &lhs_indices),
                    _ => true,
                })
            }
        };

        (attrs, output)
    }

    // // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(&self, visitor: &mut usize, side: bool, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side {
            lhs_key_indices
        } else {
            // Indicates if the operator is Once or Eventually
            if rhs_key_indices.is_empty() {
                let mut tmp = Vec::with_capacity(rhs_attrs.len());
                for i in 0..rhs_attrs.len() {
                    tmp.push(i);
                }
                tmp
            } else {
                rhs_key_indices
            }
        };

        let output = self
            .flat_map(move |(ts, data)| {
                let range = match &data {
                    Data(_, rec) => {
                        if !rec.is_empty() {
                            let k1 = split_keys_ref(rec, &key_indices);
                            let hash = calculate_hash(&k1);
                            hash..hash + 1
                        }else {
                            0..peers
                        }
                    }
                    _ => 0..peers,
                };
                range.map(move |i| (i, (ts, data.clone())))
            })
            .exchange(|ix| ix.0)
            .map(|i| i.1);

        let attrs = if side { lhs_attrs } else { rhs_attrs };
        (attrs.clone(), output)
    }

    // // remove all negative information and metadata before outputting
    fn exhaust(&self, visitor: &mut usize, _free_variables : Vec<String>, out: i32) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let mut vector1 = Vec::new();

        let out_stream = match out {
            0 => {//write to file
                Filter::filter(self, move |(_tps, rec)| match rec {
                    Data(true, _) => true,
                    _ => false
                })
            },
            1 => {//print to stdin
                self.unary(Pipeline, "Stdout print", move |_,_| move |input, _output| {
                    input.for_each(|time, data| {
                        data.swap(&mut vector1);
                        for (ts, rec) in vector1.drain(..) {
                            match rec {
                                Data(true, arg) => {
                                    println!("@{} (time-point {}): {}", ts, time.time(), format_record(arg))
                                }
                                _ => {}
                            }
                        }});
                })
            },
            _ => {
                //disregard output
                Filter::filter(self, move |(_tps, rec)| match rec {
                    _ => false
                })
            }
        };

        (
            vec![],
            out_stream
        )
    }

    fn equality(&self, visitor: &mut usize, attrs: &Vec<String>, target: &String, new_attr: &String, ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let mut target_index = 0;
        for (ind, fv) in attrs.into_iter().enumerate() {
            if fv == target {
                target_index = ind;
            }
        }
        // add the new index at the end and find the index from where to copy
        //let (indices, eq_attrs) = get_wanted_indices(&attrs, unwanted_vars);

        //attrs.push(new_attr);
        let mut new_attrs = attrs.clone();
        new_attrs.push(new_attr.clone());

        let stream = self.map(move |(ts, rec)| {
            match rec {
                Data(t, mut tuple) => {
                    //let mut tup = tuple.clone();
                    tuple.push(tuple[target_index].clone());
                    (ts, Data(t, tuple))
                }
                // forward metadata unchanged
                _ => (ts, rec),
            }
        });

        (new_attrs, stream)
    }

    fn next(&self, visitor: &mut usize, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let mut tp_to_ts : HashMap<usize, usize> = HashMap::new();
        let mut capas : HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        let mut stash : HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();

        let mut end_of_stream = false;
        let mut end_of_stream_tp = 0;
        let worker_index = self.scope().index().clone();

        let output = self.unary_frontier(Pipeline, "next", |_,_| {
            let mut notificator = FrontierNotificator::new();
            let mut vector1 = Vec::new();
            move |input, output| {
                input.for_each(|time, data| {
                    let tp = time.time().clone();
                    notificator.notify_at(time.delayed(&tp));

                    data.swap(&mut vector1);
                    for (ts, rec) in vector1.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                // if tp exists do nothing
                                // for novel tp add to mapping and query stash for next tp
                                for res in next_predecessor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    output.session(&time).give(res);
                                }
                                // if tp-1 exists
                                //      get ts check if in interval if in interval send at tp-1 else do nothing
                                // else
                                //      stash input until tp-1 is received or frontier advances
                                for res in next_successor(tuple, tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    if let Some(time1) = capas.get(&(tp-1)) {
                                        output.session(time1).give(res);
                                    }
                                }
                            }
                            MetaData(flag, is) => {
                                if flag {
                                    for res in next_predecessor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                        output.session(&time).give(res);
                                    }
                                } else {
                                    end_of_stream = true;
                                    end_of_stream_tp = tp;
                                }

                                if worker_index == 0 {
                                    output.session(&time).give((ts, MetaData(flag, is)))
                                }
                            }
                        }
                    };
                    capas.entry(tp).or_insert_with(|| time.retain());
                });

                notificator.for_each(&[input.frontier()], |time, _| {
                    let current_tp = time.time();
                    if *current_tp > 0 {
                        let cut_off = current_tp-1;
                        if let Some(_) = capas.get(&cut_off) {
                            capas.remove(&cut_off);
                            stash.remove(&cut_off).unwrap_or_default();
                        }
                    }

                    if end_of_stream && *current_tp == end_of_stream_tp {
                        capas.clear();
                    }
                });
            }
        });

        (attrs.clone(), output)
    }

    fn prev(&self, visitor: &mut usize, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let mut tp_to_ts : HashMap<usize, usize> = HashMap::new();
        let mut capas : HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        let mut stash : HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
        let worker_index = self.scope().index().clone();

        // for [ts',P(x,y)] send P(x,y) at previous ts'' if in interval
        let output = self.unary_frontier(Pipeline, "prev", |_,_| {
            let mut notificator = FrontierNotificator::new();
            let mut vector1 = Vec::new();
            move |input, output| {
                input.for_each(|time, data| {
                    let tp = time.time().clone();
                    notificator.notify_at(time.delayed(&tp));

                    data.swap(&mut vector1);
                    for (ts, rec) in vector1.drain(..) {
                        match rec {
                            Data(_, tuple) => {
                                // if tp exists do nothing
                                // for novel tp add to mapping and query stash for next tp
                                for res in prev_successor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    output.session(&time).give(res);
                                }

                                // if tp-1 exists
                                //      get ts check if in interval if in interval send at tp-1 else do nothing
                                // else
                                //      stash input until tp-1 is received or frontier advances
                                for res in prev_predecessor(tuple, tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    if let Some(time1) = capas.get(&(tp+1)) {
                                        output.session(time1).give(res);
                                    }
                                }
                            }
                            MetaData(flag, is) => {
                                if flag {
                                    for res in prev_successor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                        output.session(&time).give(res);
                                    }
                                }

                                if worker_index == 0 {
                                    // true increase by 1 for next send -1 if the interval is satisfied
                                    output.session(&time).give((ts, MetaData(flag, is)))
                                }
                            }
                        }
                    };
                    capas.entry(tp).or_insert_with(|| time.retain());
                });

                notificator.for_each(&[input.frontier()], |time, _| {
                    capas.remove(&time.time());
                    stash.remove(&time.time());
                });
            }
        });

        (attrs.clone(), output)
    }

    fn once(&self, visitor: &mut usize, attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, (usize, Record)>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        //let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let worker_index = self.scope().index().clone();

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: NaiveSatisfactionDs = NaiveSatisfactionDs::empty(true);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let mut alpha_tp : HashSet<usize> = HashSet::new();

        // the if clause removes duplicates, the else clause doesn't
        let output_stream =
            if !deduplication {
                self.unary_frontier(Pipeline, "Once", move |_cap, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();

                    move |input, output| {
                        input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        time_table.entry(*tp).or_insert_with(|| ts);
                                        if !alpha_tp.contains(tp) {
                                            process_alpha_simple(*tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                let has_tp = unique_res.contains_key(&tp_tmp);
                                                let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                                if !is_in_set {
                                                    results.entry(*tp_tmp)
                                                        .or_insert(Vec::new())
                                                        .push((*ts_tmp, Data(true, sat.clone())));
                                                    unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                                }
                                            });
                                            alpha_tp.insert(*tp);
                                        }

                                        process_beta_simple(*tp,  &mut time_table,  tuple, &mut alphas, interval, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                            if !alpha_tp.contains(tp) {
                                                process_alpha_simple(*tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                    let has_tp = unique_res.contains_key(&tp_tmp);
                                                    let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                                    if !is_in_set {
                                                        results.entry(*tp_tmp)
                                                            .or_insert(Vec::new())
                                                            .push((*ts_tmp, Data(true, sat.clone())));
                                                        unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                                    }
                                                });
                                                alpha_tp.insert(*tp);
                                            }
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        // send result at respective time point
                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        notificator.for_each(&[input.frontier()], |time, _| {
                            let tp = time.time();
                            alphas.safe_remove_subscriber(&mut time_table, interval, *tp);
                            capas.remove(&tp);
                            unique_res.remove(&tp).unwrap_or_default();
                            unique_beta.remove(&tp).unwrap_or_default();
                            alpha_tp.remove(&tp);
                        });
                    }
                })
            } else {
                self.unary_frontier(Pipeline, "Once", move |_cap, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();

                    move |input, output| {
                        input.for_each(|time, data| {
                            let tp = time.time();
                            notificator.notify_at(time.delayed(tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        time_table.entry(*tp).or_insert_with(|| ts);
                                        if !alpha_tp.contains(tp) {
                                            process_alpha_simple(*tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                            });
                                            alpha_tp.insert(*tp);
                                        }
                                        process_beta_simple(*tp, &mut time_table, tuple, &mut alphas, interval, &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(*tp).or_insert_with(|| ts);
                                            if !alpha_tp.contains(tp) {
                                                process_alpha_simple(*tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                    results.entry(*tp_tmp)
                                                        .or_insert(Vec::new())
                                                        .push((*ts_tmp, Data(true, sat.clone())));
                                                });
                                                alpha_tp.insert(*tp);
                                            }
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };
                            capas.entry(*tp).or_insert_with(|| time.retain());
                        });

                        // send result at respective time point
                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        notificator.for_each(&[input.frontier()], |time, _| {
                            let tp = time.time();
                            alphas.safe_remove_subscriber(&mut time_table, interval, *tp);
                            capas.remove(&tp);
                            unique_beta.remove(&tp).unwrap_or_default();
                            alpha_tp.remove(&tp);
                        });
                    }
                })
            };

        (attrs.clone(), output_stream)
    }

    fn eventually(&self, visitor: &mut usize, attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let worker_index = self.scope().index().clone();

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: NaiveSatisfactionDs = NaiveSatisfactionDs::empty(false);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        // saving all capabilities keys for faster access
        let mut sorted_capas: BTreeMap<usize, usize> = BTreeMap::new();
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<usize>> = HashMap::with_capacity(8);
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();
        let mut alpha_tp : HashSet<usize> = HashSet::new();

        let mut end_of_stream = false;
        let mut end_of_stream_tp = 0;

        let output_stream = if !deduplication {
            self.unary_frontier(
                Pipeline,
                "Eventually",
                |_capability, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();

                    move |input, output| {
                        input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        time_table.entry(tp).or_insert_with(|| ts);
                                        if !alpha_tp.contains(&tp) {
                                            process_alpha_simple(tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                let has_tp = unique_res.contains_key(&tp_tmp);
                                                let is_in_set = if has_tp { unique_res.entry(*tp_tmp).or_default().contains(sat) } else { false };
                                                if !is_in_set {
                                                    results.entry(*tp_tmp)
                                                        .or_insert(Vec::new())
                                                        .push((*ts_tmp, Data(true, sat.clone())));
                                                    unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                                }
                                            });
                                            alpha_tp.insert(tp);
                                        }
                                        process_beta_simple(tp, &mut time_table, tuple, &mut alphas, interval,  &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            let has_tp = unique_res.contains_key(&tp_tmp);
                                            let is_in_set = if has_tp {unique_res.entry(*tp_tmp).or_default().contains(sat)} else {false};
                                            if !is_in_set {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                                unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                            }
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                            if !alpha_tp.contains(&tp) {
                                                process_alpha_simple(tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                    let has_tp = unique_res.contains_key(&tp_tmp);
                                                    let is_in_set = if has_tp { unique_res.entry(*tp_tmp).or_default().contains(sat) } else { false };
                                                    if !is_in_set {
                                                        results.entry(*tp_tmp)
                                                            .or_insert(Vec::new())
                                                            .push((*ts_tmp, Data(true, sat.clone())));
                                                        unique_res.entry(*tp_tmp).or_default().insert(sat.clone());
                                                    }
                                                });
                                                alpha_tp.insert(tp);
                                            }
                                        } else {
                                            end_of_stream = true;
                                            end_of_stream_tp = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };

                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        results.iter_mut().for_each( |(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        // manage releasing of time points
                        notificator.for_each(&[input.frontier()], |time, _| {
                            let current_tp = time.time();
                            alphas.safe_remove_subscriber(&mut time_table, interval, *current_tp);

                            let current_ts = *time_table.entry(*current_tp).or_default();
                            let b = match interval.get_end() {
                                None => 0,
                                Some(b) => b,
                            };

                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();
                                for (_, key_tp) in sorted_capas.range((Included(0usize), Excluded(cut_off))) {
                                    if let Some(_) = capas.get(&key_tp) {
                                        to_remove.push(*key_tp);
                                    }
                                }

                                for t in to_remove {
                                    capas.remove(&t);
                                    sorted_capas.remove(&t).unwrap_or_default();
                                    unique_res.remove(&t).unwrap_or_default();
                                    unique_beta.remove(&t).unwrap_or_default();
                                    alpha_tp.remove(&t);
                                }
                            }

                            if end_of_stream && *current_tp == end_of_stream_tp {
                                capas.clear();
                            }
                        })
                    }
                }
            )
        } else {
            self.unary_frontier(
                Pipeline,
                "Eventually",
                |_capability, _info| {
                    let mut notificator = FrontierNotificator::new();
                    let mut vector1 = Vec::new();

                    move |input, output| {
                        input.for_each(|time, data| {
                            let tp = time.time().clone();
                            notificator.notify_at(time.delayed(&tp));

                            data.swap(&mut vector1);
                            for (ts, rec) in vector1.drain(..) {
                                match rec {
                                    Data(_, tuple) => {
                                        time_table.entry(tp).or_insert_with(|| ts);
                                        if !alpha_tp.contains(&tp) {
                                            process_alpha_simple(tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                results.entry(*tp_tmp)
                                                    .or_insert(Vec::new())
                                                    .push((*ts_tmp, Data(true, sat.clone())));
                                            });
                                            alpha_tp.insert(tp);
                                        }
                                        process_beta_simple(tp, &mut time_table, tuple, &mut alphas, interval,  &mut unique_beta).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                            results.entry(*tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((*ts_tmp, Data(true, sat.clone())));
                                        });
                                    }
                                    MetaData(flag, is) => {
                                        if flag {
                                            time_table.entry(tp).or_insert_with(|| ts);
                                            if !alpha_tp.contains(&tp) {
                                                process_alpha_simple(tp, &mut time_table, &mut alphas, interval).iter().for_each(|(tp_tmp, ts_tmp, sat)| {
                                                    results.entry(*tp_tmp)
                                                        .or_insert(Vec::new())
                                                        .push((*ts_tmp, Data(true, sat.clone())));
                                                });
                                                alpha_tp.insert(tp);
                                            }
                                        } else {
                                            end_of_stream = true;
                                            end_of_stream_tp = tp;
                                        }

                                        if worker_index == 0 {
                                            output.session(&time).give((ts, MetaData(flag, is)))
                                        }
                                    }
                                }
                            };

                            capas.entry(tp).or_insert_with(|| time.retain());
                            sorted_capas.insert(*time_table.entry(tp).or_default(), tp);
                        });

                        results.iter_mut().for_each( |(tp_tmp, data)| {
                            if let Some(time) = capas.get(&tp_tmp) {
                                output.session(time).give_iterator(data.drain(..));
                            }
                        });

                        // manage releasing of time points
                        notificator.for_each(&[input.frontier()], |time, _| {
                            let current_tp = time.time();
                            alphas.safe_remove_subscriber(&mut time_table, interval, *current_tp);

                            let current_ts = *time_table.entry(*current_tp).or_default();
                            let b = match interval.get_end() {
                                None => 0,
                                Some(b) => b,
                            };

                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();
                                for (_, key_tp) in sorted_capas.range((Included(0usize), Excluded(cut_off))) {
                                    if let Some(_) = capas.get(&key_tp) {
                                        to_remove.push(*key_tp);
                                    }
                                }

                                for t in to_remove {
                                    capas.remove(&t);
                                    sorted_capas.remove(&t).unwrap_or_default();
                                    unique_beta.remove(&t).unwrap_or_default();
                                    alpha_tp.remove(&t);
                                }
                            }

                            if end_of_stream && *current_tp == end_of_stream_tp {
                                capas.clear();
                            }
                        })
                    }
                }
            )
        };

        (attrs.clone(), output_stream)
    }
}

fn ternary<G, B, L, P1, P2, P3>(
    lhs_stream : Stream<G, Record>, rhs_stream : Stream<G, Record>, time_stream: Stream<G, usize>,
    lhs_pact : P1, rhs_pact : P2, time_pact: P3, constructor: B) -> Stream<G, Record>
where
    B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
    L: FnMut(&mut FrontieredInputHandle<G::Timestamp, Record, P1::Puller>,
        &mut FrontieredInputHandle<G::Timestamp, Record, P2::Puller>,
        &mut FrontieredInputHandle<G::Timestamp, usize, P3::Puller>,
        &mut OutputHandle<G::Timestamp, Record, Tee<G::Timestamp, Record>>)+'static,
    P1: ParallelizationContract<G::Timestamp, Record>,
    P2: ParallelizationContract<G::Timestamp, Record>,
    P2: ParallelizationContract<G::Timestamp, usize> {
    let mut builder = OperatorBuilder::new("Ternary".to_owned(), lhs_stream.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let mut rhs_input = builder.new_input(&rhs_stream, rhs_pact);
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut rhs_handle = FrontieredInputHandle::new(&mut rhs_input, &frontiers[2]);
            let mut output_handle = output_wrapper.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle);
        }
    });

    output_stream
}

fn prev_successor(tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Record)> {
    let mut result : Vec<(usize, FlowValues)> = Vec::new();
    if tp > 0 {
        if !tp_to_ts.contains_key(&tp) {
            tp_to_ts.entry(tp).or_insert_with(|| current);
            if let Some(stashed_tuples) = stash.get(&(tp-1)) {
                let previous = *tp_to_ts.entry(tp-1).or_default();
                for tup in stashed_tuples.clone().drain(..) {
                    if mem_since(previous, current, time_interval) {
                        result.push((current, Data(true, tup)))
                    }
                }
            }
        }
    }
    result
}

fn prev_predecessor(tuple : Vec<Constant>, tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Record)> {
    let mut result : Vec<(usize, FlowValues)> = Vec::new();
    if tp_to_ts.contains_key(&(tp+1)) {
        let previous = *tp_to_ts.entry(tp+1).or_default();
        if mem_since(current, previous, time_interval) {
            result.push((previous, Data(true, tuple)))
        }
    } else {
        stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
    }
    result
}

fn next_predecessor(tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Record)> {
    let mut result : Vec<(usize, FlowValues)> = Vec::new();
    if !tp_to_ts.contains_key(&tp) {
        tp_to_ts.entry(tp).or_insert_with(|| current);
        if let Some(stashed_tuples) = stash.get_mut(&(tp+1)) {
            let next = *tp_to_ts.entry(tp+1).or_default();
            for tup in stashed_tuples.drain(..) {
                if mem_until(next, current, time_interval) {
                    result.push((current, Data(true, tup)));
                }
            }
        }
    }
    result
}

fn next_successor(tuple: Vec<Constant>, tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Record)> {
    let mut result : Vec<(usize, FlowValues)> = Vec::new();
    if tp > 0 {
        if tp_to_ts.contains_key(&(tp-1)) {
            let previous = *tp_to_ts.entry(tp-1).or_default();
            if mem_until(current, previous, time_interval) {
                result.push((previous, Data(true, tuple)));
            }
        } else {
            stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
        }
    }
    result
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

pub(crate) fn var_equals_var(tuple: &Vec<Constant>, indices: &Vec<usize>) -> bool {
    let mut vars = BTreeSet::new();
    indices.iter().for_each(|i| {
        if let Some(value) = tuple.get(*i) {
            vars.insert(value);
        }
    });
    vars.len() <= 1
}

pub(crate) fn var_equals_val(tuple: &Vec<Constant>, val: &Arg, indices: &Vec<usize>) -> bool {
    let mut all_equal = true;
    indices.iter().for_each(|i| {
        if let Some(value) = tuple.get(*i) {
            match val {
                Arg::Cst(c) => {
                    match c {
                        Constant::Int(vi) => {
                            match value {
                                Constant::Int(vv) => {
                                    if vv != vi {
                                        all_equal = false;
                                    }
                                }
                                _ => {}
                            }
                        }
                        Constant::Str(vs) => {
                            match value {
                                Constant::Str(vv) => {
                                    if vs != vv {
                                        all_equal = false;
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    });
    all_equal
}

fn format_record(rec: Vec<Constant>) -> String {
    let mut res = "(".to_string();
    for arg in rec {
        res += &*format!("{},", arg).to_string()
    }
    res.pop();
    res = res + &*")".to_string();
    return res
}

fn anti_join_difference(lhs: HashSet<Vec<Constant>>, rhs: HashSet<Vec<Constant>>, lhs_keys: Vec<usize>, rhs_keys: Vec<usize>, ) -> Vec<Vec<Constant>> {
    let mut res: Vec<Vec<Constant>> = Vec::with_capacity(max(lhs.len(), rhs.len()));

    let mut rhs_hash_keys = HashSet::with_capacity(rhs.len());
    rhs.iter().for_each(|rh| {
        let mut tmp_vec = Vec::with_capacity(rhs_keys.len());
        rhs_keys.iter().for_each(|i| tmp_vec.push(rh[*i].clone()));
        rhs_hash_keys.insert(tmp_vec);
    });

    lhs.into_iter().for_each(|lh| {
        let mut lhs_signature = Vec::with_capacity(lhs_keys.len());
        lhs_keys.iter().for_each(|i| lhs_signature.push(lh[*i].clone()));

        if !rhs_hash_keys.contains(&lhs_signature) {
            res.push(lh)
        }
    });

    return res;
}

pub(crate) fn compute_alpha_satisfactions(alpha_ds: &mut NaiveSatisfactionDs, time_table: &HashMap<usize, usize>, time_interval: TimeInterval, beta_or_alpha : bool, record: Vec<Constant>, ) -> Vec<(usize, usize, Vec<Constant>)> {
    let out = if beta_or_alpha {
        alpha_ds.single_output(record)
    } else {
        alpha_ds.output()
    };

    let fun = if alpha_ds.since_or_until {mem_since} else {mem_until};
    let mut new_res = Vec::with_capacity(out.len());

    out.iter().for_each(|(valuation, vals, bound)| {
        if vals.len() > 0 {
            let beta_ts = *time_table.get(&bound).unwrap_or(&0);
            for i in vals[0]..vals[1] + 1 {
                let alpha_ts = *time_table.get(&i).unwrap_or(&0);
                if fun(beta_ts, alpha_ts, time_interval) {
                    let ts = *time_table.get(&i).unwrap_or(&0);
                    new_res.push((i, ts, valuation.clone()));
                }
            }
        }
    });

    return new_res;
}

pub(crate) fn mem_until(
    beta_ts: usize,
    alpha_ts: usize,
    time_interval: TimeInterval
) -> bool {
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b = 0;

    match time_interval.get_start() {
        None => is_left_infinite = true,
        Some(x) => a = x,
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        Some(x) => b = x,
    }

    return if !is_right_infinite && !is_left_infinite {
        alpha_ts + a <= beta_ts && alpha_ts + b >= beta_ts
    } else {
        false
    };
}

pub(crate) fn mem_since(
    beta_ts: usize,
    alpha_ts: usize,
    time_interval: TimeInterval
) -> bool {
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b = 0;

    match time_interval.get_start() {
        None => is_left_infinite = true,
        Some(x) => a = x,
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        Some(x) => b = x,
    }


    if !is_right_infinite && !is_left_infinite {
        // [a, b] interval
        return beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
    }

    if is_right_infinite && !(a > alpha_ts) {
        // [a, inf) interval
        return beta_ts <= alpha_ts - a
    }

    return false
}

// for since and until
pub(crate) fn process_beta(
    tp: usize, ts: usize, tp_to_ts: &mut HashMap<usize, usize>,
    tuple: Vec<Constant>, rhs_index_location: Vec<usize>, alphas: &mut HashMap<Vec<Constant>, NaiveSatisfactionDs>,
    interval: TimeInterval, mode: bool, unique_beta: &mut HashMap<usize, HashSet<Vec<Constant>>>) -> Vec<(usize, usize, Vec<Constant>)> {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    let key_assignments = split_keys_values(tuple.clone(), rhs_index_location);

    // prevent duplication
    if unique_beta.contains_key(&tp) && unique_beta.entry(tp).or_default().contains(&tuple) {
        return vec![]
    }

    // get alpha
    if !alphas.contains_key(&key_assignments) {
        alphas.insert(key_assignments.clone(), NaiveSatisfactionDs::empty(mode));
    };

    // add subscriber
    let alphas_ds = alphas.entry(key_assignments).or_default();
    alphas_ds.add_subscriber(tuple.clone(), tp);

    // add new beta
    unique_beta.entry(tp).or_default().insert(tuple.clone());

    // check output
    let res = alphas_ds.subscriber.len();
    let mut satisfied = Vec::with_capacity(1 + res);

    // check if interval includes bound
    if match interval.get_start() { None => false, Some(x) => x == 0} {
        let ts = *tp_to_ts.get(&tp).unwrap_or(&0);
        satisfied.push((tp, ts ,tuple.clone()));
    };

    let mut sat1 = Vec::with_capacity(alphas_ds.subscriber.len());
    sat1.append(&mut compute_alpha_satisfactions(alphas_ds, &tp_to_ts, interval, true, tuple));
    satisfied.append(&mut sat1);

    return satisfied;
}

pub(crate) fn process_beta_simple(
    tp: usize, tp_to_ts: &mut HashMap<usize, usize>, tuple: Vec<Constant>, alphas: &mut NaiveSatisfactionDs, interval: TimeInterval,  unique_beta: &mut HashMap<usize, HashSet<Vec<Constant>>>) -> Vec<(usize, usize, Vec<Constant>)> {
    // prevent duplication
    if unique_beta.contains_key(&tp) && unique_beta.entry(tp).or_default().contains(&tuple) {
        return vec![]
    }
    // get alpha
    alphas.add_subscriber(tuple.clone(), tp);
    // add new beta
    unique_beta.entry(tp).or_default().insert(tuple.clone());
    // check output
    let res = alphas.subscriber.len();
    let mut satisfied = Vec::with_capacity(1 + res);
    // check if interval includes bound
    if match interval.get_start() { None => false, Some(x) => x == 0} {
        let ts = *tp_to_ts.get(&tp).unwrap_or(&0);
        satisfied.push((tp, ts ,tuple.clone()));
    };
    let mut sat1 = Vec::with_capacity(alphas.subscriber.len());
    sat1.append(&mut compute_alpha_satisfactions(alphas, &tp_to_ts, interval, true, tuple));
    satisfied.append(&mut sat1);
    return satisfied;
}

// for since and until
pub(crate) fn process_alpha(
    tp: usize,
    ts: usize,
    tp_to_ts: &mut HashMap<usize, usize>,
    tuple: Vec<Constant>,
    alphas: &mut HashMap<Vec<Constant>, NaiveSatisfactionDs>,
    interval: TimeInterval,
    mode : bool,
) -> Vec<(usize, usize, Vec<Constant>)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    if !alphas.contains_key(&tuple) {
        let mut ds = NaiveSatisfactionDs::empty(mode);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
    } else {
        alphas.entry(tuple.clone()).or_default().insert(tp);
    }

    let alpha_ds = alphas.entry(tuple).or_default();
    let mut subs_length = 0;
    alpha_ds.subscriber.iter().for_each(|(_k,v)| subs_length += v.len());
    let mut res = Vec::with_capacity(subs_length);
    res.append(&mut compute_alpha_satisfactions(alpha_ds, &tp_to_ts, interval, false, vec![]));
    return res;
}

pub(crate) fn process_alpha_simple(tp: usize, tp_to_ts: &mut HashMap<usize, usize>, alphas: &mut NaiveSatisfactionDs, interval: TimeInterval) -> Vec<(usize, usize, Vec<Constant>)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    if let Some(_) = tp_to_ts.get(&tp) {
        alphas.insert(tp);
    }

    let mut subs_length = 0;
    alphas.subscriber.iter().for_each(|(_k,v)| subs_length += v.len());
    let mut res = Vec::with_capacity(subs_length);
    res.append(&mut compute_alpha_satisfactions(alphas, &tp_to_ts, interval, false, vec![]));
    return res;
}

fn is_relevant(current_tp: usize, bound: usize, mode: bool) -> bool {
    return if mode {
        // since case
        current_tp >= bound
    } else {
        current_tp <= bound
    };
}

pub(crate) fn get_wanted_indices(
    all: &Vec<String>,
    unwanted: &Vec<String>,
) -> (Vec<usize>, Vec<String>) {
    let mut indices = Vec::with_capacity(all.len()-unwanted.len());

    all.iter().enumerate().for_each(|(i, x)| {
        if !unwanted.contains(x) {
            indices.push(i);
        }
    });

    let mut attrs = all.clone();
    attrs.retain(|x| !unwanted.contains(&x));

    (indices, attrs)
}

pub(crate) fn get_wanted_values(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut wanted_values = Vec::with_capacity(indices.len());

    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    wanted_values
}

pub(crate) fn join_matching_tuples<D: Eq + Clone>(
    keys: &Vec<D>,
    non_keys1: &Vec<D>,
    non_keys2: &Vec<D>,
    is_lhs: bool,
) -> Vec<D> {
    return if is_lhs {
        let mut res: Vec<D> = non_keys1.clone();
        res.append(&mut (*keys).clone());
        res.append(&mut non_keys2.clone());
        res
    } else {
        let mut res: Vec<D> = non_keys2.clone();
        res.append(&mut (*keys).clone());
        res.append(&mut non_keys1.clone());
        res
    };
}

// get the common variables and the location of the common variables in fst
pub fn get_common_variables(lhs: Vec<String>, rhs: Vec<String>) -> (Vec<String>, Vec<usize>) {
    let mut common = Vec::new();
    let mut index = Vec::new();
    lhs.clone()
        .into_iter()
        .enumerate()
        .for_each(|(_i, var_name)| {
            rhs.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        common.push(var_name.clone());
                        index.push(j);
                    }
                })
        });
    (common, index)
}

// We assume here that all strings in 'fst' are unique and all strings in 'snd'
// are unique.
pub fn find_common_bound_variables(
    fst: Vec<String>,
    snd: Vec<String>,
) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone()
        .into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        // First columns will be the common ones
                        new_var_name_order.push(var_name2);
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });
    // After the common columns will be the non key columns from the first stream
    transfer_non_key_attrs_to(&mut new_var_name_order, fst, &lhs_key_indices);
    // Finally we add the non key columns from the second stream
    transfer_non_key_attrs_to(&mut new_var_name_order, snd, &rhs_key_indices);

    (new_var_name_order, lhs_key_indices, rhs_key_indices)
}

pub fn find_common_bound_variables1(
    fst: Vec<String>,
    snd: Vec<String>,
) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone()
        .into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        // First columns will be the common ones
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });

    // join variables on key  a b, b c -> a b c and sort
    let mut non_keys_lhs = fst.clone();
    let mut keys = Vec::new();
    let mut non_keys_rhs = snd.clone();

    for key in lhs_key_indices.clone() {
        keys.push(fst[key].clone());
        if key < non_keys_lhs.len() {
            non_keys_lhs.swap_remove(key);
        }
    }

    for key in rhs_key_indices.clone() {
        if key < non_keys_rhs.len() {
            non_keys_rhs.swap_remove(key);
        }
    }

    let mut tmp_order = non_keys_lhs.clone();
    tmp_order.append(&mut keys);
    tmp_order.append(&mut non_keys_rhs);

    (tmp_order, lhs_key_indices, rhs_key_indices)
}

fn transfer_non_key_attrs_to(attrs: &mut Vec<String>, vec: Vec<String>, key_indices: &Vec<usize>) {
    let (_keys, mut non_keys) = split_keys(vec, key_indices);
    attrs.append(&mut non_keys);
}

pub fn split_keys_values(vec: Vec<Constant>, key_indices: Vec<usize>) -> Vec<Constant> {
    let mut keys = Vec::with_capacity(key_indices.len());
    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

pub fn split_keys<T: Clone>(vec: Vec<T>, key_indices: &Vec<usize>) -> (Vec<T>, Vec<T>) {
    let mut keys = Vec::with_capacity(vec.len());
    let mut non_keys = Vec::with_capacity(vec.len());

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push(elem.clone());
        }
    });
    vec.into_iter().enumerate().for_each(|(i, elem)| {
        if !key_indices.contains(&i) {
            non_keys.push(elem);
        }
    });

    (keys, non_keys)
}

pub fn split_keys_ref<T: Clone>(vec: &Vec<T>, key_indices: &Vec<usize>) -> Vec<T> {
    let mut keys = Vec::with_capacity(key_indices.len());

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

pub(crate) fn save_keyed_tuple(
    key: &Vec<Constant>,
    non_key: &Vec<Constant>,
    time: usize,
    stash: &mut HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>,
) {
    stash
        .entry(time)
        .or_insert_with(|| HashMap::with_capacity(16))
        .entry(key.clone())
        .or_insert_with(|| Vec::with_capacity(8))
        .push(non_key.clone());
}

pub(crate) fn save_tuple(
    tuple: Vec<Constant>,
    time: usize,
    stash: &mut HashMap<usize, HashSet<Vec<Constant>>>,
) {
    stash
        .entry(time)
        .or_insert_with(||HashSet::with_capacity(8))
        .insert(tuple);
}

fn join_with_other(
    key: Vec<Constant>,
    non_key: Vec<Constant>,
    time: usize,
    stash: &HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>,
    is_lhs: bool,
) -> Vec<Vec<Constant>> {
    let mut joined_tuples = Vec::new();
    if let Some(ohs_timed_data) = stash.get(&time) {
        if let Some(ohs_non_keys) = ohs_timed_data.get(&key) {

            ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                let joined_tuple = join_matching_tuples(&key, &non_key, &ohs_non_key, is_lhs);
                joined_tuples.push(joined_tuple)
            });
        }
    }
    joined_tuples
}

pub(crate) fn tp(time: Product<(), usize>) -> usize {
    time.inner.clone()
}

pub(crate) fn reorder_attributes(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut keys = Vec::with_capacity(indices.len());
    indices.iter().for_each(|i| {
        if let Some(elem) = tuple.get(*i) {
            keys.push((*elem).clone());
        }
    });
    keys
}


pub(crate) fn restore_original_order(
    tuple: Vec<Arg>,
    fst: Vec<String>,
    snd: Vec<String>,
    new_var_order: Vec<String>,
) -> Vec<Arg> {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone()
        .into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        // First columns will be the common ones
                        new_var_name_order.push(var_name2);
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });

    let mut tmp_snd = snd.clone();
    for t in rhs_key_indices.clone() {
        tmp_snd.remove(t);
    }
    let mut ordered_vec = fst.clone();
    ordered_vec.append(&mut tmp_snd);

    let mut pos: Vec<usize> = Vec::new();
    // find variable position from original in new_var_order
    for v in ordered_vec.clone() {
        new_var_order.iter().enumerate().for_each(|(ind, name)| {
            if v == *name {
                pos.push(ind.clone());
            }
        });
    }

    let mut vec_new_tup = Vec::new();
    let mut new_names = Vec::new();
    for ind in pos.clone() {
        vec_new_tup.push(tuple[ind].clone());
        new_names.push(new_var_order[ind].clone());
    }

    println!("Reordered in operator:");
    for x in new_names.clone() {
        print!(" {} ", x);
    }
    println!();

    return vec_new_tup;
}

pub(crate) fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = Vec::with_capacity(attrs.len());
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });
    indices
}

pub(crate) fn print_vec(vec1: Vec<Intervals>) {
    print!("[");
    for v in vec1.iter() {
        print!("{} ", v);
    }
    println!("]")
}

pub(crate) fn print_rec(rec: Vec<Arg>) {
    print!("Rec [ ");
    for r in rec.clone() {
        print!("{} ", r);
    }
    println!("]");
}
