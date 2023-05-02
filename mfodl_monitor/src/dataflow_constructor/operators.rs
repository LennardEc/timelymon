use abomonation::Abomonation;
use nom::print;
use std::cmp::min;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::fs::File;
use std::io::Write;
use std::iter::FromIterator;
use std::ops::Bound::{Excluded, Included};
use std::ops::Range;
use std::time::Instant;
use std::{fmt, vec};
//use rustyline::CompletionType::List;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::channels::Content;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::generic::FrontieredInputHandle;
use timely::dataflow::operators::generic::Notificator;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::{CapabilityRef, Exchange as op, Operator};
use timely::dataflow::operators::{Filter as timely, Map};
use timely::dataflow::{Scope, Stream};
use timely::progress::frontier::MutableAntichain;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::PartialOrder;

use constants::calculate_hash;
use dataflow_constructor::dataflow_constructor::FlowValues::{Data, MetaData};
use dataflow_constructor::dataflow_constructor::Record;
use dataflow_constructor::satisfaction_ds::{Intervals, NaiveSatisfactionDs, SatisfactionDs};
use parser::formula_syntax_tree::{build_false, Arg};
use timeunits::{TimeInterval, TS};
use TP;

pub struct Profiling {
    pub(crate) op_name: String,
    pub(crate) worker_id: u64,
    pub(crate) aggregated_time: u128,
    pub(crate) received_events: u64,
    pub(crate) already_printed: bool,
}

impl fmt::Display for Profiling {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", format!("\nOperation {} at worker {}: \naggregated time in micros {} \nreceived events {}\n", self.op_name.to_string(), self.worker_id.to_string(), self.aggregated_time.to_string(), self.received_events.to_string()).to_string())
    }
}

// We need to use Record instead of D, because we need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Operators<G: Scope<Timestamp = Product<RootTimestamp, usize>>> {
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
    ) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn until(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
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

    fn exhaust(&self, visitor: &mut usize) -> (Vec<String>, Stream<G, (usize, Record)>);
}

impl<G: Scope<Timestamp = Product<RootTimestamp, usize>>> Operators<G>
for Stream<G, (usize, Record)>
{
    fn join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        // keys to join on
        let (new_attrs, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables1(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts = HashMap::new();

        // Key distribution for internal partition
        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let mut profiler = Profiling {
            op_name: "Join".to_string(),
            worker_id: self.scope().index() as u64,
            aggregated_time: 0,
            received_events: 0,
            already_printed: false,
        };

        let output_stream = self.binary_notify(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Join",
            None,
            move |lhs_input, rhs_input, output, notificator| {
                let start_exec = Instant::now();
                lhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, rec)| {
                        match rec {
                            Record::Data(_, tuple) => {
                                let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                                save_keyed_tuple(&key, &non_key, *time, &mut lhs_stash);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                let joined_tuples =
                                    join_with_other(key, non_key, *time, &rhs_stash, true);
                                //joined_tuples.into_iter().for_each(|t| output.session(&time).give((ts, Record::Data(true,restore_original_order(t, lhs_att.clone(), rhs_att.clone(), new_att.clone())))));
                                joined_tuples.into_iter().for_each(|t| {
                                    output.session(&time).give((ts, Record::Data(true, t)))
                                });
                            }
                            MetaData(false, false) => {
                                if !profiler.already_printed {
                                    println!("{}", profiler);
                                    profiler.already_printed = true;
                                }

                                output.session(&time).give((ts, rec))
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                        profiler.received_events += 1;
                    });
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, rec)| {
                        match rec {
                            Record::Data(_, tuple) => {
                                let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                                save_keyed_tuple(&key, &non_key, *time, &mut rhs_stash);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                let joined_tuples =
                                    join_with_other(key, non_key, *time, &lhs_stash, false);
                                //joined_tuples.into_iter().for_each(|t| output.session(&time).give((ts, Record::Data(true,restore_original_order(t, lhs_att.clone(), rhs_att.clone(), new_att.clone())))));
                                joined_tuples.into_iter().for_each(|t| {
                                    output.session(&time).give((ts, Record::Data(true, t)))
                                });
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                        profiler.received_events += 1;
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);
                    lhs_stash.remove(&timepoint);
                    rhs_stash.remove(&timepoint);
                }

                profiler.aggregated_time += start_exec.elapsed().as_micros();
            },
        );

        (new_attrs, output_stream)
    }

    fn union(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let (new_attr_order, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut acc_data = HashMap::new();

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let output_stream = self.binary_notify(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Union",
            None,
            move |lhs_input, rhs_input, output, notificator| {
                vec![(lhs_input, &lhs_key_indices), (rhs_input, &rhs_key_indices)]
                    .into_iter()
                    .for_each(|(input, key_indices)| {
                        input.for_each(|time, data| {
                            data.drain(..).for_each(|(ts, rec)| {
                                match rec {
                                    Record::Data(_, tuple) => {
                                        let ordered_tuple = reorder_attributes(tuple, key_indices);
                                        let entry =
                                            acc_data.entry(tp(*time)).or_insert_with(HashSet::new);

                                        // Output data only if it is new.
                                        if !entry.contains(&ordered_tuple) {
                                            output.session(&time).give((
                                                ts,
                                                Record::Data(true, ordered_tuple.clone()),
                                            ));
                                            entry.insert(ordered_tuple);
                                        }
                                    }
                                    _ => output.session(&time).give((ts, rec)),
                                }
                            });

                            notificator.notify_at(time.delayed(&time.time()));
                        });
                    });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);
                    acc_data.remove(&timepoint);
                }
            },
        );

        (new_attr_order.clone(), output_stream)
    }

    fn anti_join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let (new_var_order, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts = HashMap::new();

        let mut profiler = Profiling {
            op_name: "AntiJoin".to_string(),
            worker_id: self.scope().index() as u64,
            aggregated_time: 0,
            received_events: 0,
            already_printed: false,
        };

        let output_stream = self.binary_notify(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Anti Join",
            None,
            move |lhs_input, rhs_input, output, notificator| {
                let start_exec = Instant::now();
                lhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, rec)| {
                        match rec {
                            Record::Data(_, tuple) => {
                                //let ordered_tuple = reorder_attributes(tuple, &lhs_key_indices);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                //save_tuple(ordered_tuple, *time, &mut lhs_stash);
                                save_tuple(tuple, *time, &mut lhs_stash);
                            }
                            MetaData(false, false) => {
                                if !profiler.already_printed {
                                    println!("{}", profiler);
                                    profiler.already_printed = true;
                                }

                                output.session(&time).give((ts, rec))
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                        profiler.received_events += 1;
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, rec)| {
                        match rec {
                            Record::Data(_, tuple) => {
                                //let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
                                tp_to_ts.entry(time_point).or_insert_with(|| ts);
                                //save_tuple(ordered_tuple, *time, &mut rhs_stash);
                                save_tuple(tuple, *time, &mut rhs_stash);
                            }
                            _ => output.session(&time).give((ts, rec)),
                        }
                        profiler.received_events += 1;
                    });
                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);

                    let lhs = lhs_stash.remove(&timepoint).unwrap_or(HashSet::new());
                    let rhs = rhs_stash.remove(&timepoint).unwrap_or(HashSet::new());

                    let ts = tp_to_ts.entry(timepoint).or_default();
                    //lhs.difference(&rhs).for_each(|t| output.session(&cap.0).give((ts.clone(), Record::Data(true, t.clone()))));
                    for x in anti_join_difference(
                        lhs.clone(),
                        rhs.clone(),
                        lhs_key_indices.clone(),
                        rhs_key_indices.clone(),
                    ) {
                        output
                            .session(&cap.0)
                            .give((ts.clone(), Record::Data(true, x.clone())))
                    }
                }

                profiler.aggregated_time += start_exec.elapsed().as_micros();
            },
        );

        (new_var_order.clone(), output_stream)
    }

    fn projection(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>,
        unwanted_vars: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);

        let stream = self.map(move |(ts, rec)| {
            match rec {
                Record::Data(t, tuple) => (ts, Record::Data(t, get_wanted_values(tuple, &indices))),
                // forward metadata unchanged
                _ => (ts, rec),
            }
        });

        (new_attrs, stream)
    }

    fn since(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        // update visitor
        *visitor = visitor.clone() + 1;

        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let worker_index = self.scope().index().clone();

        // key exchanges
        let lhs_pact = key_exchange_temporal!(lhs_key_indices, worker_index.clone() as u64);
        let rhs_pact = key_exchange_temporal!(rhs_key_indices, worker_index.clone() as u64);

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        //let mut betas: HashMap<Vec<Arg>, HashMap<usize, NaiveSatisfactionDs>> = HashMap::new();
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::new();
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<Product<RootTimestamp, usize>>> = HashMap::new();
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::new();

        let mut counter = 0;

        let mut profiler = Profiling {
            op_name: "Since".to_string(),
            worker_id: self.scope().index() as u64,
            aggregated_time: 0,
            received_events: 0,
            already_printed: false,
        };

        let output_stream = self.binary_frontier(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Since",
            move |cap, info| {
                let mut notificator = FrontierNotificator::new();
                let mut alpha_notificator = FrontierNotificator::new();
                let mut beta_notificator = FrontierNotificator::new();

                move |lhs_input, rhs_input, output| {
                    let start_exec = Instant::now();
                    lhs_input.for_each(|time, data| {
                        let tp = time.inner.clone();
                        let tp_prod = &Product::new(time.outer.clone(), tp.clone());
                        notificator.notify_at(time.delayed(tp_prod));

                        data.drain(..).for_each(|(ts, rec)| {
                            match rec {
                                Record::Data(_, tuple) => {
                                    //println!("Data lhs Since at worker {}", worker_index.clone());
                                    alpha_notificator.notify_at(time.delayed(tp_prod));
                                    for (tp_tmp, ts_tmp, sat) in process_alpha(
                                        tp,
                                        ts,
                                        &mut time_table,
                                        tuple.clone(),
                                        &mut alphas,
                                        &mut betas,
                                        &mut index,
                                        interval,
                                        &mut counter,
                                        true,
                                    ) {
                                        // add result into results
                                        results.entry(tp_tmp).or_insert(Vec::new()).push((
                                            ts_tmp.clone(),
                                            Record::Data(true, sat.clone()),
                                        ));
                                    }
                                }
                                // empty ts
                                Record::MetaData(true, is_true) => {
                                    time_table.entry(tp.clone()).or_insert_with(|| ts.clone());
                                    if is_true {
                                        // println!("Data lhs Since at worker {}", worker_index.clone());
                                        alpha_notificator.notify_at(time.delayed(tp_prod));
                                        for (tp_tmp, ts_tmp, sat) in process_alpha(
                                            tp,
                                            ts,
                                            &mut time_table,
                                            vec![],
                                            &mut alphas,
                                            &mut betas,
                                            &mut index,
                                            interval,
                                            &mut counter,
                                            true,
                                        ) {
                                            results.entry(tp_tmp).or_insert(Vec::new()).push((
                                                ts_tmp.clone(),
                                                Record::Data(true, sat.clone()),
                                            ));
                                        }
                                    }

                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(true, is_true)))
                                    }
                                }
                                // forward end of stream
                                Record::MetaData(false, is_true) => {
                                    //println!("EOS lhs Since at {}", tp.clone());
                                    //println!("{}", profiler);
                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(false, is_true)))
                                    }
                                }
                            }
                            profiler.received_events += 1;
                        });
                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                    });

                    rhs_input.for_each(|time, data| {
                        let tp = time.inner.clone();
                        let tp_prod = &Product::new(time.outer.clone(), tp.clone());
                        notificator.notify_at(time.delayed(tp_prod));

                        data.drain(..).for_each(|(ts, rec)| {
                            match rec {
                                Record::Data(_, tuple) => {
                                    //println!("Data rhs Since at worker {}", worker_index.clone());
                                    beta_notificator.notify_at(time.delayed(tp_prod));
                                    for (tp_tmp, ts_tmp, sat) in process_beta(
                                        tp,
                                        ts,
                                        &mut time_table,
                                        tuple.clone(),
                                        rhs_index_location.clone(),
                                        &mut alphas,
                                        &mut betas,
                                        &mut index,
                                        interval,
                                        &mut counter,
                                        true,
                                    ) {
                                        results.entry(tp_tmp).or_insert(Vec::new()).push((
                                            ts_tmp.clone(),
                                            Record::Data(true, sat.clone()),
                                        ));
                                    }
                                }
                                // empty ts
                                Record::MetaData(true, is) => {
                                    time_table.entry(tp.clone()).or_insert_with(|| ts.clone());
                                    //println!("------------------------------------- meta data at worker {}", worker_index.clone());
                                    if worker_index == 0 {
                                        output.session(&time).give((ts.clone(), MetaData(true, is)))
                                    }
                                }
                                // forward end of stream
                                Record::MetaData(false, is) => {
                                    //println!("EOS rhs Since at {}", tp.clone());
                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(false, is)))
                                    }
                                }
                            }
                            profiler.received_events += 1;
                        });
                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                    });

                    // send result at respective time point
                    for (tp_tmp, data) in results.iter_mut() {
                        if let Some(time) = capas.get(&tp_tmp) {
                            output.session(time).give_iterator(data.drain(..));
                        }
                    }

                    alpha_notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            let tp = time.inner.clone();
                            // given both frontiers are advanced to the same time point, remove all satisfaction to the left of the frontier
                            // -> no new beta can arrive and all other betas have the satisfactions already
                            for (_, alpha_ds) in alphas.iter_mut() {
                                alpha_ds.clean_up(tp.clone())
                            }
                        },
                    );

                    beta_notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            let tp = time.inner.clone();

                            // check which alphas have gaps
                            let mut alpha_keys = Vec::new();
                            for (keys, alpha_ds) in alphas.iter_mut() {
                                if alpha_ds.has_gap(tp).0 {
                                    alpha_keys.push(keys.clone());
                                }
                            }

                            // try to remove betas
                            for k in alpha_keys.clone() {
                                let mut new_vec = Vec::new();
                                for (tmp_tp, beta_ds) in betas.entry(k.clone()).or_default() {
                                    let mut t = NaiveSatisfactionDs::init(
                                        true,
                                        beta_ds.satisfactions.clone(),
                                        0,
                                    );
                                    t.slide_bound(beta_ds.bound.clone() as usize);
                                    if !t.safe_to_remove(tp.clone()) {
                                        new_vec.push((tmp_tp.clone(), t))
                                    }
                                }
                                betas.insert(k.clone(), new_vec);
                            }

                            if !alpha_keys.is_empty() {
                                // remove empty entries
                                betas.retain(|rec, vec| !vec.is_empty());
                            }
                        },
                    );

                    notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            // release capability for frontier tp
                            capas.remove(&time.inner);
                        },
                    );

                    profiler.aggregated_time += start_exec.elapsed().as_micros();
                }
            },
        );
        (rhs_attrs.clone(), output_stream)
    }

    fn until(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, (usize, Record)>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let worker_index = self.scope().index().clone();

        // key exchanges
        let lhs_pact = key_exchange_temporal!(lhs_key_indices, worker_index.clone() as u64);
        let rhs_pact = key_exchange_temporal!(rhs_key_indices, worker_index.clone() as u64);

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::new();
        // saving all capabilities keys for faster access
        let mut sorted_capas: BTreeMap<usize, usize> = BTreeMap::new();
        // saving all capabilities and the time point
        let mut capas: HashMap<usize, Capability<Product<RootTimestamp, usize>>> = HashMap::new();
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<(usize, Record)>> = HashMap::new();
        // counter
        let mut counter = 0;

        let mut end_of_stream_lhs = false;
        let mut end_of_stream_tp_lhs = 0;
        let mut end_of_stream_rhs = false;
        let mut end_of_stream_tp_rhs = 0;

        let mut profiler = Profiling {
            op_name: "Until".to_string(),
            worker_id: self.scope().index() as u64,
            aggregated_time: 0,
            received_events: 0,
            already_printed: false,
        };

        let output_stream = self.binary_frontier(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Until",
            |capability, info| {
                let mut alpha_notificator = FrontierNotificator::new();
                let mut beta_notificator = FrontierNotificator::new();
                let mut notificator = FrontierNotificator::new();

                move |lhs_input, rhs_input, output| {
                    let start_exec = Instant::now();
                    // hold on to edge changes until it is time.
                    lhs_input.for_each(|time, data| {
                        let tp = time.inner.clone();
                        let tp_prod = &Product::new(time.outer.clone(), tp.clone());
                        notificator.notify_at(time.delayed(tp_prod));

                        data.drain(..).for_each(|(ts, rec)| {
                            match rec {
                                Record::Data(_, tuple) => {
                                    //println!("---------- LHS Worker {}", worker_index.clone());
                                    alpha_notificator.notify_at(time.delayed(tp_prod));

                                    for (tp_tmp, ts_tmp, sat) in process_alpha(
                                        tp,
                                        ts,
                                        &mut time_table,
                                        tuple.clone(),
                                        &mut alphas,
                                        &mut betas,
                                        &mut index,
                                        interval,
                                        &mut counter,
                                        false,
                                    ) {
                                        // add result into results
                                        //println!("lhs result at {}:  TMP_TP {}: {} {}", tp.clone(), tp_tmp.clone(), sat[0].clone(), sat[1].clone());
                                        results
                                            .entry(tp_tmp)
                                            .or_insert(Vec::new())
                                            .push((ts_tmp.clone(), Data(true, sat.clone())));
                                    }
                                }
                                // empty ts
                                Record::MetaData(true, is_true) => {
                                    time_table.entry(tp.clone()).or_insert_with(|| ts.clone());
                                    if is_true {
                                        //println!("Data lhs Since at worker {}", worker_index.clone());
                                        alpha_notificator.notify_at(time.delayed(tp_prod));
                                        for (tp_tmp, ts_tmp, sat) in process_alpha(
                                            tp,
                                            ts,
                                            &mut time_table,
                                            vec![],
                                            &mut alphas,
                                            &mut betas,
                                            &mut index,
                                            interval,
                                            &mut counter,
                                            false,
                                        ) {
                                            results
                                                .entry(tp_tmp)
                                                .or_insert(Vec::new())
                                                .push((ts_tmp.clone(), Data(true, sat.clone())));
                                        }
                                    }

                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(true, is_true)))
                                    }
                                }
                                // forward end of stream
                                Record::MetaData(false, is_true) => {
                                    //println!("{}", profiler);
                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(false, is_true)))
                                    }
                                    end_of_stream_lhs = true;
                                    end_of_stream_tp_lhs = tp.clone();
                                }
                            }
                            profiler.received_events += 1;
                        });

                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                        sorted_capas.insert(*time_table.entry(tp.clone()).or_default(), tp.clone());
                    });

                    rhs_input.for_each(|time, data| {
                        let tp = time.inner.clone();
                        let tp_prod = &Product::new(time.outer.clone(), tp.clone());
                        notificator.notify_at(time.delayed(tp_prod));

                        data.drain(..).for_each(|(ts, rec)| {
                            match rec {
                                Record::Data(_, tuple) => {
                                    // println!("---------- RHS Worker {}", worker_index.clone());
                                    beta_notificator.notify_at(time.delayed(tp_prod));

                                    for (tp_tmp, ts_tmp, sat) in process_beta(
                                        tp,
                                        ts,
                                        &mut time_table,
                                        tuple.clone(),
                                        rhs_index_location.clone(),
                                        &mut alphas,
                                        &mut betas,
                                        &mut index,
                                        interval,
                                        &mut counter,
                                        false,
                                    ) {
                                        //println!("rhs result at {}:  TMP_TP {}: {} {}", tp.clone(), tp_tmp.clone(), sat[0].clone(), sat[1].clone());
                                        results.entry(tp_tmp).or_insert(Vec::new()).push((
                                            ts_tmp.clone(),
                                            Record::Data(true, sat.clone()),
                                        ));
                                    }
                                }
                                // empty ts
                                Record::MetaData(true, is) => {
                                    time_table.entry(tp.clone()).or_insert_with(|| ts.clone());
                                    if worker_index == 0 {
                                        output.session(&time).give((ts.clone(), MetaData(true, is)))
                                    }
                                }
                                // forward end of stream
                                Record::MetaData(false, is) => {
                                    if worker_index == 0 {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(false, is)))
                                    }
                                    end_of_stream_rhs = true;
                                    end_of_stream_tp_rhs = tp.clone();
                                }
                            }
                            profiler.received_events += 1;
                        });

                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                        sorted_capas.insert(*time_table.entry(tp.clone()).or_default(), tp.clone());
                    });

                    for (tp_tmp, data) in results.iter_mut() {
                        if let Some(time) = capas.get(&tp_tmp) {
                            output.session(time).give_iterator(data.drain(..));
                        }
                    }

                    alpha_notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            // consider b
                            // find the alphas that are safe to remove like notificator
                            let current_tp = time.inner.clone();
                            let current_ts = *time_table.entry(current_tp.clone()).or_default();

                            let b = match interval.get_end() {
                                None => 0, // cannot be reached
                                Some(b) => b,
                            };

                            if current_ts >= b + 1 {
                                let cut_off = current_ts - b - 1;
                                if let Some(k) = time_table.iter().find_map(|(k, v)| {
                                    if *v == cut_off {
                                        Some(*k)
                                    } else {
                                        None
                                    }
                                }) {
                                    for (_, alpha_ds) in alphas.iter_mut() {
                                        alpha_ds.clean_up(k.clone());
                                    }
                                }
                            }
                        },
                    );

                    beta_notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            let tp = time.inner.clone();

                            // check which alphas have gaps
                            let mut alpha_keys = Vec::new();
                            for (keys, alpha_ds) in alphas.iter_mut() {
                                if alpha_ds.has_gap(tp).0 {
                                    alpha_keys.push(keys.clone());
                                }
                            }

                            // try to remove betas
                            for k in alpha_keys.clone() {
                                let mut new_vec = Vec::new();
                                for (tmp_tp, beta_ds) in betas.entry(k.clone()).or_default() {
                                    let mut t = NaiveSatisfactionDs::init(
                                        false,
                                        beta_ds.satisfactions.clone(),
                                        0,
                                    );
                                    t.slide_bound(beta_ds.bound.clone() as usize);
                                    if !t.safe_to_remove(tp.clone()) {
                                        new_vec.push((tmp_tp.clone(), t))
                                    }
                                }
                                betas.insert(k.clone(), new_vec);
                            }

                            if !alpha_keys.is_empty() {
                                // remove empty entries
                                betas.retain(|rec, vec| !vec.is_empty());
                            }
                        },
                    );

                    // manage releasing of time points
                    notificator.for_each(
                        &[lhs_input.frontier(), rhs_input.frontier()],
                        |time, _| {
                            let current_tp = time.inner.clone();
                            let current_ts = *time_table.entry(current_tp.clone()).or_default();
                            let b = match interval.get_end() {
                                None => 0,
                                Some(b) => b,
                            };

                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();
                                for (_, key_tp) in
                                sorted_capas.range((Included(0 as usize), Excluded(cut_off)))
                                {
                                    if let Some(_) = capas.get(&key_tp) {
                                        to_remove.push(key_tp.clone());
                                    }
                                }

                                for t in to_remove {
                                    capas.remove(&t);
                                    sorted_capas.remove(&t);
                                }
                            }

                            if end_of_stream_lhs
                                && end_of_stream_rhs
                                && current_tp == end_of_stream_tp_lhs
                                && current_tp == end_of_stream_tp_rhs
                            {
                                capas.clear();
                            }
                        },
                    );

                    profiler.aggregated_time += start_exec.elapsed().as_micros();
                }
            },
        );
        (rhs_attrs.clone(), output_stream)
    }

    fn filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let indices = get_var_indices(&attrs, var);

        let output = timely::filter(self, move |(ts, rec)| match rec {
            Record::Data(_, tuple) => var_equals_val(tuple, &val, &indices),
            _ => true,
        });

        (attrs, output)
    }

    fn neg_filter(
        &self,
        visitor: &mut usize,
        attrs: Vec<String>,
        var: String,
        val: Arg,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let indices = get_var_indices(&attrs, var);

        let output = timely::filter(self, move |(ts, rec)| match rec {
            Record::Data(_, tuple) => !var_equals_val(tuple, &val, &indices),
            _ => true,
        });

        (attrs, output)
    }

    // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(
        &self,
        visitor: &mut usize,
        side: bool,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side {
            lhs_key_indices
        } else {
            // Indicates if the operator is a Once or Eventually
            if rhs_key_indices.is_empty() {
                let mut tmp = vec![];
                for i in 0..rhs_attrs.len() {
                    tmp.push(i);
                }
                tmp
            } else {
                rhs_key_indices
            }
        };

        let output = self
            .flat_map(move |data| {
                let range = match data.1.clone() {
                    Data(_, rec) => {
                        let k1 = split_keys(rec.clone(), &key_indices).0;
                        let hash = calculate_hash(&k1);
                        //println!("Hash clone: {}", hash.clone());
                        (hash.clone()..hash.clone() + 1)
                    }
                    _ => (0..peers),
                };
                range.map(move |i| (i, data.clone()))
            })
            .exchange(|ix| ix.0)
            .map(|i| i.1);

        let attrs = if side { lhs_attrs } else { rhs_attrs };
        (attrs.clone(), output)
    }

    // remove all negative information and metadata before outputting
    fn exhaust(&self, visitor: &mut usize) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone() + 1;

        (
            vec![],
            timely::filter(self, move |(ts, tuple)| match tuple {
                Record::Data(true, _) => true,
                _ => false,
            }),
        )
    }
}

fn anti_join_difference(
    lhs: HashSet<Vec<Arg>>,
    rhs: HashSet<Vec<Arg>>,
    lhs_keys: Vec<usize>,
    rhs_keys: Vec<usize>,
) -> Vec<Vec<Arg>> {
    let mut res: Vec<Vec<Arg>> = Vec::new();

    // create a hashset of only the keys
    let mut rhs_hash_keys = HashSet::new();
    for rh in rhs {
        let mut tmp_vec = Vec::new();
        for i in rhs_keys.clone() {
            tmp_vec.push(rh[i].clone())
        }
        rhs_hash_keys.insert(tmp_vec);
    }

    for lh in lhs {
        let mut lhs_signature = Vec::new();
        for i in lhs_keys.clone() {
            lhs_signature.push(lh[i].clone())
        }

        if !rhs_hash_keys.contains(&lhs_signature) {
            res.push(lh)
        }
    }

    return res;
}

pub(crate) fn compute_beta_satisfaction(
    beta_record: Vec<Arg>,
    mut time_table: HashMap<usize, usize>,
    time_interval: TimeInterval,
    current_tp: usize,
) -> Vec<(usize, usize, Vec<Arg>)> {
    let start_is_zero = match time_interval.get_start() {
        None => false,
        Some(x) => (x == 0),
    };
    return if start_is_zero {
        let ts = time_table.entry(current_tp).or_default();
        vec![(current_tp, ts.clone(), beta_record.clone())]
    } else {
        vec![]
    };
}

pub(crate) fn compute_alpha_satisfactions(
    beta_record: Vec<Arg>,
    mut beta_ds: &mut NaiveSatisfactionDs,
    time_table: &HashMap<usize, usize>,
    time_interval: TimeInterval,
    current_tp: usize,
) -> Vec<(usize, usize, Vec<Arg>)> {
    //println!("Alpha Sats:");
    // empty or vector with two elements
    let vals = beta_ds.output();

    // pattern match if empty no new satisfactions
    if vals.is_empty() {
        //println!("No output");
        return vec![];
    }

    //println!("Output [{}, {}]", vals[0].clone(), vals[1].clone());

    // interval computation for a timestamp
    // get lower bound for ts given interval
    // get higher bound fot ts given interval
    // check if lower bound of beta is equal or bigger than lower bound interval
    // check if highest ts is equal or bigger than upper bound interval
    let lowest_satisfied_tp = beta_ds.get_bound();
    let ts = time_table.get(&vals[0]).unwrap_or(&0);
    return if vals[0] == vals[1] {
        if beta_ds.since_or_until {
            if mem_since(
                lowest_satisfied_tp as usize,
                vals[0],
                time_interval,
                time_table,
            ) {
                vec![(vals[0], ts.clone(), beta_record.clone())]
            } else {
                vec![]
            }
        } else {
            if mem_until(
                lowest_satisfied_tp as usize,
                vals[0],
                time_interval,
                time_table,
            ) {
                vec![(vals[0], ts.clone(), beta_record.clone())]
            } else {
                vec![]
            }
        }
    } else {
        let mut new_res = Vec::new();
        // returned interval
        for i in vals[0]..vals[1] + 1 {
            let ts = time_table.get(&i).unwrap_or(&0);
            if beta_ds.since_or_until {
                if mem_since(lowest_satisfied_tp as usize, i, time_interval, time_table) {
                    new_res.push((i, ts.clone(), beta_record.clone()));
                }
            } else {
                if mem_until(lowest_satisfied_tp as usize, i, time_interval, time_table) {
                    new_res.push((i, ts.clone(), beta_record.clone()));
                }
            }
        }
        new_res
    };
}

pub(crate) fn mem_until(
    lowest_satisfied_tp: usize,
    highest_satisfied_tp: usize,
    time_interval: TimeInterval,
    tp_to_ts: &HashMap<usize, usize>,
) -> bool {
    let beta_ts = *tp_to_ts.get(&lowest_satisfied_tp).unwrap_or(&0);
    let alpha_ts = *tp_to_ts.get(&highest_satisfied_tp).unwrap_or(&0);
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
        // [a, b] interval
        alpha_ts + a <= beta_ts && alpha_ts + b >= beta_ts
    } else {
        // (inf, x)/] legal for since?
        false
    };
}

pub(crate) fn mem_since(
    lowest_satisfied_tp: usize,
    highest_satisfied_tp: usize,
    time_interval: TimeInterval,
    mut tp_to_ts: &HashMap<usize, usize>,
) -> bool {
    let beta_ts = *tp_to_ts.get(&lowest_satisfied_tp).unwrap_or(&0);
    let alpha_ts = *tp_to_ts.get(&highest_satisfied_tp).unwrap_or(&0);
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
        // [a, b] interval
        beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
    } else if is_right_infinite {
        // [a, inf) interval
        if a > alpha_ts {
            false
        } else {
            beta_ts <= alpha_ts - a
        }
    } else {
        false
    };
}

// for since and until
pub(crate) fn process_beta(
    tp: usize,
    ts: usize,
    tp_to_ts: &mut HashMap<usize, usize>,
    tuple: Vec<Arg>,
    rhs_index_location: Vec<usize>,
    alphas: &mut HashMap<Vec<Arg>, NaiveSatisfactionDs>,
    betas: &mut HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>>,
    index: &mut HashMap<Vec<Arg>, Vec<Vec<Arg>>>,
    interval: TimeInterval,
    counter: &mut usize,
    mode: bool,
) -> Vec<(usize, usize, Vec<Arg>)> {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    //println!("process beta: ");
    // check if beta exists if yes ignore (necessary?)
    let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());

    // get alpha satisfactions for this beta
    let prev_alphas = alphas
        .entry(key_assignments.clone())
        .or_default()
        .copy_satisfactions();
    let mut ds = NaiveSatisfactionDs::init(mode, prev_alphas, 0);
    ds.slide_bound(tp);
    *counter = counter.clone() + 1;

    let mut satisfied =
        compute_beta_satisfaction(tuple.clone(), tp_to_ts.clone(), interval, tp.clone());

    // check output
    let mut sat1 =
        compute_alpha_satisfactions(tuple.clone(), &mut ds, &tp_to_ts, interval, tp.clone());
    satisfied.append(&mut sat1);

    // insert to beta
    if betas.contains_key(&tuple.clone()) {
        betas.entry(tuple.clone()).or_default().push((tp, ds));
    } else {
        betas.insert(tuple.clone(), vec![(tp, ds)]);
    }

    // insert subset tuple into index and subscribe
    // either insert new entry with empty values or insert with existing beta satisfactions
    if !index.contains_key(&key_assignments.clone()) {
        index.insert(key_assignments.clone(), vec![tuple.clone()]);
    } else {
        index
            .entry(key_assignments.clone())
            .or_default()
            .push(tuple.clone());
    }

    return satisfied;
}

// for since and until
pub(crate) fn process_alpha(
    tp: usize,
    ts: usize,
    tp_to_ts: &mut HashMap<usize, usize>,
    tuple: Vec<Arg>,
    alphas: &mut HashMap<Vec<Arg>, NaiveSatisfactionDs>,
    betas: &mut HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>>,
    index: &mut HashMap<Vec<Arg>, Vec<Vec<Arg>>>,
    interval: TimeInterval,
    counter: &mut usize,
    mode: bool,
) -> Vec<(usize, usize, Vec<Arg>)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    tp_to_ts.entry(tp).or_insert_with(|| ts);

    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    if !alphas.contains_key(&tuple.clone()) {
        // only NaiveSatisfactionDs for Beta need to be the represented mode (since/until)
        let mut ds = NaiveSatisfactionDs::empty(true);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
        *counter = counter.clone() + 1;
    } else if !alphas.entry(tuple.clone()).or_default().since_or_until {
        let mut tmp = alphas.entry(tuple.clone()).or_default();
        tmp.since_or_until = true;
        tmp.insert(tp);
    } else {
        alphas.entry(tuple.clone()).or_default().insert(tp.clone());
    }

    // also update all betas subscribed to the index entry or create an entry
    if !index.contains_key(&tuple.clone()) {
        index.insert(tuple.clone(), Vec::new());
    }

    // iterate through all subscribers
    let mut results = Vec::new();
    let mut to_remove = Vec::new();
    for ent in index.entry(tuple.clone()).or_default() {
        if let None = betas.get(ent) {
            to_remove.push(ent.clone());
        }

        let mut tmp_beta = betas.entry(ent.clone()).or_default();
        for (_, tmp) in tmp_beta {
            tmp.insert(tp.clone());

            let mut satisfied =
                compute_alpha_satisfactions(ent.clone(), tmp, &tp_to_ts, interval, tp.clone());
            results.append(&mut satisfied);
        }
    }

    for ent in to_remove {
        index.remove(&ent);
    }

    return results;
}

// for once and eventually
// pub(crate) fn process_beta_2(
//     tp: usize,
//     ts: usize,
//     tp_to_ts: &mut HashMap<usize, usize>,
//     tuple: Vec<Arg>,
//     rhs_index_location: Vec<usize>,
//     alpha: &mut NaiveSatisfactionDs,
//     betas: &mut HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>>,
//     index: &mut HashMap<Vec<Arg>, Vec<Vec<Arg>>>,
//     interval: TimeInterval,
//     counter: &mut usize,
//     mode: bool,
//     alpha_tuple: Vec<Arg>,
// ) -> Vec<(usize, usize, Vec<Arg>)> {
//     *counter = counter.clone() + 1;
//     tp_to_ts.entry(tp).or_insert_with(|| ts);
//     //println!("process beta: ");
//     // check if beta exists if yes ignore (necessary?)
//     //let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());

//     let mut ds = NaiveSatisfactionDs::init(mode, alpha.copy_satisfactions(), 0);
//     ds.slide_bound(tp);

//     // check output
//     let mut satisfied =
//         compute_beta_satisfaction(tuple.clone(), tp_to_ts.clone(), interval, tp.clone());
//     let mut sat1 =
//         compute_alpha_satisfactions(tuple.clone(), &mut ds, &mut tp_to_ts, interval, tp.clone());
//     satisfied.append(&mut sat1);

//     // insert to beta
//     if betas.contains_key(&tuple.clone()) {
//         betas.entry(tuple.clone()).or_default().push((tp, ds));
//     } else {
//         betas.insert(tuple.clone(), vec![(tp, ds)]);
//     }

//     // insert subset tuple into index and subscribe
//     // either insert new entry with empty values or insert with existing beta satisfactions
//     if !index.contains_key(&alpha_tuple) {
//         index.insert(alpha_tuple.clone(), vec![tuple.clone()]);
//     } else {
//         index
//             .entry(alpha_tuple.clone())
//             .or_default()
//             .push(tuple.clone());
//     }

//     return satisfied;
// }

// for once and eventually
// pub(crate) fn process_alpha_2(
//     tp: usize,
//     ts: usize,
//     tp_to_ts: &mut HashMap<usize, usize>,
//     alpha: &mut NaiveSatisfactionDs,
//     betas: &mut HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>>,
//     index: &mut HashMap<Vec<Arg>, Vec<Vec<Arg>>>,
//     interval: TimeInterval,
//     alpha_tuple: Vec<Arg>,
//     received_true: &mut HashSet<usize>,
// ) -> Vec<(usize, usize, Vec<Arg>)> {
//     // Assumption 1: alpha already exist
//     // Assumption 2: index already contains the entry

//     // insert alpha tuple in data structure either by create a new entry or updating an existing one
//     // also update all betas subscribed to the index entry or create an entry
//     tp_to_ts.entry(tp).or_insert_with(|| ts);

//     // new version only maintains a single alpha satisfaction ds, holding all received full tables
//     // prevent duplicates entries
//     alpha.insert(tp.clone());

//     // index will have entry already
//     // also update all betas subscribed to the index entry or create an entry
//     /*if !index.contains_key(&alpha_tuple) {
//         index.insert(alpha_tuple.clone(), Vec::new());
//     }*/
//     // iterate through all subscribers
//     let mut results = Vec::new();
//     let mut to_remove = Vec::new();

//     for ent in index.entry(alpha_tuple.clone()).or_default() {
//         if let None = betas.get(ent) {
//             to_remove.push(ent.clone());
//         }
//         for (_, tmp) in betas.entry(ent.clone()).or_default() {
//             tmp.insert(tp.clone());
//             let mut satisfied = compute_alpha_satisfactions(
//                 ent.clone(),
//                 tmp,
//                 tp_to_ts.clone(),
//                 interval,
//                 tp.clone(),
//             );
//             results.append(&mut satisfied);
//         }
//     }

//     received_true.insert(tp.clone());

//     for ent in to_remove {
//         index.remove(&ent);
//     }

//     return results;
// }

pub(crate) fn compute_ts_diff(current_tp: usize, tp_to_ts: &HashMap<usize, usize>) -> TS {
    if current_tp == 0 {
        return TS::flag(1);
    }
    if let Some(current_ts) = tp_to_ts.get(&current_tp) {
        let previous_tp = current_tp - 1;
        if let Some(previous_ts) = tp_to_ts.get(&previous_tp) {
            let ts_diff = current_ts - previous_ts;
            return TS::new(ts_diff);
        }
    }
    panic!("Computing timestamp difference with not enough information.")
}

pub(crate) fn clear_stash_for_tp(
    tp: usize,
    stash: &mut HashMap<usize, HashMap<TS, Vec<Vec<Arg>>>>,
) -> HashMap<TS, Vec<Vec<Arg>>> {
    stash.remove(&tp).unwrap_or(HashMap::new())
}

pub(crate) fn insert_data_in_stash(
    data: &mut Content<Vec<Arg>>,
    tp: usize,
    ts_diff: TS,
    stash: &mut HashMap<usize, HashMap<TS, Vec<Vec<Arg>>>>,
) {
    stash
        .entry(tp)
        .or_insert_with(HashMap::new)
        .entry(ts_diff)
        .or_insert_with(Vec::new)
        .append(&mut Vec::from_iter(data.iter().cloned()));
}

pub(crate) fn get_data_for_ts_diff(
    ts_diff: TS,
    mut tp_stash: HashMap<TS, Vec<Vec<Arg>>>,
) -> Vec<Vec<Arg>> {
    tp_stash
        .remove(&ts_diff)
        .unwrap_or(tp_stash.remove(&TS::infinity()).unwrap_or(Vec::new()))
}

pub(crate) fn get_wanted_indices(
    all: &Vec<String>,
    unwanted: &Vec<String>,
) -> (Vec<usize>, Vec<String>) {
    let mut indices = vec![];

    all.iter().enumerate().for_each(|(i, x)| {
        if !unwanted.contains(x) {
            indices.push(i);
        }
    });

    let mut attrs = all.clone();
    attrs.retain(|x| !unwanted.contains(&x));

    (indices, attrs)
}

pub(crate) fn get_wanted_values(tuple: Vec<Arg>, indices: &Vec<usize>) -> Vec<Arg> {
    let mut wanted_values = Vec::new();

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
        .for_each(|(i, var_name)| {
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
        non_keys_lhs.swap_remove(key);
    }

    for key in rhs_key_indices.clone() {
        non_keys_rhs.swap_remove(key);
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

pub fn split_keys_values(vec: Vec<Arg>, key_indices: Vec<usize>) -> Vec<Arg> {
    let mut keys = vec![];

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

pub fn split_keys<T: Clone>(vec: Vec<T>, key_indices: &Vec<usize>) -> (Vec<T>, Vec<T>) {
    let mut keys = vec![];
    let mut non_keys = vec![];

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });
    vec.into_iter().enumerate().for_each(|(i, elem)| {
        if !key_indices.contains(&i) {
            non_keys.push(elem);
        }
    });

    (keys, non_keys)
}

pub(crate) fn save_keyed_tuple(
    key: &Vec<Arg>,
    non_key: &Vec<Arg>,
    time: Product<RootTimestamp, usize>,
    stash: &mut HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>,
) {
    stash
        .entry(tp(time))
        .or_insert_with(HashMap::new)
        .entry(key.clone())
        .or_insert_with(Vec::new)
        .push(non_key.clone());
}

pub(crate) fn save_tuple(
    tuple: Vec<Arg>,
    time: Product<RootTimestamp, usize>,
    stash: &mut HashMap<usize, HashSet<Vec<Arg>>>,
) {
    stash
        .entry(tp(time))
        .or_insert_with(HashSet::new)
        .insert(tuple);
}

fn join_with_other(
    key: Vec<Arg>,
    non_key: Vec<Arg>,
    time: Product<RootTimestamp, usize>,
    stash: &HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>,
    is_lhs: bool,
) -> Vec<Vec<Arg>> {
    let mut joined_tuples = Vec::new();
    if let Some(ohs_timed_data) = stash.get(&tp(time)) {
        if let Some(ohs_non_keys) = ohs_timed_data.get(&key) {
            ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                let joined_tuple = join_matching_tuples(&key, &non_key, &ohs_non_key, is_lhs);
                // restore order

                joined_tuples.push(joined_tuple)
            });
        }
    }
    joined_tuples
}

pub(crate) fn tp(time: Product<RootTimestamp, usize>) -> usize {
    time.inner.clone()
}

pub(crate) fn reorder_attributes(tuple: Vec<Arg>, indices: &Vec<usize>) -> Vec<Arg> {
    split_keys(tuple, indices).0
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
    println!("");

    return vec_new_tup;
}

pub(crate) fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = vec![];
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });
    indices
}

pub(crate) fn var_equals_val(tuple: &Vec<Arg>, val: &Arg, indices: &Vec<usize>) -> bool {
    let mut all_equal = true;
    indices.iter().for_each(|i| {
        if let Some(value) = tuple.get(*i) {
            if value != val {
                all_equal = false;
            }
        }
    });
    all_equal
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

