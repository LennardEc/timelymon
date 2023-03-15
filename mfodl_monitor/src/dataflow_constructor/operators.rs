use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::fs::File;
use std::io::Write;
use std::iter::FromIterator;
use abomonation::Abomonation;
//use rustyline::CompletionType::List;
use timely::dataflow::{Stream, Scope};
use timely::dataflow::operators::{CapabilityRef, Operator};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::{Map, Filter as timely};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::Notificator;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::generic::FrontieredInputHandle;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::Content;
use timely::dataflow::channels::pact::Pipeline;

use timeunits::{TimeInterval, TS};
use constants::calculate_hash;
use parser::formula_syntax_tree::{Arg, build_false};
use dataflow_constructor::dataflow_constructor::Record;
use dataflow_constructor::SatisfactionDs::{SatisfactionDs, NaiveSatisfactionDs, Intervals};
use TP;

// We need to use Record instead of D, because we need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Operators<G: Scope<Timestamp=Product<RootTimestamp, usize>>> {
    fn join(&self,
            visitor: &mut usize,
            rhs_stream: &Stream<G, (usize, Record)>,
            lhs_attrs: &Vec<String>,
            rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn union(&self,
             visitor: &mut usize,
             rhs_stream: &Stream<G, (usize, Record)>,
             lhs_attrs: &Vec<String>,
             rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn anti_join(&self,
                 visitor: &mut usize,
                 rhs_stream: &Stream<G, (usize, Record)>,
                 lhs_attrs: &Vec<String>,
                 rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn projection(&self,
                  visitor: &mut usize,
                  attrs: &Vec<String>,
                  wanted_attrs: &Vec<String>)
                  -> (Vec<String>, Stream<G, (usize, Record)>);

    fn since(&self,
             visitor: &mut usize,
             rhs_stream: &Stream<G, (usize, Record)>,
             lhs_attrs: &Vec<String>,
             rhs_attrs: &Vec<String>,
             interval : TimeInterval)
             -> (Vec<String>, Stream<G, (usize, Record)>);

    fn until(&self,
             visitor: &mut usize,
             rhs_stream: &Stream<G, (usize, Record)>,
             lhs_attrs: &Vec<String>,
             rhs_attrs: &Vec<String>,
             interval : TimeInterval)
             -> (Vec<String>, Stream<G, (usize, Record)>);

    fn filter(&self,
              visitor: &mut usize,
              attrs: Vec<String>,
              var: String,
              val: Arg) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn neg_filter(&self,
                  visitor: &mut usize,
                  attrs: Vec<String>,
                  var: String,
                  val: Arg) -> (Vec<String>, Stream<G, (usize, Record)>);

    fn re_order(&self,
                visitor: &mut usize,
                attrs: Vec<String>,
                max_epoch: usize,
                reorder_fn: fn(Vec<usize>) -> Vec<usize> ) -> (Vec<String>, Stream<G, (usize, Record)>);
}

impl<G: Scope<Timestamp=Product<RootTimestamp, usize>>> Operators<G> for Stream<G, (usize, Record)> {
    fn join(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>) {

        *visitor = visitor.clone()+1;
        // keys to join on
        let (new_attrs, lhs_key_indices, rhs_key_indices)
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts  = HashMap::new();

        // Key distribution for internal partition
        let lhs_pact = key_exchange1!(lhs_key_indices);
        let rhs_pact = key_exchange1!(rhs_key_indices);

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                                               "Join", None, move |lhs_input, rhs_input, output, notificator| {

                lhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, tuple)| {
                        let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                        save_keyed_tuple(&key, &non_key, *time, &mut lhs_stash);
                        tp_to_ts.entry(time_point).or_insert_with(|| ts);
                        let joined_tuples = join_with_other(key, non_key, *time, &rhs_stash);
                        joined_tuples.into_iter().for_each(|t| output.session(&time).give((ts, t)));
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, tuple)| {
                        let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                        save_keyed_tuple(&key, &non_key, *time, &mut rhs_stash);
                        tp_to_ts.entry(time_point).or_insert_with(|| ts);
                        let joined_tuples = join_with_other(key, non_key, *time, &lhs_stash);
                        joined_tuples.into_iter().for_each(|t| output.session(&time).give((ts, t)));
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);

                    lhs_stash.remove(&timepoint);
                    rhs_stash.remove(&timepoint);
                }
            });

        (new_attrs, output_stream)
    }

    fn union(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone()+1;
        let (new_attr_order, lhs_key_indices, rhs_key_indices)
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut acc_data = HashMap::new();

        let lhs_pact = key_exchange1!(lhs_key_indices);
        let rhs_pact = key_exchange1!(rhs_key_indices);

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                                               "Union", None, move |lhs_input, rhs_input, output, notificator| {

                vec![(lhs_input, &lhs_key_indices), (rhs_input, &rhs_key_indices)]
                    .into_iter().for_each(|(input, key_indices)| {

                    input.for_each(|time, data| {
                        data.drain(..).for_each(|(ts, tuple)| {
                            let ordered_tuple = reorder_attributes(tuple, key_indices);
                            let entry = acc_data.entry(tp(*time)).or_insert_with(HashSet::new);

                            // Output data only if it is new.
                            if !entry.contains(&ordered_tuple) {
                                output.session(&time).give((ts, ordered_tuple.clone()));
                                entry.insert(ordered_tuple);
                            }
                        });

                        notificator.notify_at(time.delayed(&time.time()));
                    });
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);
                    acc_data.remove(&timepoint);
                }
            });

        (new_attr_order.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone()+1;
        let (new_var_order, lhs_key_indices, rhs_key_indices)
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let lhs_pact = key_exchange1!(lhs_key_indices);
        let rhs_pact = key_exchange1!(rhs_key_indices);

        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut tp_to_ts  = HashMap::new();

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                                               "Anti Join", None, move |lhs_input, rhs_input,
                                                                        output, notificator| {

                lhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, tuple)| {
                        let ordered_tuple = reorder_attributes(tuple, &lhs_key_indices);
                        tp_to_ts.entry(time_point).or_insert_with(|| ts);
                        save_tuple(ordered_tuple, *time, &mut lhs_stash);
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    let time_point = time.inner.clone();
                    data.drain(..).for_each(|(ts, tuple)| {
                        let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
                        tp_to_ts.entry(time_point).or_insert_with(|| ts);
                        save_tuple(ordered_tuple, *time, &mut rhs_stash);
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);

                    let lhs = lhs_stash.remove(&timepoint).unwrap_or(HashSet::new());
                    let rhs = rhs_stash.remove(&timepoint).unwrap_or(HashSet::new());

                    let ts = tp_to_ts.entry(timepoint).or_default();

                    lhs.difference(&rhs).for_each(|t| output.session(&cap.0).give((*ts, t.clone())));
                }
            });

        (new_var_order.clone(), output_stream)
    }

    fn projection(&self, visitor: &mut usize, attrs: &Vec<String>, unwanted_vars: &Vec<String>) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone()+1;
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);

        let stream = self.map(move |(ts, tuple)| (ts, get_wanted_values(tuple, &indices)));

        (new_attrs, stream)
    }


    fn since(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, (usize, Record)>) {
        // update visitor
        *visitor = visitor.clone()+1;


        let (_, lhs_key_indices, rhs_key_indices) = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // TODO decide on method maybe just all keys for each side?
        // P(2) and Q(2, 100) might not be hashed to the same
        // key exchanges
        let lhs_pact = key_exchange1!(lhs_key_indices);
        let rhs_pact = key_exchange1!(rhs_key_indices);

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let mut tp_to_cap : HashMap<usize, Capability<Product<RootTimestamp, usize>>> = HashMap::new();

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                                               "Since", None, move |lhs_input, rhs_input,
                                                                    output, notificator| {

                lhs_input.for_each(|time, data| {
                    let tp = time.inner.clone();
                    let cap = time.retain();
                    tp_to_cap.entry(tp.clone()).or_insert_with(|| cap.clone());
                    data.drain(..).for_each(|(ts, tuple)| {
                        for (tp_tmp, ts_tmp, sat) in process_alpha(tp, ts, &mut time_table,
                                                                   tuple.clone(), &mut alphas, &mut betas, &mut index, interval, true) {
                            for (key, val) in tp_to_cap.iter() {
                                if key == &tp_tmp {
                                    output.session(&val).give((ts_tmp, sat));
                                    break
                                }
                            }
                        }
                    });

                    notificator.notify_at(cap);
                });

                rhs_input.for_each(|time, data| {
                    let tp = tp(*time);
                    let cap = time.retain();
                    tp_to_cap.entry(tp.clone()).or_insert_with(|| cap.clone());
                    data.drain(..).for_each(|(ts, tuple)| {
                        for (tp_tmp, ts_tmp, sat) in process_beta(tp, ts, &mut time_table,
                                                                  tuple.clone(), rhs_index_location.clone(),
                                                                  &mut alphas, &mut betas, &mut index, interval, true) {
                            for (key, val) in tp_to_cap.clone() {
                                if key == tp_tmp {
                                    output.session(&val).give((ts_tmp, sat));
                                    break
                                }
                            }
                        }
                    });
                    notificator.notify_at(cap);
                });

                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);
                    //println!("cap at tp: {}", timepoint);

                    if timepoint == 5 {
                        tp_to_cap.clear();
                    }
                }
            });

        (rhs_attrs.clone(), output_stream)
    }


    fn until(&self, visitor: &mut usize, rhs_stream: &Stream<G, (usize, Record)>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone()+1;
        let (_, lhs_key_indices, rhs_key_indices) = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // key exchanges
        let lhs_pact = key_exchange1!(lhs_key_indices);
        let rhs_pact = key_exchange1!(rhs_key_indices);

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        /*
        1. lhs input processing
        2. rhs input processing
        3. sending data
        4. check capabilities and clean up (notificator)
         */


        let output_stream = self.binary_frontier(
            &rhs_stream,
            lhs_pact,
            rhs_pact,
            "Until",
            |_capability, _info| {

                // store satisfactions Vec<(tp, ts, record)
                let mut stash = Vec::new();
                let mut tp_to_cap : HashMap<Capability<Product<RootTimestamp, usize>>, usize> = HashMap::new();

                move |lhs_input, rhs_input, output| {
                    // hold on to edge changes until it is time.
                    lhs_input.for_each(|time, data| {
                        let tp = time.inner.clone();
                        let test = time.time().clone();
                        tp_to_cap.entry(time.retain()).or_insert_with(|| tp.clone());
                        data.drain(..).for_each(|(ts, tuple)| {
                            for res in process_alpha(tp, ts, &mut time_table, tuple.clone(), &mut alphas, &mut betas, &mut index, interval, false) {
                                stash.push(res);
                            }
                        });
                    });

                    rhs_input.for_each(|time, data| {
                        let tp = tp(*time);
                        tp_to_cap.entry(time.retain()).or_insert_with(|| tp.clone());
                        data.drain(..).for_each(|(ts, tuple)| {
                            for res in process_beta(tp, ts, &mut time_table, tuple.clone(), rhs_index_location.clone(), &mut alphas, &mut betas, &mut index, interval, false) {
                                stash.push(res);
                            }
                        });
                    });


                    //let frontiers = &[input1.frontier(), input2.frontier()];
                    let mut to_remove = Vec::new();
                    for (tmp_tp, tmp_ts, sat) in stash.drain(..) {
                        println!("entered {}", tp_to_cap.len());
                        println!("Result TP {}\n  TS {}: {} {}", tmp_tp, tmp_ts, sat[0], sat[1]);
                        for (key_time, tp) in &tp_to_cap {
                            println!("TP in tp_to_cap {}", tp.clone());
                            if *tp == tmp_tp {
                                output.session(key_time).give((tmp_ts.clone(), sat.clone()));
                                to_remove.push(tp.clone());
                                break
                            }
                        }
                    }

                    tp_to_cap.retain(|k, v| !to_remove.contains(v));
                }
            }
        );


        /*let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                                               "Until", None, move |lhs_input, rhs_input,
                                                                    output, notificator| {
                /*
                Retain time
                Compute satisfactions
                Output in notifier
                Or some other logic
                 */

                lhs_input.for_each(|time, data| {
                    let tp = time.inner.clone();
                    let cap = time.retain();
                    notificator.notify_at(cap.clone());
                    tp_to_cap.entry(tp.clone()).or_insert_with(|| cap);
                    data.drain(..).for_each(|(ts, tuple)| {
                        for (tp_tmp, ts_tmp, sat) in process_alpha(tp, ts, &mut time_table,
                                                                   tuple.clone(), &mut alphas, &mut betas, &mut index, interval, false) {
                            /*for (k, v) in tp_to_cap.clone() {
                                print!("In LHS (key: {} ->  val: {})\n  ", k, v.inner.clone());
                            }
                            println!("@{} (timepoint {}): ({}, {})" , ts_tmp, tp_tmp, sat[0], sat[1]);*/
                            /*for (key, val) in tp_to_cap.clone() {
                                if key == tp_tmp {
                                    output.session(&val).give((ts_tmp, sat));
                                    break
                                }
                            }*/
                        }
                    });
                });

                rhs_input.for_each(|time, data| {
                    let tp = tp(*time);
                    let cap = time.retain();
                    notificator.notify_at(cap.clone());
                    tp_to_cap.entry(tp.clone()).or_insert_with(|| cap);
                    data.drain(..).for_each(|(ts, tuple)| {
                        for (tp_tmp, ts_tmp, sat) in process_beta(tp, ts, &mut time_table,
                                                                  tuple.clone(), rhs_index_location.clone(),
                                                                  &mut alphas, &mut betas, &mut index, interval, false) {
                            /*for (k, v) in tp_to_cap.clone() {
                                print!("In RHS (key: {} ->  val: {})\n  ", k, v.inner.clone());
                            }*/
                            println!("@{} (timepoint {}): ({}, {})" , ts_tmp, tp_tmp, sat[0], sat[1]);
                            /*for (key, val) in &tp_to_cap {
                                if *key == tp_tmp {
                                    print!("        in the loop\n");
                                    output.session(&val).give((ts_tmp, sat));
                                    break
                                }
                            }*/
                        }
                    });
                });

                println!("Invoked  {}", hanky);
                hanky += 1;


                while let Some(cap) = notificator.next() {
                    let timepoint = tp(*cap.0);
                    println!("cap at tp: {}", timepoint);

                    for (k, v) in tp_to_cap.clone() {
                        print!("(key: {} ->  val: {})\n  ", k, v.inner.clone());
                    }

                    tp_to_cap.clear();
                    if timepoint == 5 {
                        println!("entered break_point");

                    }
                }
            });*/

        (rhs_attrs.clone(), output_stream)
    }

    fn filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, Stream<G, (usize,Record)>){
        *visitor = visitor.clone()+1;

        let indices = get_var_indices(&attrs, var);

        let output = timely::filter(self, move |(ts, tuple)| {
            var_equals_val(tuple, &val, &indices)
        });

        (attrs, output)
    }

    fn neg_filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, Stream<G, (usize, Record)>){
        *visitor = visitor.clone()+1;

        let indices = get_var_indices(&attrs, var);

        let output = timely::filter(self, move |(ts, tuple)| {
            !var_equals_val(tuple, &val, &indices)
        });

        (attrs, output)
    }

    // artifact
    fn re_order(&self, visitor: &mut usize, attrs: Vec<String>, max_epoch: usize, reorder_fn: fn(Vec<usize>) -> Vec<usize>) -> (Vec<String>, Stream<G, (usize, Record)>) {
        *visitor = visitor.clone()+1;

        let output = self.unary_frontier(Pipeline, "Re-order", |_cap, info | {
            let mut queues = Vec::new();

            move |input, output| {
                while let Some((time, data)) = input.next() {
                    let outer = time.outer.clone();
                    for (ts, d) in data.drain(..) {
                        println!("Input: {}", ts.clone());
                        let test = Product::new(outer.clone(), ts.clone());
                        queues.push((time.delayed(&test), (ts, d)));
                    }
                }

                if let Some((mut tp, mut data)) = queues.pop() {
                    println!("Output: {}", tp.inner.clone());
                    output.session(&tp).give(data);
                }
            }});

        (attrs, output)
    }
}



fn compute_beta_satisfaction(beta_record: Record, mut time_table: HashMap<usize, usize>, time_interval: TimeInterval, current_tp: usize) -> Vec<(usize, usize, Record)> {
    let start_is_zero = match time_interval.get_start() {
        None => false,
        Some(x) => (x == 0)
    };
    return if start_is_zero {
        let ts = time_table.entry(current_tp).or_default();
        vec![(current_tp, ts.clone(), beta_record.clone())]
    } else {
        vec![]
    }
}


fn compute_alpha_satisfactions(beta_record: Record, mut beta_ds: &mut NaiveSatisfactionDs, mut time_table: HashMap<usize, usize>, time_interval: TimeInterval, current_tp: usize) -> Vec<(usize, usize, Record)> {
    // empty or vector with two elements
    let vals = beta_ds.output();


    // pattern match if empty no new satisfactions
    if vals.is_empty() {
        //println!("entered empty");
        return vec![];
    }

    /*if beta_ds.since_or_until {
        //println!("Vals: {} {}", vals[0], vals[1]);
        //println!("current tp: {}", current_tp);
        mem = mem_since;
    }*/

    // interval computation for a timestamp
    // get lower bound for ts given interval
    // get higher bound fot ts given interval
    // check if lower bound of beta is equal or bigger than lower bound interval
    // check if highest ts is equal or bigger than upper bound interval

    let lowest_satisfied_tp = beta_ds.get_bound();
    return if vals[0] == vals[1] {
        //println!("entered single value");
        // returned single value
        //let highest_beta_ts = *time_table.entry(vals[0]).or_default();

        if beta_ds.since_or_until {
            if mem_since(lowest_satisfied_tp as usize, vals[0], time_interval, time_table.clone()) {
                let ts = time_table.entry(vals[0]).or_default();
                vec![(vals[0], ts.clone(), beta_record.clone())]
            } else {
                vec![]
            }
        }else {
            if mem_until(lowest_satisfied_tp as usize, vals[0], time_interval, time_table.clone()) {
                let ts = time_table.entry(vals[0]).or_default();
                vec![(vals[0], ts.clone(), beta_record.clone())]
            } else {
                vec![]
            }
        }
    } else {
        //println!("entered interval");
        let mut new_res = Vec::new();
        // returned interval
        for i in vals[0]..vals[1] + 1 {
            let ts = time_table.entry(i).or_default().clone();
            if beta_ds.since_or_until {
                if mem_since(lowest_satisfied_tp as usize, i, time_interval, time_table.clone()) {
                    new_res.push((i, ts.clone(), beta_record.clone()));
                }
            }else {
                if mem_until(lowest_satisfied_tp as usize, i, time_interval, time_table.clone()) {
                    new_res.push((i, ts.clone(), beta_record.clone()));
                }
            }
        }
        //println!("Length result {}", new_res.len());
        new_res
    }
}


fn mem_until(lowest_satisfied_tp: usize, highest_satisfied_tp: usize, time_interval: TimeInterval, mut tp_to_ts: HashMap<usize, usize>) -> bool {
    let beta_ts = *tp_to_ts.entry(lowest_satisfied_tp).or_default();
    let alpha_ts = *tp_to_ts.entry(highest_satisfied_tp).or_default();
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b= 0;

    match time_interval.get_start() {
        None => is_left_infinite = true,
        //Some(x) => if highest_satisfied_ts < x {left_bound = 0} else { left_bound = x}
        Some(x) => a = x
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        //Some(x) => if highest_satisfied_ts < x {right_bound = 0} else { right_bound = x}
        Some(x) => b = x
    }

    return if !is_right_infinite && !is_left_infinite {
        // [a, b] interval
        alpha_ts + a <= beta_ts && alpha_ts + b >= beta_ts
    } else if is_right_infinite {
        // [a, inf) interval
        alpha_ts + a <= beta_ts
    } else {
        // (inf, x)/] legal for since?
        false
    }
}

fn mem_since(lowest_satisfied_tp: usize, highest_satisfied_tp: usize, time_interval: TimeInterval, mut tp_to_ts: HashMap<usize, usize>) -> bool {
    let beta_ts = *tp_to_ts.entry(lowest_satisfied_tp).or_default();
    let alpha_ts = *tp_to_ts.entry(highest_satisfied_tp).or_default();
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b= 0;

    match time_interval.get_start() {
        None => is_left_infinite = true,
        //Some(x) => if highest_satisfied_ts < x {left_bound = 0} else { left_bound = x}
        Some(x) => a = x
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        //Some(x) => if highest_satisfied_ts < x {right_bound = 0} else { right_bound = x}
        Some(x) => b = x
    }

    return if !is_right_infinite && !is_left_infinite {
        // [a, b] interval
        beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
        //lowest_satisfied_ts <= left_bound && right_bound <= highest_satisfied_ts
    } else if is_right_infinite {
        // [a, inf) interval
        // check if zero time point was received
        // let tau_0 = *tp_to_ts.entry(0).or_default();

        if a > alpha_ts {
            false
        }else {
            // tau_0 <= alpha_ts && beta_ts <= alpha_ts - a
            beta_ts <= alpha_ts - a
        }
        //lowest_satisfied_ts <= tau_0 && right_bound <= highest_satisfied_ts
    } else {
        // (inf, x)/] legal for since?
        false
    }
}

fn process_beta(tp : usize, ts : usize, tp_to_ts: &mut HashMap<usize, usize>,
                tuple: Record, rhs_index_location : Vec<usize>,  alphas : &mut HashMap<Record, NaiveSatisfactionDs>,
                betas: &mut HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>>,  index: &mut HashMap<Record, Vec<Record>>, interval : TimeInterval, mode : bool) -> Vec<(usize, usize, Record)> {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    // check if beta exists if yes ignore (necessary?)
    let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());

    // get alpha satisfactions for this beta
    let prev_alphas = alphas.entry(key_assignments.clone()).or_default().copy_satisfactions();
    let mut ds = NaiveSatisfactionDs::init(mode,prev_alphas, 0);
    ds.slide_bound(tp);

    // todo build in switch
    let mut satisfied = compute_beta_satisfaction(tuple.clone(), tp_to_ts.clone(), interval, tp.clone());

    // todo build in switch
    // check output
    let mut sat1 = compute_alpha_satisfactions(tuple.clone(), &mut ds,
                                               tp_to_ts.clone(), interval, tp.clone());

    satisfied.append(&mut sat1);

    // insert to beta
    if betas.contains_key(&tuple.clone()) {
        betas.entry(tuple.clone()).or_default().push((tp, ds));
    }else {
        betas.insert(tuple.clone(),vec![(tp, ds)]);
    }

    // insert subset tuple into index and subscribe
    // either insert new entry with empty values or insert with existing beta satisfactions
    if !index.contains_key(&key_assignments.clone()) {
        index.insert(key_assignments.clone(), vec![tuple.clone()]);
    }else {
        index.entry(key_assignments.clone()).or_default().push(tuple.clone());
    }

    //index.entry(key_assignments.clone()).or_insert_with(Vec::new).push(tuple.clone());
    return satisfied
}


fn process_alpha(tp : usize, ts : usize, tp_to_ts: &mut HashMap<usize, usize>,
                 tuple: Record, alphas : &mut HashMap<Record, NaiveSatisfactionDs>,
                 betas: &mut HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>>, index: &mut HashMap<Record, Vec<Record>>,
                 interval : TimeInterval, mode : bool) -> Vec<(usize, usize, Record)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    tp_to_ts.entry(tp).or_insert_with(|| ts);

    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    if !alphas.contains_key(&tuple.clone()) {
        let mut ds = NaiveSatisfactionDs::empty(mode);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
    }else {
        alphas.entry(tuple.clone()).or_default().insert(tp);
        //ds.insert(tp);
    }

    // also update all betas subscribed to the index entry or create an entry
    if !index.contains_key(&tuple.clone()) {
        index.insert(tuple.clone(), Vec::new());
    }

    // iterate through all subscribers
    let mut results = Vec::new();
    for ent in index.entry(tuple.clone()).or_default() {
        let mut tmp_beta = betas.entry(ent.clone()).or_default();
        for (_, tmp) in tmp_beta {
            tmp.insert(tp);

            // todo build in switch
            let mut satisfied = compute_alpha_satisfactions(ent.clone(), tmp,
                                                            tp_to_ts.clone(), interval, tp.clone());
            results.append(&mut satisfied);
        }
    }
    return results
}



fn compute_ts_diff(current_tp: usize, tp_to_ts: &HashMap<usize, usize>) -> TS {
    if current_tp == 0 {return TS::flag(1);}

    if let Some(current_ts) = tp_to_ts.get(&current_tp) {
        let previous_tp = current_tp - 1;

        if let Some(previous_ts) = tp_to_ts.get(&previous_tp) {
            let ts_diff = current_ts - previous_ts;
            return TS::new(ts_diff);
        }
    }

    panic!("Computing timestamp difference with not enough information.")
}

fn clear_stash_for_tp(tp: usize, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) -> HashMap<TS, Vec<Record>> {
    stash.remove(&tp).unwrap_or(HashMap::new())
}

fn insert_data_in_stash(data: &mut Content<Record>, tp: usize, ts_diff: TS, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) {
    stash.entry(tp).or_insert_with(HashMap::new)
        .entry(ts_diff).or_insert_with(Vec::new)
        .append(&mut Vec::from_iter(data.iter().cloned()));
}

fn get_data_for_ts_diff(ts_diff: TS, mut tp_stash: HashMap<TS, Vec<Record>>) -> Vec<Record>{
    tp_stash.remove(&ts_diff)
        .unwrap_or(tp_stash.remove(&TS::infinity())
            .unwrap_or(Vec::new()))
}

fn get_wanted_indices(all: &Vec<String>, unwanted: &Vec<String>) -> (Vec<usize>, Vec<String>) {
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

fn get_wanted_values(tuple: Record, indices: &Vec<usize>) -> Record {
    let mut wanted_values = Vec::new();

    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    wanted_values
}

fn join_matching_tuples<D: Eq+Clone>(keys: &Vec<D>, non_keys1: &Vec<D>, non_keys2: &Vec<D>) -> Vec<D> {
    let mut res: Vec<D> = (*keys).clone();
    res.append(&mut non_keys1.clone());
    res.append(&mut non_keys2.clone());
    res
}

pub fn split_keys_values(vec: Record, key_indices: Vec<usize>) -> Vec<Arg> {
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

// get the common variables and the location of the common variables in fst
pub fn get_common_variables(lhs: Vec<String>, rhs: Vec<String>) -> (Vec<String>, Vec<usize>) {
    let mut common = Vec::new();
    let mut index = Vec::new();

    lhs.clone().into_iter().enumerate().for_each(|(i, var_name)| {
        rhs.clone().into_iter().enumerate().for_each(|(j, var_name2)| {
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
pub fn find_common_bound_variables(fst: Vec<String>, snd: Vec<String>) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone().into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter()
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

fn transfer_non_key_attrs_to(attrs: &mut Vec<String>, vec: Vec<String>, key_indices: &Vec<usize>) {
    let (_keys, mut non_keys) = split_keys(vec, key_indices);
    attrs.append(&mut non_keys);
}

fn save_keyed_tuple(key: &Record, non_key: &Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashMap<Record, Vec<Record>>>) {
    stash.entry(tp(time)).or_insert_with(HashMap::new)
        .entry(key.clone()).or_insert_with(Vec::new)
        .push(non_key.clone());
}

fn save_tuple(tuple: Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashSet<Record>>) {
    stash.entry(tp(time)).or_insert_with(HashSet::new)
        .insert(tuple);
}

fn join_with_other(key: Record, non_key: Record, time: Product<RootTimestamp, usize>, stash: &HashMap<usize, HashMap<Record, Vec<Record>>>) -> Vec<Record> {
    let mut joined_tuples = Vec::new();
    if let Some(ohs_timed_data) = stash.get(&tp(time)) {
        if let Some(ohs_non_keys) = ohs_timed_data.get(&key) {
            ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                let joined_tuple = join_matching_tuples(&key,
                                                        &non_key,
                                                        &ohs_non_key);
                joined_tuples.push(joined_tuple)
            });
        }
    }
    joined_tuples
}


fn tp(time: Product<RootTimestamp, usize>) -> usize {
    time.inner.clone()
}

fn reorder_attributes(tuple: Record, indices: &Vec<usize>) -> Record {
    split_keys(tuple, indices).0
}

fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = vec![];
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });
    indices
}

fn var_equals_val(tuple: &Record, val: &Arg, indices: &Vec<usize>) -> bool {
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

fn print_vec(vec1 : Vec<Intervals>) {
    print!("[");
    for v in vec1.iter() {
        print!("{} ", v);
    }
    println!("]")
}

fn print_rec(rec: Record) {
    print!("Rec [ ");
    for r in rec.clone() {
        print!("{} ", r);
    }
    print!("]");
}

#[cfg(test)]
mod test {
    use super::*;
    use std;
    use std::cmp::max;
    use std::collections::HashMap;
    use std::hash::Hash;
    use std::vec;
    use timely;
    use timely::dataflow::operators::{Inspect, Probe, UnorderedInput};
    use timely::dataflow::operators::Input;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::channels::pact::Pipeline;
    use timely::dataflow::{InputHandle, ProbeHandle};
    use dataflow_constructor::SatisfactionDs::Intervals;
    use dataflow_constructor::SatisfactionDs::Intervals::{Interval, Literal};
    use parser::formula_syntax_tree::Arg;

    const NUM_WORKERS: usize = 1;


    #[test]
    fn reorder() {
        //alphas
        let data_lhs = vec![
            vec![(0, vec![1])],
            vec![(1, vec![1])],
            vec![(2, vec![1])],
            vec![(3, vec![1])],
            vec![(4, vec![1])],
            vec![],
        ];

        // betas
        let data_rhs = vec![
            vec![],
            vec![],
            vec![],
            vec![],
            vec![],
            vec![(5, vec![1, 10])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10])]),
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5), (6)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(3), TS::INFINITY);

        fn new_order(x : Vec<usize>) -> Vec<usize> {
            let mut tmp = x.clone();
            tmp.reverse();
            tmp
        }

        test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), new_order, time_interval.clone());

    }

    fn interval_eq(int1 : Intervals, int2 : Intervals) -> bool {
        let res = match int1 {
            Literal(a) => match int2 {
                Literal(a_) => a == a_,
                Interval(_, _) => false
            },
            Interval(a, b) => match int2 {
                Literal(_) => false,
                Interval(a_, b_) => a == a_ && b == b_
            }
        };

        return res;
    }

    fn interval_vec_eq(vec1 : Vec<Intervals>, vec2 : Vec<Intervals>) -> bool {
        let l1 = vec1.len();
        let l2 = vec2.len();

        if l1 != l2 { return false };

        for i in 0..l1 {
            if !interval_eq(vec1[i].clone(), vec2[i].clone()) {
                return false
            }
        }

        return true;
    }

    #[test]
    fn process_alpha_test() {
        // alphas before beta

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::INFINITY);

        let mut res_1_1 = Vec::new();
        let mut res_1_3 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];
        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(1, time_table.len());
        assert_eq!(1, *time_table.entry(1).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));

        // index test
        assert_eq!(1, index.len());
        assert!(index.contains_key(&*rec_a_1));
        let rec_hash_test = vec![Arg::Int(1)];
        assert!(index.contains_key(&*rec_hash_test));

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(2, time_table.len());
        assert_eq!(2, *time_table.entry(2).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));

        // index test
        assert_eq!(1, index.len());
        assert!(index.contains_key(&*rec_a_1));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(3, time_table.len());
        assert_eq!(3, *time_table.entry(3).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));

        let res = process_alpha(5, 5, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(4, time_table.len());
        assert_eq!(5, *time_table.entry(5).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3), Literal(5)], ds.copy_satisfactions()));

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(3)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_3.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let alpha_to_beta = index.entry(rec_a_1.clone()).or_default();
        assert!(record_eq(alpha_to_beta[0].clone(), vec![Arg::Int(1), Arg::Int(1)]));
        assert!(record_eq(alpha_to_beta[1].clone(), vec![Arg::Int(1), Arg::Int(3)]));

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        res_1_1.push(res[0].clone());
        res_1_1.push(res[1].clone());
        res_1_3.push(res[2].clone());
        res_1_3.push(res[3].clone());
        // no beta -> no output
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        assert_eq!(6, time_table.len());
        assert_eq!(4, *time_table.entry(4).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 5)], ds.copy_satisfactions()));

        let expected_1_1 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(1)]), (1, 1, vec![Arg::Int(1), Arg::Int(1)]), (2, 2, vec![Arg::Int(1), Arg::Int(1)]), (3, 3, vec![Arg::Int(1), Arg::Int(1)]),
                                (4, 4, vec![Arg::Int(1), Arg::Int(1)]), (5, 5, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_3 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(3)]), (1, 1, vec![Arg::Int(1), Arg::Int(3)]), (2, 2, vec![Arg::Int(1), Arg::Int(3)]), (3, 3, vec![Arg::Int(1), Arg::Int(3)]),
                                (4, 4, vec![Arg::Int(1), Arg::Int(3)]), (5, 5, vec![Arg::Int(1), Arg::Int(3)])];
        assert_eq!(expected_1_3, res_1_3);
    }

    #[test]
    fn process_alpha_test_tp_neq_ts() {
        // alphas before beta

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::INFINITY);

        let mut res_1_1 = Vec::new();
        let mut res_1_3 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];
        let res = process_alpha(1, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));

        let res = process_alpha(2, 6, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));


        let res = process_alpha(3, 8, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));

        let res = process_alpha(5, 12, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3), Literal(5)], ds.copy_satisfactions()));

        let res = process_beta(0, 4, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 4, &mut time_table, vec![Arg::Int(1), Arg::Int(3)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_3.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let alpha_to_beta = index.entry(rec_a_1.clone()).or_default();
        assert!(record_eq(alpha_to_beta[0].clone(), vec![Arg::Int(1), Arg::Int(1)]));
        assert!(record_eq(alpha_to_beta[1].clone(), vec![Arg::Int(1), Arg::Int(3)]));

        let res = process_alpha(4, 10, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        res_1_1.push(res[0].clone());
        res_1_1.push(res[1].clone());
        res_1_3.push(res[2].clone());
        res_1_3.push(res[3].clone());
        // no beta -> no output
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 5)], ds.copy_satisfactions()));

        let expected_1_1 = vec![(0, 4, vec![Arg::Int(1), Arg::Int(1)]), (1, 4, vec![Arg::Int(1), Arg::Int(1)]), (2, 6, vec![Arg::Int(1), Arg::Int(1)]), (3, 8, vec![Arg::Int(1), Arg::Int(1)]),
                                (4, 10, vec![Arg::Int(1), Arg::Int(1)]), (5, 12, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_3 = vec![(0, 4, vec![Arg::Int(1), Arg::Int(3)]), (1, 4, vec![Arg::Int(1), Arg::Int(3)]), (2, 6, vec![Arg::Int(1), Arg::Int(3)]), (3, 8, vec![Arg::Int(1), Arg::Int(3)]),
                                (4, 10, vec![Arg::Int(1), Arg::Int(3)]), (5, 12, vec![Arg::Int(1), Arg::Int(3)])];
        assert_eq!(expected_1_3, res_1_3);
    }

    #[test]
    fn process_alpha_test_1() {
        // beta before alpha

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::INFINITY);

        let mut res_1_1 = Vec::new();
        let mut res_1_100 = Vec::new();
        let mut res_2_100 = Vec::new();
        let mut res_3_100 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(1, res.len());
        for r in res.clone() {res_1_1.push(r)}
        print_output_result(res.clone());

        let alpha_to_beta = index.entry(rec_a_1.clone()).or_default();
        assert!(record_eq(alpha_to_beta[0].clone(), vec![Arg::Int(1), Arg::Int(1)]));


        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(1, res.len());
        print_output_result(res.clone());
        for r in res.clone() {res_1_1.push(r)}

        let res = process_alpha(1, 1, &mut time_table, vec![Arg::Int(2)], &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_2_100.push(r)}
        assert_eq!(2, time_table.len());
        assert_eq!(1, *time_table.entry(1).or_default());
        assert_eq!(2, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));
        // index test
        assert_eq!(2, index.len());

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        // no beta -> no output
        assert_eq!(1, res.len());
        for r in res.clone() {res_1_1.push(r)}
        print_output_result(res.clone());

        assert_eq!(3, time_table.len());
        assert_eq!(2, *time_table.entry(2).or_default());

        assert_eq!(2, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));

        // index test
        assert_eq!(2, index.len());
        assert!(index.contains_key(&*rec_a_1));
        assert!(index.contains_key(&*vec![Arg::Int(2)]));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        // no beta -> no output
        assert_eq!(1, res.len());
        print_output_result(res.clone());
        for r in res {res_1_1.push(r)}

        assert_eq!(4, time_table.len());
        assert_eq!(3, *time_table.entry(3).or_default());

        assert_eq!(2, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));
        //print_vec(ds.copy_satisfactions());

        let res = process_alpha(5, 5, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(5, time_table.len());
        assert_eq!(5, *time_table.entry(5).or_default());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3), Literal(5)], ds.copy_satisfactions()));
        //print_vec(ds.copy_satisfactions());

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert_eq!(2, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(100)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(6, res.len());
        for r in res.clone() {res_1_100.push(r)}
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(2), Arg::Int(100)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_2_100.push(r)}
        assert_eq!(2, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(3), Arg::Int(100)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(1, res.len());
        for r in res.clone() {res_3_100.push(r)}
        print_output_result(res.clone());

        // Expected results produced by Verimon
        let expected_1_1 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(1)]), (1, 1, vec![Arg::Int(1), Arg::Int(1)]), (2, 2, vec![Arg::Int(1), Arg::Int(1)]), (3, 3, vec![Arg::Int(1), Arg::Int(1)]),
                                (4, 4, vec![Arg::Int(1), Arg::Int(1)]), (5, 5, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_100 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(100)]), (1, 1, vec![Arg::Int(1), Arg::Int(100)]), (2, 2, vec![Arg::Int(1), Arg::Int(100)]), (3, 3, vec![Arg::Int(1), Arg::Int(100)]),
                                  (4, 4, vec![Arg::Int(1), Arg::Int(100)]), (5, 5, vec![Arg::Int(1), Arg::Int(100)])];
        assert_eq!(expected_1_100, res_1_100);

        let expected_2_100 = vec![(0, 0, vec![Arg::Int(2), Arg::Int(100)]), (1, 1, vec![Arg::Int(2), Arg::Int(100)])];
        assert_eq!(expected_2_100, res_2_100);

        assert_eq!(vec![(0, 0, vec![Arg::Int(3), Arg::Int(100)])], res_3_100);
    }

    #[test]
    fn process_alpha_test_2() {
        // beta before alpha

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(1), TS::FINITE(3));

        let mut res_1_1 = Vec::new();
        let mut res_1_100 = Vec::new();
        let mut res_2_100 = Vec::new();
        let mut res_3_100 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(0, res.len());
        for r in res.clone() {res_1_1.push(r)}


        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(1, res.len());
        print_output_result(res.clone());
        for r in res.clone() {res_1_1.push(r)}

        let res = process_alpha(1, 1, &mut time_table, vec![Arg::Int(2)], &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_2_100.push(r)}

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        // no beta -> no output
        assert_eq!(1, res.len());
        for r in res.clone() {res_1_1.push(r)}
        print_output_result(res.clone());

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        // no beta -> no output
        assert_eq!(1, res.len());
        print_output_result(res.clone());
        for r in res {res_1_1.push(r)}


        let res = process_alpha(5, 5, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}


        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert_eq!(0, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(100)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(3, res.len());
        for r in res.clone() {res_1_100.push(r)}
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(2), Arg::Int(100)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, true);
        for r in res.clone() {res_2_100.push(r)}
        assert_eq!(1, res.len());
        // todo alpha check
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(3), Arg::Int(100)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, true);
        assert_eq!(0, res.len());
        for r in res.clone() {res_3_100.push(r)}
        print_output_result(res.clone());

        // Expected results produced by Verimon
        let expected_1_1 = vec![(1, 1, vec![Arg::Int(1), Arg::Int(1)]), (2, 2, vec![Arg::Int(1), Arg::Int(1)]), (3, 3, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_100 = vec![(1, 1, vec![Arg::Int(1), Arg::Int(100)]), (2, 2, vec![Arg::Int(1), Arg::Int(100)]), (3, 3, vec![Arg::Int(1), Arg::Int(100)])];
        assert_eq!(expected_1_100, res_1_100);

        assert_eq!(vec![(1, 1, vec![Arg::Int(2), Arg::Int(100)])], res_2_100);

        assert_eq!(0, res_3_100.len());
    }

    fn print_output_result(res: Vec<(usize, usize, Record)>) {
        println!("Output: ");
        for (tp, ts, rs) in res.clone() {
            print!("TP: {}  ", tp);
            print_rec(rs.clone());
        }
        println!();
    }

    fn print_rec(rec : Record) {
        for r in rec.clone()  {
            print!("{}  ", r);
        }
        println!("")
    }

    fn record_eq(rec1 : Record, rec2 : Record) -> bool {
        if rec1.len() != rec2.len() { return false }
        for i in 0..rec1.len() {
            if rec1[i] != rec2[i] { return false; }
        }
        return true
    }

    fn ts_vec_eq( res: Vec<(usize, usize, Record)>, expected : Vec<(usize, usize, Record)>) -> bool {
        if res.len() != expected.len() { return false }

        for i in 0..res.len() {
            if res[i].0 != res[i].0 { return false }
            if res[i].1 != res[i].1 { return false }
            if !record_eq(res[i].2.clone(), res[i].2.clone()) { return false }
        }
        return true
    }

    fn print_vec(vec1 : Vec<Intervals>) {
        print!("[");
        for v in vec1.iter() {
            print!("{} ", v);
        }
        println!("]")
    }

    /*#[test]
    fn test_until_1() {
        /*
        Data set: {
        @0
        P(1)

        @1
        P(1)

        @2
        P(1)

        @3
        P(1)

        @4
        P(1)

        @5
        Q(1,10)
        }

        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[0, *] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (2,100) (3,10)
        @3 (time point 3): (1,10) (2,100) (5,5)
        @4 (time point 4): (1,10) (2,100) (6,6)
        @5 (time point 5): (1,10) (7,7)

        P(a) UNTIL[3, 10] Q(a,b)

        @0 (time point 0): (1,10)
        @1 (time point 1): (1,10)
        @2 (time point 2): (1,10)
         */

        //alphas
        let data_lhs = vec![
            vec![(0, vec![1])],
            vec![(1, vec![1])],
            vec![(2, vec![1])],
            vec![(3, vec![1])],
            vec![(4, vec![1])],
            vec![],
        ];

        // betas
        let data_rhs = vec![
            vec![],
            vec![],
            vec![],
            vec![],
            vec![],
            vec![(5, vec![1, 10])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10])]),
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10])]),
        ];

        let times = vec![(1), (2), (3), (4), (5), (6)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(3), TS::INFINITY);

        test_since(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), time_interval.clone());

    }*/


    /*#[test]
    fn test_since_1() {
        /*
        Data set: {
        @0
        Q(1,10)
        Q(3,10)
        Q(4,10)

        @1
        P(1)
        P(3)

        @2
        P(1)
        P(2)
        P(3)
        Q(2,100)

        @3
        P(1)
        P(2)
        Q(5,5)

        @4
        P(1)
        P(2)
        Q(6,6)

        @5
        P(1)
        Q(7,7)
        }

        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[0, *] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (2,100) (3,10)
        @3 (time point 3): (1,10) (2,100) (5,5)
        @4 (time point 4): (1,10) (2,100) (6,6)
        @5 (time point 5): (1,10) (7,7)

        P(a) SINCE[1, *] Q(a,b)

        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10) (2,100)



        P(a) SINCE[2, 3] Q(a,b)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10)
        @4 (time point 4): (2,100)
         */

        //alphas
        let data_lhs = vec![
            vec![],
            vec![(1, vec![1]), (1, vec![3])],
            vec![(2, vec![1]), (2, vec![2]), (2, vec![3])],
            vec![(3, vec![1]), (3, vec![2])],
            vec![(4, vec![1]), (4, vec![2])],
            vec![(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            vec![],
            vec![(2, vec![2, 100])],
            vec![(3, vec![5,5])],
            vec![(4, vec![6,6])],
            vec![(5, vec![7,7])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])]),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![2, 100]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10]), (3, vec![2, 100]), (3, vec![5, 5])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100]), (4, vec![6, 6])]),
            (5, vec![(5, vec![1, 10]), (5, vec![7, 7])]),
        ];

        let times = vec![(1), (2), (3), (4), (5), (6)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);

        test_since(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), time_interval.clone());

    }

    #[test]
    fn test_since_2() {
        /*
        Data set: {
        @0
        Q(1,10)
        Q(3,10)
        Q(4,10)

        @1
        P(1)
        P(3)

        @2
        P(1)
        P(2)
        P(3)
        Q(2,100)

        @3
        P(1)
        P(2)
        Q(5,5)

        @4
        P(1)
        P(2)
        Q(6,6)

        @5
        P(1)
        Q(7,7)
        }

        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[0, *] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (2,100) (3,10)
        @3 (time point 3): (1,10) (2,100) (5,5)
        @4 (time point 4): (1,10) (2,100) (6,6)
        @5 (time point 5): (1,10) (7,7)

        P(a) SINCE[1, *] Q(a,b)

        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10) (2,100)



        P(a) SINCE[2, 3] Q(a,b)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10)
        @4 (time point 4): (2,100)
         */

        //alphas
        let data_lhs = vec![
            vec![],
            vec![(1, vec![1]), (1, vec![3])],
            vec![(2, vec![1]), (2, vec![2]), (2, vec![3])],
            vec![(3, vec![1]), (3, vec![2])],
            vec![(4, vec![1]), (4, vec![2])],
            vec![(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            vec![],
            vec![(2, vec![2, 100])],
            vec![(3, vec![5,5])],
            vec![(4, vec![6,6])],
            vec![(5, vec![7,7])],
        ];

        let expected = vec![
            (2, vec![(2, vec![1, 10]),  (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![2, 100])]),
        ];

        let times = vec![(1), (2), (3), (4), (5), (6)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::FINITE(2), TS::FINITE(3));
        test_since(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), time_interval.clone());
    }

    #[test]
    fn test_since_3() {
        /*
        @0
        P(1)
        P(2)
        @1
        P(1)
        @2
        Q(1,2)
        @3
        P(1)
        @4
        P(1)
        @5
        P(1)
        @6
        P(1)
        Q(2,2)
        @7
        P(1)
        P(2)

        P(a) SINCE[0, 3] Q(a,b)

        @2 (time point 2): (1,2)
        @3 (time point 3): (1,2)
        @4 (time point 4): (1,2)
        @5 (time point 5): (1,2)
        @6 (time point 6): (2,2)
        @7 (time point 7): (2,2)
         */

        //alphas
        let data_lhs = vec![
            vec![(0, vec![1]), (0, vec![2])],
            vec![(1, vec![1])],
            vec![(2, vec![3])],
            vec![(3, vec![1])],
            vec![(4, vec![1])],
            vec![(5, vec![1])],
            vec![(6, vec![1])],
            vec![(7, vec![1]), (7, vec![2])],
        ];

        // betas
        let data_rhs = vec![
            vec![],
            vec![],
            vec![(2, vec![1, 2])],
            vec![],
            vec![],
            vec![],
            vec![(6, vec![2, 2])],
            vec![],
        ];

        let expected = vec![
            (2, vec![(2, vec![1, 2])]),
            (3, vec![(3, vec![1, 2])]),
            (4, vec![(4, vec![1, 2])]),
            (5, vec![(5, vec![1, 2])]),
            (6, vec![(6, vec![2, 2])]),
            (7, vec![(7, vec![2, 2])]),
        ];

        let times = vec![(1), (2), (3), (4), (5), (6), (7), (8)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(3));
        test_since(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), time_interval.clone());
    }

    #[test]
    fn test_since_4() {
        /*
        @0
        Q(1,10)
        P(1)

        @1
        P(1)


        P(a) SINCE[0, *] Q(a,b)

        @0 (time point 0): (1,10)
        @1 (time point 1): (1,10)
         */

        //alphas
        let data_lhs = vec![
            vec![(0, vec![1])],
            vec![(1, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![(0, vec![1, 10])],
            vec![],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10])]),
            (1, vec![(1, vec![1, 10])]),
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(3));
        test_since(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                   rhs_attrs.clone(), times.clone(), expected.clone(), time_interval.clone());
    }*/

    #[test]
    fn compute_satisfactions_since_test_1() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 16)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];

        let mut ds = NaiveSatisfactionDs::empty(true);

        let mut res = compute_beta_satisfaction(beta_rec.clone(), tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 0);
        let mut exc_res = vec![(0, 2, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 1,2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 4);
        let mut exc_res = vec![(1, 1, vec![Arg::Int(1), Arg::Int(2)]), (2, 2, vec![Arg::Int(1), Arg::Int(2)]), (3, 3, vec![Arg::Int(1), Arg::Int(2)]), (4, 4, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 6);
        let mut exc_res = vec![(5, 5, vec![Arg::Int(1), Arg::Int(2)]), (6, 6, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 7);
        let mut exc_res = vec![(7, 7, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn compute_satisfactions_since_test_2() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 16)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];
        let mut ds = NaiveSatisfactionDs::empty(true);

        let mut res = compute_beta_satisfaction(beta_rec.clone(), tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 0);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 1,2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![(1, 4, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 6);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 7);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn compute_satisfactions_since_test_ts_equal() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 2), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 14)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];
        let mut ds = NaiveSatisfactionDs::empty(true);
        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 6);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 7);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn mem_since_test() {
        // tp == ts
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        // 2 [0,1]; 0 + 0 <= 1 left holds; 1 <= 0 + 1 right holds
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));
        // 2 [0,1] -> [1, 2]; 0 + 0 <= 2 left holds; 2 <= 0 + 1 is violated
        assert!(!mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));

        // 4 [1,2]; 0 + 1 <= 4 left holds;  4 <= 0 + 2 right holds
        assert!(!mem_since(0, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        // 4 [1,2]; 4 + 1 <= 4 doesn't left bound; 4 <= 4 + 2 right holds
        assert!(!mem_since(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        // 4 [1,2]; 3 + 1 <= 4 doesn't left bound; 4 <= 3 + 2 right holds
        assert!(mem_since(3, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));

        // 4 [0,3]; 2 + 0 <= 4 left holds; 4 <= 2 + 3 right holds
        assert!(mem_since(2, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        // 4 [0,3]; 1 + 0 <= 4 left holds; 4 <= 1 + 3 right holds
        assert!(mem_since(1, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_inf_at_0() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(mem_since(0, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 2, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_inf_at_x() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(!mem_since(1, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(1, 0, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(1, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(2, 0, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 1, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 3, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(2, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 4, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(3, 3, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(3, 4, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(3, 5, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_eq_ts() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 5, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 4, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_since(0, 3, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));


        assert!(mem_since(1, 3, TimeInterval::new(TS::FINITE(3), TS::FINITE(4)), tp_to_ts.clone()));
        assert!(!mem_since(1, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(4)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_until() {
        // tp == ts
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));

        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(!mem_until(4, 1, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));


        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_until(4, 0, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_until_test_eq_ts() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_until(5, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
    }

    #[test]
    fn sand_box() {
        let mut test: HashMap<i32, Vec<i32>> = HashMap::new();
        if !test.contains_key(&1) {
            test.insert(1,vec![]);
        }
        let mut ds = test.entry(1).or_default();
        ds.push(2);

        assert_eq!(2, test.entry(1).or_default()[0]);

        let mut test1: HashMap<i32, Vec<i32>> = HashMap::new();

        test1.entry(1).or_insert_with(Vec::new).push(2);

        assert_eq!(2, test1.entry(1).or_default()[0]);
    }

    #[test]
    fn get_common_variables_test() {
        let vs1 = vec!["a".into(), "b".into(), "c".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into(), "b".into(), "c".into()], vec![3, 1, 0]);

        assert_eq!(expected, actual);

        let vs1 = vec!["a".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into()], vec![3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_values_test() {
        let vs1 = vec!["a".into(), "b".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())], split_key_res);

        let vs1 = vec!["w".into(), "c".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("w".parse().unwrap()), Arg::Str("c".parse().unwrap())], split_key_res);
    }

    #[test]
    fn index_data_structure_test() {
        let alpha_1_keys = vec!["a".into(), "b".into(), "c".into()];
        let alpha_2_keys = vec!["t".into(), "d".into()];
        let alpha1 = vec![Arg::Int(1), Arg::Str("b".into()), Arg::Int(2)];
        let alpha2 = vec![Arg::Str("test1".into()), Arg::Str("test".into())];

        let beta_1_keys = vec!["b".into(), "c".into(), "w".into(), "t".into(), "a".into()];
        let beta_2_keys = vec!["d".into(), "t".into()];
        let beta1 = vec![Arg::Str("b".into()), Arg::Int(2), Arg::Str("w".into()), Arg::Str("t".into()), Arg::Int(1)];
        let beta2 = vec![Arg::Str("test".into()), Arg::Str("test1".into())];

        let (common_1, order_1) = get_common_variables(alpha_1_keys.clone(), beta_1_keys.clone());
        let (common_2, order_2) = get_common_variables(alpha_2_keys.clone(), beta_2_keys.clone());

        // check that beta and alpha hash to the same entry
        let mut index1: HashMap<Record, i32> = HashMap::new();
        // case 1 alpha then beta
        index1.insert(alpha1.clone(), 10);
        let key1 = split_keys_values(beta1, order_1);
        assert!(index1.contains_key(&*key1));
        assert_eq!(*index1.entry(key1.clone()).or_default(), 10);


        // check that beta and alpha hash to the same entry
        let mut index2: HashMap<Record, i32> = HashMap::new();
        // case 2 beta then alpha
        let key2 = split_keys_values(beta2, order_2);
        index2.insert(key2.clone(), 100);
        assert!(index2.contains_key(&*alpha2));
        assert_eq!(*index2.entry(alpha2.clone()).or_default(), 100);
    }

    #[test]
    fn find_common_vars() {
        let vs1 = vec!["x".into(), "y".into(), "s".into()];
        let vs2 = vec!["z".into(), "x".into(), "w".into(), "s".into()];

        let actual = find_common_bound_variables(vs1, vs2);

        let expected =
            (vec!["x".into(), "s".into(), "y".into(), "z".into(), "w".into()],
             vec![0, 2],
             vec![1, 3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_test() {
        let tuple = vec![1, 2, 3];
        let key_indices = vec![1, 0];

        let expected = (vec![2, 1], vec![3]);
        let actual = split_keys(tuple, &key_indices);

        assert_eq!(expected, actual);
    }

    #[test]
    fn join_test() {
        let data_lhs = vec![
            vec![(0, vec![0]), (0, vec![1]), (0, vec![2])],
            vec![(1, vec![3]), (1, vec![4]), (1, vec![5])],
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])]
        ];

        let data_rhs = vec![
            vec![(0, vec![0, 10]), (0, vec![1, 100]), (0, vec![4, 10]), (0, vec![2, 10])],
            vec![(1, vec![1, 11]), (1, vec![7, 11]), (1, vec![5, 11])],
            vec![(2, vec![0, 12]), (2, vec![7, 12]), (2, vec![4, 12])]
        ];

        let expected = vec![
            (0, vec![(0, vec![0, 10]), (0, vec![1, 100]), (0, vec![2, 10])]),
            (1, vec![(1, vec![5, 11])]),
            (2, vec![(2, vec![7, 12])])];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];



        test_join(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    fn test_join(join_var: i32,
                 data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
                 data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
                 lhs_attrs: Vec<String>,
                 rhs_attrs: Vec<String>,
                 times: Vec<usize>,
                 mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            lhs_stream.join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        1 => {
                            lhs_stream.union(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        2 => {
                            lhs_stream.anti_join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });


            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            lhs_input.send((t.clone(), event));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            rhs_input.send((t.clone(), event));
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(new_time);
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(new_time);
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                }else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }

            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, tmp_vec));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }


    fn test_temporal_reordered(join_var: i32,
                     data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
                     data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
                     lhs_attrs: Vec<String>,
                     rhs_attrs: Vec<String>,
                     times: Vec<usize>,
                     mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                     new_order: fn(Vec<usize>) -> Vec<usize>,
                     time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, mut cap_lhs), (mut rhs_input, mut cap_rhs), probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            lhs_stream.since(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        1 => {
                            lhs_stream.until(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        2 => {
                            let at : Vec<String> = Vec::new();
                            (at.clone() ,lhs_stream.inspect(|(ts, val)| println!("TS: {}", ts.clone())))
                        },
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });

            // New order
            let mut lhs_inds = Vec::new();
            for i in 0..data_lhs.len() {
                lhs_inds.push(i);
            }
            let new_order_lhs = new_order(lhs_inds.clone());

            let mut rhs_inds = Vec::new();
            for i in 0..data_rhs.len() {
                rhs_inds.push(i);
            }
            let new_order_rhs = new_order(rhs_inds.clone());


            // give a list of pairs tp -> ts
            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_lhs.outer.clone(), org_tp);
                        let tmp_cap = cap_lhs.delayed(&prod);

                        data_lhs.get(new_index).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect();
                            lhs_input.session(tmp_cap.clone()).give((t.clone(), event));
                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_rhs.outer.clone(), org_tp);
                        let tmp_cap = cap_rhs.delayed(&prod);

                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect();
                            rhs_input.session(tmp_cap.clone()).give((t.clone(), event));
                        });
                    }
                }

                worker.step();
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, tmp_vec));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }



    fn test_temporal(join_var: i32,
                     data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
                     data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
                     lhs_attrs: Vec<String>,
                     rhs_attrs: Vec<String>,
                     times: Vec<usize>,
                     mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                     time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            lhs_stream.since(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        1 => {
                            lhs_stream.until(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        2 => {
                            let reorder_fn = |vec: Vec<usize>| -> Vec<usize> {
                                let mut new_vec = vec.clone();
                                new_vec.reverse();
                                new_vec
                            };
                            let lhs_length = if data_lhs.len() >= 2 {data_lhs.len() - 2} else {0};
                            lhs_stream.re_order(&mut 0, lhs_attrs.clone(), 4,  reorder_fn)
                        }
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });


            // give a list of pairs tp -> ts

            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            lhs_input.send((t.clone(), event));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            rhs_input.send((t.clone(), event));
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(new_time);
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(new_time);
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                }else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }

            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, tmp_vec));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }


    fn test_since(join_var: i32,
                  data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
                  data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
                  lhs_attrs: Vec<String>,
                  rhs_attrs: Vec<String>,
                  times: Vec<usize>,
                  mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                  time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            lhs_stream.since(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        1 => {
                            lhs_stream.until(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                        },
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });


            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            lhs_input.send((t.clone(), event));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = data.iter().cloned().map(|arg| {
                                Arg::Int(arg)
                            }).collect();
                            rhs_input.send((t.clone(), event));
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(new_time);
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(new_time);
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                }else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }

            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, tmp_vec));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    fn sort_operator_result(res: &mut Vec<(usize, Vec<(usize, Record)>)>) {
        res.sort();
        for (ts, tuples) in res.iter_mut() {
            tuples.sort();
        };
    }

    fn print_operator_result(res: &Vec<(usize, Vec<(usize, Record)>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for (ts, tuple) in tuples {
                print!("    Ts {}:", ts);
                tuple.into_iter().for_each(|d| {
                    print!(" {}", d.to_string());
                });
                println!();
            }
        });
    }

    #[test]
    fn union_test() {
        let data_lhs = vec![
            vec![(0, vec![0, 20]), (0, vec![1, 20]), (0, vec![2, 20])],
            vec![(1, vec![3, 20]), (1, vec![4, 20]), (1, vec![5, 20])],
            vec![(2, vec![6, 20]), (2, vec![7, 20]), (2, vec![8, 20])]
        ];

        let data_rhs = vec![
            vec![(0,vec![10, 0]), (0,vec![10, 4]), (0,vec![10, 2])],
            vec![(1,vec![11, 1]), (1,vec![11, 7]), (1,vec![11, 5])],
            vec![(2, vec![12, 0]), (2, vec![12, 7]), (2, vec![12, 4])]
        ];

        let expected = vec![
            (0, vec![(0, vec![0, 10]), (0, vec![0, 20]), (0, vec![1, 20]), (0, vec![2, 10]), (0, vec![2, 20]), (0, vec![4, 10])]),
            (1, vec![(1, vec![1, 11]), (1, vec![3, 20]), (1, vec![4, 20]), (1, vec![5, 11]), (1, vec![5, 20]), (1, vec![7, 11])]),
            (2, vec![(2, vec![0, 12]), (2, vec![4, 12]), (2, vec![6, 20]), (2, vec![7, 12]), (2, vec![7, 20]), (2, vec![8, 20])])
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into(), "y".into()];
        let rhs_attrs = vec!["y".into(), "x".into()];

        test_join(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn anti_join_test() {
        let data_lhs = vec![
            vec![(0, vec![0]), (0, vec![1]), (0, vec![2])],
            vec![(1, vec![3]), (1, vec![4]), (1, vec![5])],
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])]
        ];
        let data_rhs = vec![
            vec![(0, vec![0]), (0, vec![3]), (0, vec![6])],
            vec![(1, vec![1]), (1, vec![4]), (1, vec![7])],
            vec![(2, vec![2]), (2, vec![5]), (2, vec![8])]
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into(), "y".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];

        let mut expected = vec![
            (0, vec![(0, vec![1]), (0, vec![2])]),
            (1, vec![(1, vec![3]), (1, vec![5])]),
            (2, vec![(2, vec![6]), (2, vec![7])])
        ];

        test_join(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn get_wanted_indices_test() {
        let column_attrs = vec!["a".into(), "b".into(), "c".into()];
        let unwanted_column_attrs = vec!["c".into()];

        let(indices, new_attrs)
            = get_wanted_indices(&column_attrs, &unwanted_column_attrs);

        let expected_indices = vec![0, 1];

        assert_eq!(vec!["a".to_string(), "b".to_string()], new_attrs);
        assert_eq!(expected_indices, indices);
    }

    fn test_projection(data: Vec<Vec<(usize, Vec<i32>)>>,
                       attrs: Vec<String>,
                       unwanted_attrs: Vec<String>,
                       times: Vec<(usize, usize)>,
                       mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) =
                worker.dataflow::<usize,_,_>(|scope| {
                    let (input, stream) = scope.new_input::<(usize, Record)>();

                    let (attrs, output) = stream.projection(&mut 0, &attrs, &unwanted_attrs);

                    let probe = output.probe();
                    output.capture_into(send);

                    (input, probe)
                });

            for round in 0usize..data.len() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|tuple| {
                        let (ts, tup) = tuple.clone();
                        let event = tup.iter().cloned().map(|arg| {
                            Arg::Int(arg)
                        }).collect();
                        input.send((ts, event));
                    });
                }

                let new_time = times[round].0;
                input.advance_to(new_time);

                worker.step_while(|| probe.less_than(input.time()));
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }
                    tmp_vec_in.push((*ts, tmp_vec));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    #[test]
    fn projection_test() {
        let data = vec![
            vec![(0, vec![0, 100]), (0, vec![1, 101]), (0, vec![2, 102])],
            vec![(1, vec![3, 113]), (1, vec![4, 114]), (1, vec![5, 115])],
            vec![(2, vec![6, 126]), (2, vec![7, 127]), (2, vec![8, 128])]
        ];

        let times = vec![(1, 1), (2, 2), (3, 3)];

        let attrs = vec!["x".into(), "y".into()];

        let mut unwanted_attrs = vec!["y".into()];

        let mut expected = vec![
            (0, vec![(0, vec![0]), (0, vec![1]), (0, vec![2])]),
            (1, vec![(1, vec![3]), (1, vec![4]), (1, vec![5])]),
            (2, vec![(2, vec![6]), (2, vec![7]), (2, vec![8])])
        ];

        test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                        times.clone(), expected.clone());

        unwanted_attrs = vec!["x".into()];

        /*expected = vec![(0, vec![vec![100], vec![101], vec![102]]),
                        (1, vec![vec![113], vec![114], vec![115]]),
                        (2, vec![vec![126], vec![127], vec![128]])];*/

        expected = vec![
            (0, vec![(0, vec![100]), (0, vec![101]), (0, vec![102])]),
            (1, vec![(1, vec![113]), (1, vec![114]), (1, vec![115])]),
            (2, vec![(2, vec![126]), (2, vec![127]), (2, vec![128])])
        ];

        test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                        times.clone(), expected.clone());
    }
}
