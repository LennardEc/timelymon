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
use timely::PartialOrder;
use timely::progress::frontier::MutableAntichain;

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
        // saving all capabilities and the time point
        //let mut capas : Vec<Capability<Product<RootTimestamp, usize>>> = Vec::new();
        //let mut capas : HashMap<Capability<Product<RootTimestamp, usize>>, usize> = HashMap::new();
        let mut capas : HashMap<usize, Capability<Product<RootTimestamp, usize>>> = HashMap::new();
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results : HashMap<usize, Vec<(usize, Record)>> = HashMap::new();

        // count the number of alphas and betas the worker is taking care of
        let mut counter : usize = 0;

        let output_stream = self.binary_frontier(&rhs_stream, lhs_pact, rhs_pact, "Since",
         move |cap,info | {
             move |lhs_input, rhs_input, output| {
               while let Some((time, data)) = lhs_input.next() {
                   let tp = time.inner.clone();
                   capas.entry(tp.clone()).or_insert_with(|| time.retain());
                   data.drain(..).for_each(|(ts, tuple)| {
                       for (tp_tmp, ts_tmp, sat) in process_alpha(tp, ts, &mut time_table, tuple.clone(), &mut alphas, &mut betas, &mut index, interval, &mut counter, true) {
                           // add result into results
                           results.entry(tp_tmp).or_insert(Vec::new()).push((ts_tmp.clone(), sat.clone()));
                       }
                   });
               }

               while let Some((time, data)) = rhs_input.next() {
                   let tp = time.inner.clone();
                   //capas.entry(time.retain()).or_insert_with(|| tp.clone());
                   capas.entry(tp.clone()).or_insert_with(|| time.retain());
                   data.drain(..).for_each(|(ts, tuple)| {
                       for (tp_tmp, ts_tmp, sat) in process_beta(tp, ts, &mut time_table, tuple.clone(), rhs_index_location.clone(), &mut alphas, &mut betas, &mut index, interval, &mut counter,true) {
                           results.entry(tp_tmp).or_insert(Vec::new()).push((ts_tmp.clone(), sat.clone()));
                       }
                   });
               }

               // send result at respective time point
               for (tp_tmp, data) in results.iter_mut() {
                   if let Some(time) = capas.get(&tp_tmp) {
                       for d in data.drain(..) {
                           output.session(time).give(d)
                       }
                   }
               }

               // check if a capability can be released
               // given each time check if it is save to release (no more output with time x, including some clean up)
               // unsafe because true will be retained and false remove
               // frontiers necessary to know if all data was received
               let frontiers = &[lhs_input.frontier(), rhs_input.frontier()];
               capas.retain(|_tp, time| {
                   // include a list of statements to be considered in retaining or clean up
                   /*let decide = unsafe_to_release_since(time, frontiers, alphas, betas, index);

                       if decide && counter == x {
                           //clean_up()
                       }
                       decide*/
                   //false
                   let keep = !frontiers.iter().all(|f| !f.less_equal(time.time()));
                   if !keep {
                       let frontier_tp = time.inner.clone();

                       // for each alphas call has_gap_at
                       let mut relevant_alphas = Vec::new();
                       for (rec, tmp_ds) in alphas.iter_mut() {
                           if tmp_ds.has_gap_at(frontier_tp) {
                               relevant_alphas.push(rec.clone());
                           }
                       }

                       // for all yielding yes
                       // call safe to remove for all beta entries
                       for rec in relevant_alphas {
                           let tmp_betas = betas.entry(rec.clone()).or_default();
                           tmp_betas.into_iter()
                               .filter(|(_tp, beta_ds_tmp)|
                                   !beta_ds_tmp.safe_to_remove(frontier_tp.clone()))
                               .collect();
                       }
                   }

                   keep
               });

                 // keep track of max frontier and remove at threshold

           }});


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
        // saving all capabilities and the time point
        //let mut capas : Vec<Capability<Product<RootTimestamp, usize>>> = Vec::new();
        let mut capas : HashMap<usize, Capability<Product<RootTimestamp, usize>>> = HashMap::new();
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results : HashMap<usize, Vec<(usize, Record)>> = HashMap::new();

        // count the number of alphas and betas the worker is taking care of
        let mut counter : usize = 0;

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
            |capability, info| {

                move |lhs_input, rhs_input, output| {
                    // hold on to edge changes until it is time.
                    while let Some((time, data)) = lhs_input.next() {
                        let tp = time.inner.clone();
                        //capas.entry(time.retain()).or_insert_with(|| tp.clone());
                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                        data.drain(..).for_each(|(ts, tuple)| {
                            for (tp_tmp, ts_tmp, sat) in process_alpha(tp, ts, &mut time_table, tuple.clone(), &mut alphas, &mut betas, &mut index, interval, &mut counter,false) {
                                // add result into results
                                println!("lhs result at {}", tp.clone());
                                results.entry(tp_tmp).or_insert(Vec::new()).push((ts_tmp.clone(), sat.clone()));
                            }
                        });
                    }

                    while let Some((time, data)) = rhs_input.next() {
                        let tp = time.inner.clone();
                        capas.entry(tp.clone()).or_insert_with(|| time.retain());
                        data.drain(..).for_each(|(ts, tuple)| {
                            for (tp_tmp, ts_tmp, sat) in process_beta(tp, ts, &mut time_table, tuple.clone(), rhs_index_location.clone(), &mut alphas, &mut betas, &mut index, interval, &mut counter, false) {
                                println!("rhs result at {}:  TMP_TP {}: {} {}", tp.clone(), tp_tmp.clone(), sat[0].clone(), sat[1].clone());
                                results.entry(tp_tmp).or_insert(Vec::new()).push((ts_tmp.clone(), sat.clone()));
                            }
                            println!("result length {}", results.len());
                            println!("capas length {}", capas.len());
                        });
                    }

                    // send result at respective time point
                    /*for (time, tp) in capas.iter_mut() {
                        for data in results.entry(tp.clone()).or_default().drain(..) {
                            println!("send output");
                            output.session(time).give(data);
                        }
                    }*/

                    for (tp_tmp, data) in results.iter_mut() {
                        if let Some(time) = capas.get(&tp_tmp) {
                            for d in data.drain(..) {
                                output.session(time).give(d)
                            }
                        }
                    }

                    // check if a capability can be released
                    // given each time check if it is save to release (no more output with time x, including some clean up)
                    // unsafe because true will be retained and false remove
                    // frontiers necessary to know if all data was received
                    /*let frontiers = &[lhs_input.frontier(), rhs_input.frontier()];

                    // iterate over the capabilites
                    //    check if all other frontiers are bigger than current_ts + b

                    for x in frontiers.iter() {
                        for t in &x.frontier() {
                            println!("--------------- Frontier: {}" , t.inner.clone());
                        }
                    }

                    println!("Outside length frontiers: {}", frontiers.len());
                    capas.retain(|_tp, time| {
                        let mut keep = false;
                        println!("Length frontiers: {}", frontiers.len());
                        for front in frontiers {
                            println!("front front len {}", front.frontier().len());
                            for f in front.frontier().iter() {
                                let frontier_tp = f.inner.clone();
                                let cap_tp = time.inner.clone();
                                println!("Frontier tp: {}", f.inner.clone());
                                println!("Cap tp: {}", cap_tp.clone());


                                println!("f is less: {}", f.outer.clone().less_equal(&time.outer.clone()));


                                let frontier_ts = *time_table.entry(frontier_tp).or_default();
                                let cap_ts = *time_table.entry(cap_tp).or_default();

                                println!("frontier ts: {}", frontier_ts.clone());
                                println!("cap ts: {}", cap_ts.clone());

                                let b = match interval.get_end() {
                                    None => 0,
                                    Some(a) => a
                                };

                                println!("frontier ts {} > cap_ts {} + b {} == {}",
                                         frontier_ts.clone(), cap_ts.clone(), b.clone(), frontier_ts > cap_ts + b);

                                if frontier_ts > cap_ts + b {
                                    keep = false
                                }else {
                                    keep = true
                                }
                            }
                        }
                        // include a list of statements to be considered in retaining or clean up
                        /*let decide = unsafe_to_release_until(time, frontiers, alphas, betas, index);

                            if decide {
                                //clean_up()
                            }
                            decide*/
                        //false
                        //println!("Retain time {} {}", time.inner.clone(), frontiers.is_empty());
                        // !frontiers.iter().any(|f| f.less_equal(time.time()))
                        //frontiers.is_empty()
                        println!("Final verdict {}\n\n", keep.clone());
                        keep
                    });*/
                    let frontiers = &[lhs_input.frontier(), rhs_input.frontier()];
                    capas.retain(|_tp, time| {
                        // include a list of statements to be considered in retaining or clean up

                        // 0 1 2 3 4 5
                        // a a a a a b
                        //     2 3 4

                        // use time_table to identify all time points inside t' + b

                        let b = match interval.get_end() {
                            None => 0,
                            Some(a) => a
                        };

                        let keep = !frontiers.iter().all(|f| !f.less_equal(time.time()));
                        if !keep {
                            let frontier_tp = time.inner.clone();
                            println!("frontiered time point: {}", frontier_tp)
                        }

                        keep
                    });
                }});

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
                        let test = Product::new(outer.clone(), ts.clone());
                        queues.push((time.delayed(&test), (ts, d)));
                    }
                }

                if let Some((mut tp, mut data)) = queues.pop() {
                    output.session(&tp).give(data);
                }
            }});

        (attrs, output)
    }
}

// computes if all following time points fall out of an interval and allow Until to release capabilites and timely to make progress
pub(crate) fn beyond_t(frontier_tp: usize, interval: TimeInterval) -> bool {
    return false
}


// returns true if this capability is not yet ready to be released and false if no further data will be send on this timestamp
// todo dont pass capability pass copy of time() and .inner
fn unsafe_to_release_since(current_cap : Capability<Product<RootTimestamp, usize>>,
                           frontiers : &[&MutableAntichain<Product<RootTimestamp, usize>>],
                           alphas : &mut HashMap<Record, NaiveSatisfactionDs>,
                           betas: &mut HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>>) -> bool {
    // decides for the clean up tp
    let can_be_removed = !frontiers.iter().all(|f| !f.less_equal(current_cap.time()));
    if !can_be_removed {
        return false
    }

    let tp = current_cap.inner.clone();

    for (_, alpha_ds) in alphas.iter_mut() {
        alpha_ds.clean_up(tp)
    }

    /*betas.retain(|_, beta_vec| {
        beta_vec.retain(|(_, beta_ds)|
            beta_ds.safe_to_remove(tp)
        );
        !beta_vec.is_empty()
    });*/

    return true
}



pub(crate) fn compute_beta_satisfaction(beta_record: Record, mut time_table: HashMap<usize, usize>, time_interval: TimeInterval, current_tp: usize) -> Vec<(usize, usize, Record)> {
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

pub(crate) fn compute_alpha_satisfactions(beta_record: Record, mut beta_ds: &mut NaiveSatisfactionDs, mut time_table: HashMap<usize, usize>, time_interval: TimeInterval, current_tp: usize) -> Vec<(usize, usize, Record)> {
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

pub(crate) fn mem_until(lowest_satisfied_tp: usize, highest_satisfied_tp: usize, time_interval: TimeInterval, mut tp_to_ts: HashMap<usize, usize>) -> bool {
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
    /*} else if is_right_infinite {
        // [a, inf) interval
        alpha_ts + a <= beta_ts*/
    } else {
        // (inf, x)/] legal for since?
        false
    }
}

pub(crate) fn mem_since(lowest_satisfied_tp: usize, highest_satisfied_tp: usize, time_interval: TimeInterval, mut tp_to_ts: HashMap<usize, usize>) -> bool {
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

pub(crate) fn process_beta(tp : usize, ts : usize, tp_to_ts: &mut HashMap<usize, usize>,
                           tuple: Record, rhs_index_location : Vec<usize>, alphas : &mut HashMap<Record, NaiveSatisfactionDs>,
                           betas: &mut HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>>, index: &mut HashMap<Record, Vec<Record>>, interval : TimeInterval, counter: &mut usize, mode : bool) -> Vec<(usize, usize, Record)> {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    // check if beta exists if yes ignore (necessary?)
    let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());

    // get alpha satisfactions for this beta
    let prev_alphas = alphas.entry(key_assignments.clone()).or_default().copy_satisfactions();
    let mut ds = NaiveSatisfactionDs::init(mode,prev_alphas, 0);
    ds.slide_bound(tp);
    *counter = counter.clone()+1;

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


pub(crate) fn process_alpha(tp : usize, ts : usize, tp_to_ts: &mut HashMap<usize, usize>,
                            tuple: Record, alphas : &mut HashMap<Record, NaiveSatisfactionDs>,
                            betas: &mut HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>>, index: &mut HashMap<Record, Vec<Record>>,
                            interval : TimeInterval, counter: &mut usize, mode : bool) -> Vec<(usize, usize, Record)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    tp_to_ts.entry(tp).or_insert_with(|| ts);

    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    if !alphas.contains_key(&tuple.clone()) {
        let mut ds = NaiveSatisfactionDs::empty(mode);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
        *counter = counter.clone()+1;
    }else {
        alphas.entry(tuple.clone()).or_default().insert(tp.clone());
        //ds.insert(tp);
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

            // todo build in switch
            let mut satisfied = compute_alpha_satisfactions(ent.clone(), tmp,
                                                            tp_to_ts.clone(), interval, tp.clone());
            results.append(&mut satisfied);
        }
    }

    for ent in to_remove {
        index.remove(&ent);
    }

    return results
}



pub(crate) fn compute_ts_diff(current_tp: usize, tp_to_ts: &HashMap<usize, usize>) -> TS {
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

pub(crate) fn clear_stash_for_tp(tp: usize, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) -> HashMap<TS, Vec<Record>> {
    stash.remove(&tp).unwrap_or(HashMap::new())
}

pub(crate) fn insert_data_in_stash(data: &mut Content<Record>, tp: usize, ts_diff: TS, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) {
    stash.entry(tp).or_insert_with(HashMap::new)
        .entry(ts_diff).or_insert_with(Vec::new)
        .append(&mut Vec::from_iter(data.iter().cloned()));
}

pub(crate) fn get_data_for_ts_diff(ts_diff: TS, mut tp_stash: HashMap<TS, Vec<Record>>) -> Vec<Record>{
    tp_stash.remove(&ts_diff)
        .unwrap_or(tp_stash.remove(&TS::infinity())
            .unwrap_or(Vec::new()))
}

pub(crate) fn get_wanted_indices(all: &Vec<String>, unwanted: &Vec<String>) -> (Vec<usize>, Vec<String>) {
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

pub(crate) fn get_wanted_values(tuple: Record, indices: &Vec<usize>) -> Record {
    let mut wanted_values = Vec::new();

    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    wanted_values
}

pub(crate) fn join_matching_tuples<D: Eq+Clone>(keys: &Vec<D>, non_keys1: &Vec<D>, non_keys2: &Vec<D>) -> Vec<D> {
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

pub(crate) fn save_keyed_tuple(key: &Record, non_key: &Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashMap<Record, Vec<Record>>>) {
    stash.entry(tp(time)).or_insert_with(HashMap::new)
        .entry(key.clone()).or_insert_with(Vec::new)
        .push(non_key.clone());
}

pub(crate) fn save_tuple(tuple: Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashSet<Record>>) {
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

pub(crate) fn tp(time: Product<RootTimestamp, usize>) -> usize {
    time.inner.clone()
}

pub(crate) fn reorder_attributes(tuple: Record, indices: &Vec<usize>) -> Record {
    split_keys(tuple, indices).0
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

pub(crate) fn var_equals_val(tuple: &Record, val: &Arg, indices: &Vec<usize>) -> bool {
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

pub(crate) fn print_vec(vec1 : Vec<Intervals>) {
    print!("[");
    for v in vec1.iter() {
        print!("{} ", v);
    }
    println!("]")
}

pub(crate) fn print_rec(rec: Record) {
    print!("Rec [ ");
    for r in rec.clone() {
        print!("{} ", r);
    }
    print!("]");
}
