use std::collections::{HashMap, HashSet, VecDeque};
use std::collections::hash_map::Entry::{Occupied, Vacant};
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;
use timely::progress::Antichain;
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::types::{TDataTime};
use crate::types::TDataTime::{TimePoint, Top};

pub trait DataBuffers<G: Scope<Timestamp = TDataTime>> {
    fn data_buffer(&self, cycle: &MonitorStream<G>, batch_size: usize) -> MonitorStream<G>;
}

impl<G: Scope<Timestamp = TDataTime>> DataBuffers<G> for MonitorStream<G> {
    fn data_buffer(&self, cycle: &MonitorStream<G>, batch_size: usize) -> MonitorStream<G> {
        let mut stash = VecDeque::new();
        let mut unique_tps = HashSet::new();
        let mut time_points = Vec::new();
        let mut send_data = true;

        let top_chain = Antichain::from_elem(Top);

        let mut tuples_per_tp = HashMap::new();

        let out = self.binary_frontier(&cycle, Pipeline, Pipeline, "Data Buffer", move | capability, _info| {
            let mut vector_data = Vec::new();
            let mut vector_loop = Vec::new();
            let mut cap = Some(capability);

            move |input1, input2, output | {
                input1.for_each(|time, data| {
                    if let TimePoint(tp) = time.time() {
                        data.swap(&mut vector_data);
                        let val = vector_data.len();
                        match tuples_per_tp.entry(*tp) {
                            Occupied(mut entry) => {
                                let value = entry.get_mut();
                                *value += val;
                            }
                            Vacant(entry) => { entry.insert(val); }
                        }

                        for d in vector_data.drain(..) {
                            stash.push_back((*tp, d));
                        }

                        // map the number of tuples per tp
                        if !unique_tps.contains(tp) {
                            time_points.push(*tp);
                            time_points.sort();
                            unique_tps.insert(*tp);
                        }
                    }
                    //else { output.session(&time.delayed(&Top)).give(vec![]); }
                });

                input2.for_each(|_time, data| {
                    data.swap(&mut vector_loop);
                    //println!(" Input channel {:?}", vector_loop);
                    if !vector_loop.is_empty() {
                        //println!("   Send data");
                        send_data = true;
                        vector_loop.clear();
                    }
                });

                if send_data {
                    if !stash.is_empty() {
                        let mut tuple_diff = HashMap::new();
                        let upper_bound = if stash.len() > batch_size {batch_size} else { stash.len() };
                        for (t, d) in stash.drain(0..upper_bound) {
                            let val = 1usize;
                            match tuple_diff.entry(t) {
                                Occupied(mut entry) => { let value = entry.get_mut(); *value += val; }
                                Vacant(entry) => { entry.insert(val); }
                            }
                            if let Some(time) = cap.as_mut() {
                                output.session(&time.delayed(&TimePoint(t))).give(d);
                            }
                        }
                        tuple_diff.retain(|tp, vals| {
                            match tuples_per_tp.entry(*tp) {
                                Occupied(mut entry) => { let value = entry.get_mut(); *value -= *vals; }
                                _ => {}
                            }
                            false
                        });
                        send_data = false;
                    }
                }

                let mut continue_retain = true;
                time_points.retain(|tp| {
                    if continue_retain {
                        let mut retain_val = true;
                        if let Some(0) = tuples_per_tp.get(&tp) {
                            if [input1.frontier()].iter().all(|f| !f.less_equal(&TimePoint(*tp))) {
                                if let Some(caps) = cap.as_mut() {
                                    caps.downgrade(&TimePoint(tp+1));
                                    retain_val = false;
                                    unique_tps.remove(tp);
                                    tuples_per_tp.remove(tp);
                                }
                            }
                            retain_val
                        } else {
                            continue_retain = false;
                            true
                        }
                    } else {
                        true
                    }
                });

                let f0 = [input1.frontier()].iter().all(|f| f.frontier() == top_chain.borrow() || !f.less_equal(&Top));
                //println!("Data Buffer\n  1 {:?}\n  2 {:?}", input1.frontier().frontier(), input2.frontier().frontier());
                //println!(" f0 {:?}\n Stash {:?}", f0, stash.len());
                if stash.is_empty() && f0 {
                    cap = None;
                }
            }
        });
        out
    }
}