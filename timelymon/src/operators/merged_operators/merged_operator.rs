use std::cmp::max;
use std::collections::{HashMap, HashSet};
use std::iter::zip;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::FrontierNotificator;
use timely::progress::Antichain;
use timely::dataflow::channels::pact::Exchange;
use operators::operator_templates::ternary_frontier;
use parser::formula_syntax_tree::Constant;
use types::{Record, TDataTime};
use types::TDataTime::{TimePoint, Top};
use constants::calculate_hash;
use operators::non_temporal_shared_functions::{split_keys, split_keys_ref};

pub trait TemporalJoin<G: Scope<Timestamp = TDataTime>> {
    fn base_join_once(self, data_stream: Stream<G, Record>, cycle: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>);
}

impl<G: Scope<Timestamp = TDataTime>> TemporalJoin<G> for Stream<G, Record> {
    fn base_join_once(self, data_stream: Stream<G, Record>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let mut max_tp = 0;
        let top_chain = Antichain::from_elem(Top);

        // structure is not join compatible
        let mut betas : HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize)>> = HashMap::new();
        let mut lhs_stash : HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>> = HashMap::new();

        let mut results = HashMap::new();

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices.clone());
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices.clone());

        let output_stream = ternary_frontier(self, data_stream, time_stream, "base_join_once", lhs_pact, rhs_pact, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for _ in time_vec.drain(..) {
                            if tp >= max_tp {
                                // update max_tp reference
                                max_tp = tp;

                                if lhs_stash.contains_key(&tp) {
                                    let lhs = lhs_stash.get_mut(&tp).unwrap();
                                    for (lhs_key, lhs_non_keys) in lhs.iter() {
                                        if let Some(tmp) = betas.get(lhs_key) {
                                            let mut res = Vec::with_capacity(tmp.len());
                                            for lhs_non_key in lhs_non_keys {
                                                for rhs_key in tmp.keys() {
                                                    let x = join_matching_tuples(&lhs_key, lhs_non_key, lhs_key_indices.clone(), &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                                    res.push(x);
                                                }
                                            }
                                            results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                        }
                                    }
                                }
                            }
                        };
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                // stash the left hand side data and query for join results
                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time() {
                        data.swap(&mut lhs_vec);
                        max_tp = max(max_tp, *tp);
                        for tuple in lhs_vec.drain(..) {
                            let (key, non_key) = split_keys(tuple.clone(), &lhs_key_indices);
                            save_keyed_tuple(&key, &non_key, *tp, &mut lhs_stash);

                            // join with rhs
                            if let Some(tmp) = betas.get(&key) {
                                for (rhs_key, (low, _)) in tmp {
                                    if tp >= low && tp <= &max_tp {
                                        let res = join_matching_tuples(&key, &non_key, lhs_key_indices.clone(), &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                        results.entry(*tp).or_insert(Vec::new()).push(res);
                                    }
                                }
                            }
                        };
                        notificator.notify_at(time.delayed(&time.time()));
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                // only update betas without sending results
                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            if tp > max_tp {
                                for tmp_tp in max_tp+1..tp+1 {
                                    if let Some(lhs_res) = lhs_stash.get(&tmp_tp) {
                                        for (lhs_key, lhs_non_keys) in lhs_res {
                                            if let Some(beta) = betas.get(lhs_key) {
                                                let mut res = Vec::with_capacity(lhs_non_keys.len());
                                                for (rhs_key, tup) in beta {
                                                    if tup.1.clone() < tmp_tp {
                                                        for lhs_non_key in lhs_non_keys {
                                                            let x = join_matching_tuples(&lhs_key, lhs_non_key, lhs_key_indices.clone(),
                                                                                         &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                                            res.push(x);
                                                        }
                                                    }
                                                }
                                                results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                            }
                                        }
                                    }
                                }
                            }

                            max_tp = max(max_tp, tp);
                            let (key, non_keys) = split_keys(tuple.clone(), &rhs_key_indices);
                            let range = if let Some(tmp) = betas.get_mut(&key) {
                                if let Some(tup) = tmp.get_mut(&tuple) {
                                    if tp < tup.0 {
                                        tup.0 = tp;
                                        Some(tp..tup.0)
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            } else {
                                betas.insert(key.clone(), HashMap::from([(tuple.clone(), (tp, max_tp))]));
                                Some(tp..max_tp+1)
                            };

                            // join with lhs
                            if let Some(ran) = range {
                                for i in ran {
                                    if let Some(tmp_res) = lhs_stash.get(&i) {
                                        if let Some(tmp) = tmp_res.get(&key) {
                                            let mut res = Vec::with_capacity(tmp.len());
                                            for lhs_non_key in tmp {
                                                let x = join_matching_tuples(&key, lhs_non_key, lhs_key_indices.clone(), &non_keys);
                                                res.push(x);
                                            }
                                            results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        // clean stash
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }
                        lhs_stash.remove(&tp);
                    }
                });

                if [rhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }
}

fn common_bound_variables(fst: Vec<String>, snd: Vec<String>, ) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = fst.clone();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone().into_iter().enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter().enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        // First columns will be the common ones
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });

    for s in snd {
        if !new_var_name_order.contains(&s) {
            new_var_name_order.push(s)
        }
    }

    (new_var_name_order, lhs_key_indices, rhs_key_indices)
}

fn save_keyed_tuple(key: &Vec<Constant>, non_key: &Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>, ) {
    stash.entry(time).or_insert_with(|| HashMap::with_capacity(16)).entry(key.clone())
        .or_insert_with(|| Vec::with_capacity(8)).push(non_key.clone());
}

fn save_tuple(tuple: Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    stash.entry(time).or_insert_with(||HashSet::with_capacity(8)).insert(tuple);
}

fn join_matching_tuples<D: Eq + Clone>(lhs_keys: &Vec<D>, lhs_non_keys: &Vec<D>, key_indices : Vec<usize>, rhs_non_keys: &Vec<D>) -> Vec<D> {
    let length = lhs_keys.len() + lhs_non_keys.len() + rhs_non_keys.len();
    let mut tup = Vec::with_capacity(length);

    for k in lhs_non_keys { tup.push(k.clone()) }
    for (val, index) in zip(lhs_keys, key_indices) { tup.insert(index, val.clone()) }
    for k in rhs_non_keys { tup.push(k.clone())}

    tup
}