use std::cmp::max;
use std::collections::{HashMap, HashSet};
use std::iter::zip;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::operators::{FrontierNotificator, Operator};
use crate::types::{Valuation, TDataTime};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::parser::formula_syntax_tree::Constant;
use crate::operators::non_temporal_shared_functions::split_keys_ref;
use crate::constants::calculate_hash;
use timely::dataflow::channels::pact::Exchange;
use timely::progress::Antichain;

pub trait RelationalOperators<G: Scope<Timestamp = TDataTime>> {
    fn join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, Valuation>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn join_equal_attrs(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, Valuation>,
        attrs: &Vec<String>
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn union(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, Valuation>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn union_equal_attrs(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, Valuation>,
        attrs: &Vec<String>
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn anti_join(
        &self,
        visitor: &mut usize,
        rhs_stream: &Stream<G, Valuation>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Valuation>);
}

impl<G: Scope<Timestamp = TDataTime>> RelationalOperators<G> for Stream<G, Valuation> {
    fn join(&self, visitor: &mut usize, rhs_stream: &Stream<G, Valuation>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;

        //println!("LHS {:?}\nRHS {:?}", lhs_attrs, rhs_attrs);

        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // data structures
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let top_chain = Antichain::from_elem(Top);


        // Key distribution for internal partition
        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        // todo conserve lhs or rhs

        let output_stream =
            self.binary_frontier(&rhs_stream, lhs_pact, rhs_pact, "Join", |_, _| {
                let mut notificator = FrontierNotificator::new();

                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            for tuple in vector1.drain(..) {
                                println!("  @{tp} LHS {:?}", tuple);
                                let (key, non_key) = split_keys(tuple.clone(), &lhs_key_indices);
                                save_keyed_tuple(&key, &non_key, *tp, &mut lhs_stash);
                                join_with_original_order(key, non_key, lhs_key_indices.clone(), *tp, &rhs_stash, true).into_iter().for_each(|t| {
                                    output.session(&time).give(t)
                                });
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            println!("LHS Top join");
                            output.session(&time).give(vec![]);
                        }
                    });

                    rhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector2);
                            for tuple in vector2.drain(..) {
                                println!("  @{tp} RHS {:?}", tuple);
                                let (key, non_key) = split_keys(tuple.clone(), &rhs_key_indices);
                                save_keyed_tuple(&key, &non_key, *tp, &mut rhs_stash);
                                join_with_original_order(key, non_key, lhs_key_indices.clone(), *tp, &lhs_stash, false).into_iter().for_each(|t| {
                                    output.session(&time).give(t)
                                });
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            println!("RHS Top join");
                            output.session(&time).give(vec![]);
                        }
                    });

                    notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                        if let TimePoint(tp) = time.time().clone() {
                            let _ = lhs_stash.remove(&tp);
                            let _ = rhs_stash.remove(&tp);
                        }
                    });

                    if [lhs_input.frontier(), rhs_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                        println!("JOOOOOOIIINNNN")
                        //cap = None;
                    }
                }
            });

        (new_attrs, output_stream)
    }

    fn join_equal_attrs(&self, visitor: &mut usize, rhs_stream: &Stream<G, Valuation>, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let mut lhs_stash: HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();
        let mut rhs_stash: HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let keys: Vec<usize> = (0..attrs.len()).collect();

        // Key distribution for internal partition
        let lhs_pact = key_exchange_non_temporal!(keys);
        let rhs_pact = key_exchange_non_temporal!(keys);

        let output_stream =
            self.binary_notify(
                &rhs_stream, lhs_pact, rhs_pact, "Equal Attributes Join", None,
                move |lhs_input, rhs_input, output, notificator| {
                    lhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            for tuple in vector1.drain(..) {
                                //println!("  @{tp} LHS {:?}", tuple);
                                lhs_stash.entry(*tp).or_insert_with(|| HashSet::new()).insert(tuple.clone());
                                if let Some(rhs_vals) = rhs_stash.get(tp) {
                                    if rhs_vals.contains(&tuple) {
                                        output.session(&time).give(tuple)
                                    }
                                }
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    rhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector2);
                            for tuple in vector2.drain(..) {
                                //println!("  @{tp} RHS {:?}", tuple);
                                rhs_stash.entry(*tp).or_insert_with(|| HashSet::new()).insert(tuple.clone());
                                if let Some(lhs_vals) = lhs_stash.get(tp) {
                                    if lhs_vals.contains(&tuple) {
                                        output.session(&time).give(tuple)
                                    }
                                }
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    while let Some((cap, _tp)) = notificator.next() {
                        if let TimePoint(tp) = cap.time() {
                            let _ = lhs_stash.remove(&tp);
                            let _ = rhs_stash.remove(&tp);
                        }
                    }
                });

        (attrs.clone(), output_stream)
    }

    fn union(&self, visitor: &mut usize, rhs_stream: &Stream<G, Valuation>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let (_new_attr_order, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let is_equal_key = lhs_attrs == rhs_attrs;

        let mut acc_data = HashMap::new();
        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let output_stream =
            self.binary_notify(
                &rhs_stream, lhs_pact, rhs_pact, "Union", None,
                move |lhs_input, rhs_input, output, notificator| {
                    lhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            for tuple in vector1.drain(..) {
                                let entry = acc_data.entry(*tp).or_insert_with(|| HashSet::with_capacity(8));
                                if !entry.contains(&tuple) {
                                    output.session(&time).give(tuple.clone());
                                    entry.insert(tuple);
                                }
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    rhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector2);
                            for tuple in vector2.drain(..) {
                                let ordered_tuple = if is_equal_key { tuple } else { reorder_attributes(tuple, &rhs_key_indices) };
                                let entry = acc_data.entry(*tp).or_insert_with(|| HashSet::with_capacity(8));
                                if !entry.contains(&ordered_tuple) {
                                    output.session(&time).give(ordered_tuple.clone());
                                    entry.insert(ordered_tuple);
                                }
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    while let Some((cap, _tp)) = notificator.next() {
                        if let TimePoint(tp) = cap.time() {
                            let _ = acc_data.remove(&tp);
                        }
                    }
                },
            );

        (lhs_attrs.clone(), output_stream)
    }

    fn union_equal_attrs(&self, visitor: &mut usize, rhs_stream: &Stream<G, Valuation>, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let keys: Vec<usize> = (0..attrs.len()).collect();

        let mut acc_data = HashMap::new();
        let lhs_pact = key_exchange_non_temporal!(keys);
        let rhs_pact = key_exchange_non_temporal!(keys);
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let output_stream = self.binary_frontier(&rhs_stream, lhs_pact, rhs_pact, "Equal Attributes Union", |_,_| {
            let mut notificator = FrontierNotificator::new();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time() {
                        data.swap(&mut vector1);
                        for tuple in vector1.drain(..) {
                            //println!("  @{tp} LHS {:?}", tuple);
                            let entry = acc_data.entry(*tp).or_insert_with(|| HashSet::with_capacity(4));
                            if !entry.contains(&tuple) {
                                output.session(&time).give(tuple.clone());
                                entry.insert(tuple);
                            }
                        };
                        notificator.notify_at(time.delayed(&time.time()));
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time() {
                        data.swap(&mut vector2);
                        for tuple in vector2.drain(..) {
                            //println!("  @{tp} RHS {:?}", tuple);
                            let entry = acc_data.entry(*tp).or_insert_with(|| HashSet::with_capacity(4));
                            if !entry.contains(&tuple) {
                                output.session(&time).give(tuple.clone());
                                entry.insert(tuple);
                            }
                        };
                        notificator.notify_at(time.delayed(&time.time()));
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        let _ = acc_data.remove(&tp);
                    }
                });
            }
        });

        (attrs.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &Stream<G, Valuation>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let (_, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices);
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices);

        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();

        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();

        let output_stream = self.binary_frontier(&rhs_stream, lhs_pact, rhs_pact,
            "Anti Join", move |_,_| {
                let mut notificator = FrontierNotificator::new();
                let mut beta_notificator = FrontierNotificator::new();
                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            for tuple in vector1.drain(..) {
                                save_tuple(tuple, *tp, &mut lhs_stash);
                            };
                            notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    rhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector2);
                            for tuple in vector2.drain(..) {
                                save_tuple(tuple, *tp, &mut rhs_stash);
                            }
                            notificator.notify_at(time.delayed(&time.time()));
                            beta_notificator.notify_at(time.delayed(&time.time()));
                        } else {
                            output.session(&time).give(vec![]);
                        }
                    });

                    // for each beta advancement output each a for the same epoch
                    beta_notificator.for_each(&[rhs_input.frontier()], |cap, _| {
                        if let TimePoint(tp) = cap.time() {
                            let lhs = lhs_stash.remove(&tp).unwrap_or_default();
                            let default_set = HashSet::new();
                            let rhs = rhs_stash.get(&tp).unwrap_or(&default_set);

                            if !lhs.is_empty() && !rhs.is_empty() {
                                for x in anti_join_difference(lhs, rhs, lhs_key_indices.clone(), rhs_key_indices.clone()) {
                                    output.session(&cap).give(x)
                                }
                            } else if rhs.is_empty() {
                                for x in lhs {
                                    output.session(&cap).give(x)
                                }
                            }
                        }
                    });

                    notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |cap, _|{
                        if let TimePoint(tp) = cap.time() {
                            let lhs = lhs_stash.remove(&tp).unwrap_or_default();
                            let rhs = rhs_stash.remove(&tp).unwrap_or_default();

                            if !lhs.is_empty() && !rhs.is_empty() {
                                for x in anti_join_difference(lhs, &rhs, lhs_key_indices.clone(), rhs_key_indices.clone()) {
                                    output.session(&cap).give(x)
                                }
                            } else if rhs.is_empty() {
                                for x in lhs {
                                    output.session(&cap).give(x)
                                }
                            }
                        }
                    });
                }
            });

        (lhs_attrs.clone(), output_stream)
    }

}

fn save_keyed_tuple(key: &Vec<Constant>, non_key: &Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>, ) {
    stash.entry(time).or_insert_with(|| HashMap::with_capacity(16)).entry(key.clone())
        .or_insert_with(|| Vec::with_capacity(8)).push(non_key.clone());
}

fn save_tuple(tuple: Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    stash.entry(time).or_insert_with(||HashSet::with_capacity(8)).insert(tuple);
}

fn join_with_original_order(key: Vec<Constant>, non_key: Vec<Constant>, key_indices: Vec<usize>, time: usize, stash: &HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>, is_lhs: bool) -> Vec<Vec<Constant>> {
    let mut joined_tuples = Vec::new();
    if let Some(ohs_timed_data) = stash.get(&time) {
        if let Some(ohs_non_keys) = ohs_timed_data.get(&key) {
            if is_lhs {
                ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                    let joined_tuple = join_matching_tuples(&key, &non_key, key_indices.clone(), &ohs_non_key);
                    joined_tuples.push(joined_tuple)
                });
            } else {
                ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                    let joined_tuple = join_matching_tuples(&key, &ohs_non_key, key_indices.clone(), &non_key);
                    joined_tuples.push(joined_tuple)
                });
            }
        }
    }
    joined_tuples
}

pub fn join_matching_tuples<D: Eq + Clone>(lhs_keys: &Vec<D>, lhs_non_keys: &Vec<D>, key_indices : Vec<usize>, rhs_non_keys: &Vec<D>) -> Vec<D> {
    let length = lhs_keys.len() + lhs_non_keys.len() + rhs_non_keys.len();
    let mut tup = Vec::with_capacity(length);

    for k in lhs_non_keys { tup.push(k.clone()) }
    for (val, index) in zip(lhs_keys, key_indices) { tup.insert(index, val.clone()) }
    for k in rhs_non_keys { tup.push(k.clone())}

    tup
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

fn reorder_attributes(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut keys = Vec::with_capacity(indices.len());
    indices.iter().for_each(|i| {
        if let Some(elem) = tuple.get(*i) {
            keys.push((*elem).clone());
        }
    });
    keys
}

fn anti_join_difference(lhs: HashSet<Vec<Constant>>, rhs: &HashSet<Vec<Constant>>, lhs_keys: Vec<usize>, rhs_keys: Vec<usize>, ) -> Vec<Vec<Constant>> {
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