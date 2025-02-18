use std::cmp::max;
use std::collections::{HashMap, HashSet};
use std::iter::zip;
use timely::dataflow::{Scope};
use timely::dataflow::operators::{FrontierNotificator, Operator};
use crate::types::{Valuation, TDataTime, TransmissionRange};
use crate::types::TDataTime::{TimePoint};
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::channels::pact::{Pipeline};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{init_satisfaction_sequence, SatisfactionSequence};
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};

pub trait RelationalOperators<G: Scope<Timestamp = TDataTime>> {
    fn join(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<G>);

    fn join_equal_attrs(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        attrs: &Vec<String>
    ) -> (Vec<String>, MonitorStream<G>);

    fn union(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<G>);

    fn union_equal_attrs(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        attrs: &Vec<String>
    ) -> (Vec<String>, MonitorStream<G>);

    fn anti_join(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<G>);

    fn anti_join_equal_attrs(
        &self,
        visitor: &mut usize,
        rhs_stream: &MonitorStream<G>,
        attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<G>);
}


impl<G: Scope<Timestamp = TDataTime>> RelationalOperators<G> for MonitorStream<G> {
    fn join(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        // data structures
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // shared-key -> non-key -> SatisfactionSequence
        let mut lhs_stash : HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>> = HashMap::with_capacity(8);
        let mut rhs_stash : HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>> = HashMap::with_capacity(8);

        let output_stream =
            self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Join", |_, _| {
                let mut notificator = FrontierNotificator::default();
                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        for transmission_type in data.drain(..) {
                            for (lhs_key, ranges) in transmission_type {
                                let (key, non_key) = split_keys(lhs_key.clone(), &lhs_key_indices);
                                let tmp_res = insert_into_stash(key.clone(), non_key.clone(), ranges, &mut lhs_stash);
                                let join_res = join_with_stash(key, non_key, tmp_res, lhs_key_indices.clone(),Lhs, &mut rhs_stash);
                                if !join_res.is_empty() { output.session(&time).give(join_res); }
                            }
                        }
                        notificator.notify_at(time.delayed(&time.time()));
                    });

                    rhs_input.for_each(|time, data| {
                        for transmission_type in data.drain(..) {
                            for (rhs_key, ranges) in transmission_type {
                                let (key, non_key) = split_keys(rhs_key.clone(), &rhs_key_indices);
                                let tmp_res = insert_into_stash(key.clone(), non_key.clone(), ranges, &mut rhs_stash);
                                let join_res = join_with_stash(key, non_key, tmp_res, lhs_key_indices.clone(),Rhs, &mut lhs_stash);
                                if !join_res.is_empty() { output.session(&time).give(join_res); }
                            }
                        }
                        notificator.notify_at(time.delayed(&time.time()));
                    });

                    notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                        if let TimePoint(tp) = time.time().clone() {
                            lhs_stash.retain(|_outer, mapping| {
                                mapping.retain(|_inner, sats| { !sats.clean_up_to(tp) });
                                !mapping.is_empty()
                            });

                            rhs_stash.retain(|_outer, mapping| {
                                mapping.retain(|_inner, sats| { !sats.clean_up_to(tp) });
                                !mapping.is_empty()
                            });
                        }
                    });
                }
            });
        (new_attrs, output_stream)
    }

    fn join_equal_attrs(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut lhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::with_capacity(8);
        let mut rhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::with_capacity(8);

        // Key distribution for internal partition
        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Equal Attributes Join", |_,_| {
            let mut notificator = FrontierNotificator::default();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    println!("LHS\n  @{:?} => data {:?}", time.time(), data);
                    for transmission_type in data.drain(..) {
                        for (key, sats) in transmission_type {
                            let tmp_res = lhs_stash.entry(key.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            println!("\nKey {:?} => Lhs {:?}", key, tmp_res);
                            let join_res = join_with_stash_equal_key(key, tmp_res, &mut rhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give(join_res);
                            }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    println!("RHS\n  @{:?} => data {:?}", time.time(), data);
                    for transmission_type in data.drain(..) {
                        for (key, sats) in transmission_type {
                            let tmp_res = rhs_stash.entry(key.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            println!("\nKey {:?} => Rhs {:?}", key, tmp_res);
                            let join_res = join_with_stash_equal_key(key, tmp_res, &mut lhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give(join_res);
                            }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        lhs_stash.retain(|_outer, sats| {
                            !sats.clean_up_to(tp)
                        });

                        rhs_stash.retain(|_outer, sats| {
                            !sats.clean_up_to(tp)
                        });
                    }
                });
            }
        });

        (attrs.clone(), output_stream)
    }

    fn union(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let rhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).2;
        let mut stash : HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::with_capacity(8);

        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Union", |_,_| {
            let mut notificator = FrontierNotificator::default();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    for transmission_type in data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    for transmission_type in data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
                            let res = stash.entry(ordered_tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(ordered_tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        stash.retain(|_outer, sats| { !sats.clean_up_to(tp) });
                    }
                });
            }
        });

        (lhs_attrs.clone(), output_stream)
    }

    fn union_equal_attrs(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut stash : HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::with_capacity(8);

        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Equal Attributes Union", |_,_| {
            let mut notificator = FrontierNotificator::default();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    for transmission_type in data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    for transmission_type in data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        stash.retain(|_outer, sats| { !sats.clean_up_to(tp) });
                    }
                });
            }
        });

        (attrs.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, ) -> (Vec<String>, MonitorStream<G>) {
        /*
        *visitor = visitor.clone() + 1;
        let (_, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // todo when receiving lhs check frontier behind beta output on the flight
        // not eager enough, needs capability

        // store

        let mut lhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::new();
        let mut rhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::new();

        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Anti Join", move |_capability,_| {
                let mut notificator = FrontierNotificator::default();
                let mut beta_notificator = FrontierNotificator::default();

                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        for transmision_type in data.drain(..) {
                            for (tuple, sats) in transmision_type {
                                //let _ =
                            }
                        }

                        notificator.notify_at(time.delayed(&time.time()));
                        beta_notificator.notify_at(time.delayed(&time.time()));
                    });

                    rhs_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            for tuple in data.drain(..) {
                                save_tuple(tuple, *tp, &mut rhs_stash);
                            }
                            notificator.notify_at(time.delayed(&time.time()));
                            beta_notificator.notify_at(time.delayed(&time.time()));
                        }
                    });

                    rhs_input.frontier().frontier().as_option();

                    // for each beta advancement output each a for the same epoch
                    beta_notificator.for_each(&[rhs_input.frontier()], |time, _| {
                        if let TimePoint(tp) = time.time() {
                            let lhs = lhs_stash.remove(&tp).unwrap_or_default();
                            let default_set = HashSet::new();
                            let rhs = rhs_stash.get(&tp).unwrap_or(&default_set);

                            if !lhs.is_empty() && !rhs.is_empty() {
                                for x in anti_join_difference(lhs, rhs, lhs_key_indices.clone(), rhs_key_indices.clone()) {
                                    output.session(&time).give(x)
                                }
                            } else if rhs.is_empty() {
                                for x in lhs {
                                    output.session(&time).give(x)
                                }
                            }
                        }
                    });

                    notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _|{
                        if let TimePoint(tp) = time.time() {
                            let lhs = lhs_stash.remove(&tp).unwrap_or_default();
                            let rhs = rhs_stash.remove(&tp).unwrap_or_default();

                            if !lhs.is_empty() && !rhs.is_empty() {
                                for x in anti_join_difference(lhs, &rhs, lhs_key_indices.clone(), rhs_key_indices.clone()) {
                                    output.session(&time).give(x)
                                }
                            } else if rhs.is_empty() {
                                for x in lhs {
                                    output.session(&time).give(x)
                                }
                            }
                        }
                    });
                }
            });

        (lhs_attrs.clone(), output_stream)*/
        todo!()
    }

    fn anti_join_equal_attrs(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        todo!()
    }
}

fn save_tuple(tuple: Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    stash.entry(time).or_insert_with(||HashSet::with_capacity(8)).insert(tuple);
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

fn anti_join_difference(lhs: HashSet<Vec<Constant>>, rhs: &HashSet<Vec<Constant>>, lhs_keys: Vec<usize>, rhs_keys: Vec<usize>) -> Vec<Vec<Constant>> {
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

#[derive(PartialEq)]
enum JoinWithSide { Lhs, Rhs }

fn insert_into_stash(key: Vec<Constant>, non_key: Vec<Constant>, input_ranges: Vec<TransmissionRange>, stash: &mut HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>>) -> Vec<TransmissionRange> {
    let inner_map = stash.entry(key).or_insert_with(HashMap::new);
    inner_map.entry(non_key).or_insert_with(|| init_satisfaction_sequence()).insert(input_ranges)
}

fn join_with_stash(key: Vec<Constant>, non_key: Vec<Constant>, input_ranges: Vec<TransmissionRange>, key_indices: Vec<usize>, join_with: JoinWithSide, stash: &mut HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>>) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if input_ranges.is_empty() || !stash.contains_key(&key) { return vec![] }

    let inner_stash = stash.get_mut(&key).unwrap() ;
    // iterate over inner_stash and produce all possible tuples
    let mut res = Vec::new();
    for (ohs_non_key, sats_seq) in inner_stash {
        let sub_res = sats_seq.join(&input_ranges);
        if !sub_res.is_empty() {
            let (v1,v2) = if join_with == Lhs { (&non_key, ohs_non_key) } else { (ohs_non_key, &non_key) };
            let key = join_matching_tuples(&key, v1, key_indices.clone(), v2);
            res.push((key, sub_res))
        }
    }

    res
}

fn join_with_stash_equal_key(key: Vec<Constant>, input_ranges: Vec<TransmissionRange>, stash: &mut HashMap<Valuation, Box<dyn SatisfactionSequence>>) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if input_ranges.is_empty() || !stash.contains_key(&key) { return vec![] }
    let result = stash.get_mut(&key).unwrap().join(&input_ranges);
    if !result.is_empty() { vec![(key, result)] } else { vec![] }
}
