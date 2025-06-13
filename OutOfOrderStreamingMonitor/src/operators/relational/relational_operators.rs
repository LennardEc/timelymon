use std::collections::{HashMap, HashSet};
use std::iter::zip;
use timely::dataflow::{Scope};
use timely::dataflow::operators::{FrontierNotificator, Operator};
use crate::types::{Valuation, TDataTime, TransmissionRange, flatten_transmission_ranges};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::channels::pact::{Pipeline};
use timely::progress::Antichain;
use crate::building_blocks::minimal_capability_retainer::{MinimalCapabilityRetainer, MinimalCapabilityRetainerData};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta, init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{init_satisfaction_sequence, SatisfactionSequence};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{AllElapsed, ElapsedUpTo, NoneElapsed};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::types::TransmissionRange::Single;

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

    fn cross_product(&self,
    visitor: &mut usize,
    rhs_stream: &MonitorStream<G>,
    lhs_attrs: &Vec<String>,
    rhs_attrs: &Vec<String>,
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
                let mut notificator = FrontierNotificator::new();
                let mut lhs_data = Vec::new();
                let mut rhs_data = Vec::new();

                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        data.swap(&mut lhs_data);
                        for transmission_type in lhs_data.drain(..) {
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
                        data.swap(&mut rhs_data);
                        for transmission_type in rhs_data.drain(..) {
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
                            /*lhs_stash.retain(|_outer, mapping| {
                                mapping.retain(|_inner, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
                                !mapping.is_empty()
                            });

                            rhs_stash.retain(|_outer, mapping| {
                                mapping.retain(|_inner, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
                                !mapping.is_empty()
                            });*/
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
            let mut notificator = FrontierNotificator::new();
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    data.swap(&mut lhs_data);
                    for transmission_type in lhs_data.drain(..) {
                        for (key, sats) in transmission_type {
                            let tmp_res = lhs_stash.entry(key.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            let join_res = join_with_stash_equal_key(key, tmp_res, &mut rhs_stash);
                            if !join_res.is_empty() { output.session(&time).give(join_res); }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut rhs_data);
                    for transmission_type in rhs_data.drain(..) {
                        for (key, sats) in transmission_type {
                            let tmp_res = rhs_stash.entry(key.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            let join_res = join_with_stash_equal_key(key, tmp_res, &mut lhs_stash);
                            if !join_res.is_empty() { output.session(&time).give(join_res); }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        //lhs_stash.retain(|_outer, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
                        //rhs_stash.retain(|_outer, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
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
            let mut notificator = FrontierNotificator::new();
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    data.swap(&mut lhs_data);
                    for transmission_type in lhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut rhs_data);
                    for transmission_type in rhs_data.drain(..) {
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
                        //stash.retain(|_outer, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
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
            let mut notificator = FrontierNotificator::new();
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();
            move |lhs_input, rhs_input, output| {
                lhs_input.for_each(|time, data| {
                    data.swap(&mut lhs_data);
                    for transmission_type in lhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut rhs_data);
                    for transmission_type in rhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let res = stash.entry(tuple.clone()).or_insert_with(|| init_satisfaction_sequence()).insert(sats);
                            if !res.is_empty() { output.session(&time).give(vec![(tuple, res)]) }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                       // stash.retain(|_outer, sats| { CleanUp::Keep == sats.clean_up_to(tp) });
                    }
                });
            }
        });

        (attrs.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let lhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> = HashMap::new();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);
        let mut beta_frontier = NoneElapsed;

        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Anti Join", move |capability,_| {
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();

            move |lhs_input, rhs_input, output| {
                let tmp_beta_frontier = beta_frontier_to_info(rhs_input.frontier().frontier().as_option());
                //println!("Frontier {:?}", tmp_beta_frontier);
                lhs_input.for_each(|time, data| {
                    data.swap(&mut lhs_data);
                    for transmission_type in lhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let tmp_res = alpha_stash.entry(tuple.clone()).or_insert_with(|| init_anti_satisfaction_sequence_alpha()).insert_alpha(sats, tmp_beta_frontier);
                            if tmp_res.is_empty() { continue }

                            let beta_key = split_keys(tuple.clone(), &lhs_key_indices).0;
                            if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                let join_res = anti_sats_beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    if let Some(capas) = cap.as_mut() {
                                        let minimal = join_res.iter().map(|v| v.start()).min().unwrap();
                                        output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(tuple, join_res)])
                                    }
                                }
                            } else {
                                if let Some(capas) = cap.as_mut() {
                                    let minimal = tmp_res.iter().map(|v| v.start()).min().unwrap();
                                    output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(tuple, tmp_res)])
                                }
                            }
                        }
                    }

                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut rhs_data);
                    for transmission_type in rhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let _ = beta_stash.entry(tuple.clone()).or_insert_with(|| init_anti_satisfaction_sequence_beta()).insert_beta(sats);
                        }
                    }

                    notificator.notify_at(time.delayed(&time.time()));
                });

                if new_frontier(&mut beta_frontier, rhs_input.frontier().frontier().as_option()) {
                    //println!("####### Frontier {:?}", rhs_input.frontier().frontier());
                    for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                        let tmp_res = anti_sats_alpha.unpark_stashed_alphas(beta_frontier);
                        if tmp_res.is_empty() { continue }

                        let beta_key = split_keys(alpha_key.clone(), &lhs_key_indices).0;
                        if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                            let join_res = anti_sats_beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                if let Some(capas) = cap.as_mut() {
                                    let minimal = join_res.iter().map(|v| v.start()).min().unwrap();
                                    output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(alpha_key.clone(), join_res)])
                                }
                            }
                        } else {
                            if let Some(capas) = cap.as_mut() {
                                let minimal = tmp_res.iter().map(|v| v.start()).min().unwrap();
                                output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(alpha_key.clone(), tmp_res)])
                            }
                        }
                    }
                }

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        //alpha_stash.retain(|_, alpha_sats| { CleanUp::Keep == alpha_sats.clean_up_to(tp) });
                        //beta_stash.retain(|_, beta_sats| {  CleanUp::Keep == beta_sats.clean_up_to(tp) });

                        if let Some(capas) = cap.as_mut() { capas.downgrade(time.time()); }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    //println!("================ Final call");
                    for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                        let tmp_res = anti_sats_alpha.unpark_stashed_alphas(beta_frontier);
                        if tmp_res.is_empty() { continue }

                        let beta_key = split_keys(alpha_key.clone(), &lhs_key_indices).0;
                        if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                            let join_res = anti_sats_beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                if let Some(capas) = cap.as_mut() {
                                    let minimal = join_res.iter().map(|v| v.start()).min().unwrap();
                                    output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(alpha_key.clone(), join_res)])
                                }
                            }
                        } else {
                            if let Some(capas) = cap.as_mut() {
                                let minimal = tmp_res.iter().map(|v| v.start()).min().unwrap();
                                output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(alpha_key.clone(), tmp_res)])
                            }
                        }
                    }
                    cap = None;
                }
            }
        });

        (lhs_attrs.clone(), output_stream)
    }

    fn anti_join_equal_attrs(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut stash: HashMap<Valuation, (Box<dyn AntiSatisfactionSequenceAlpha>, Box<dyn AntiSatisfactionSequenceBeta>)> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);
        let mut beta_frontier = NoneElapsed;

        let output_stream = self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Anti Join", move |capability,_| {
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();

            move |lhs_input, rhs_input, output| {
                let tmp_beta_frontier = beta_frontier_to_info(rhs_input.frontier().frontier().as_option());
                lhs_input.for_each(|time, data| {
                    data.swap(&mut lhs_data);
                    for transmission_type in lhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            let (alpha, beta) = stash.entry(tuple.clone()).or_insert_with(|| (init_anti_satisfaction_sequence_alpha(), init_anti_satisfaction_sequence_beta()));
                            let tmp_res = alpha.insert_alpha(sats, tmp_beta_frontier);
                            if tmp_res.is_empty() { continue }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                if let Some(capas) = cap.as_mut() {
                                    let minimal = join_res.iter().map(|v| v.start()).min().unwrap();
                                    output.session(&capas.delayed(&TimePoint(minimal))).give(vec![(tuple, join_res)])
                                }
                            }
                        }
                    }
                    notificator.notify_at(time.delayed(&time.time()));
                });

                rhs_input.for_each(|time, data| {
                    data.swap(&mut rhs_data);
                    for transmission_type in rhs_data.drain(..) {
                        for (tuple, sats) in transmission_type {
                            //println!("RHS {:?} => {:?}", tuple, sats);
                            let (_, beta) = stash.entry(tuple.clone()).or_insert_with(|| (init_anti_satisfaction_sequence_alpha(), init_anti_satisfaction_sequence_beta()));
                            let _ = beta.insert_beta(sats);
                        }
                    }

                    notificator.notify_at(time.delayed(&time.time()));
                });

                if new_frontier(&mut beta_frontier, rhs_input.frontier().frontier().as_option()) {
                    for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                        let tmp_res = alpha.unpark_stashed_alphas(beta_frontier);
                        if tmp_res.is_empty() { continue }

                        let join_res = beta.anti_join(tmp_res);
                        if !join_res.is_empty() {
                            if let Some(capas) = cap.as_mut() {
                                output.session(&capas).give(vec![(alpha_key.clone(), join_res)])
                            }
                        }
                    }
                }

                notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        /*stash.retain(|_, (alpha_sats, beta_sats)| {
                            let alpha = alpha_sats.clean_up_to(tp);
                            let beta = beta_sats.clean_up_to(tp);
                            !(alpha == CleanUp::CleanUp && beta == CleanUp::CleanUp)
                        });*/

                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(time.time());
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    //println!("Final call");
                    for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                        let tmp_res = alpha.unpark_stashed_alphas(beta_frontier);
                        if tmp_res.is_empty() { continue }
                        //println!("In op {:?}", tmp_res);

                        let join_res = beta.anti_join(tmp_res);
                        if !join_res.is_empty() {
                            if let Some(capas) = cap.as_mut() {
                                output.session(&capas).give(vec![(alpha_key.clone(), join_res)])
                            }
                        }
                    }

                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream)
    }

    fn cross_product(&self, visitor: &mut usize, rhs_stream: &MonitorStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());

        let mut lhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::new();
        let mut rhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::new();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let output_stream =
            self.binary_frontier(&rhs_stream, Pipeline, Pipeline, "Cartesian Product", |_, _| {
                let mut minimal_capability = MinimalCapabilityRetainerData::init();
                let mut lhs_data = Vec::new();
                let mut rhs_data = Vec::new();
                move |lhs_input, rhs_input, output| {
                    lhs_input.for_each(|time, data| {
                        data.swap(&mut lhs_data);
                        for transmission_type in lhs_data.drain(..) {
                            for (lhs_key, ranges) in transmission_type {
                                for tp in flatten_transmission_ranges(ranges) {
                                    if lhs_stash.entry(tp).or_insert_with(|| HashSet::new()).insert(lhs_key.clone()) {
                                        if let Some(rhs_vals) = rhs_stash.get(&tp) {
                                            let mut res = Vec::with_capacity(rhs_vals.len());
                                            for rhs in rhs_vals {
                                                let mut x = lhs_key.clone();
                                                x.append(&mut rhs.clone());
                                                res.push(x)
                                            }

                                            rational_ranges_to_result_unsorted_unmerged(res, tp, &mut results);
                                        }
                                    }
                                }
                            }
                        }

                        minimal_capability.register_capability(time.retain());
                    });

                    rhs_input.for_each(|time, data| {
                        data.swap(&mut rhs_data);
                        for transmission_type in rhs_data.drain(..) {
                            for (rhs_key, ranges) in transmission_type {
                                for tp in flatten_transmission_ranges(ranges) {
                                    if rhs_stash.entry(tp).or_insert_with(|| HashSet::new()).insert(rhs_key.clone()) {
                                        if let Some(lhs_vals) = lhs_stash.get(&tp) {
                                            let mut res = Vec::with_capacity(lhs_vals.len());
                                            for lhs in lhs_vals {
                                                let mut x = lhs.clone();
                                                x.append(&mut rhs_key.clone());
                                                res.push(x)
                                            }
                                            rational_ranges_to_result_unsorted_unmerged(res, tp, &mut results);
                                        }
                                    }
                                }
                            }
                        }
                        minimal_capability.register_capability(time.retain());
                    });

                    // drain results use cap
                    if !results.is_empty() {
                        rational_sorted_merged_ranges(&mut results);
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&minimal_capability.get_capability().delayed(&TimePoint(lowest_tp))).give(send_result);
                    }

                    minimal_capability.reset();

                    /*notificator.for_each(&[lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                        if let TimePoint(tp) = time.time().clone() {
                            lhs_stash.retain(|stash_tp, _| {
                                !(*stash_tp <= tp)
                            });

                            rhs_stash.retain(|stash_tp, _| {
                                !(*stash_tp <= tp)
                            });
                        }
                    });*/
                }
            });

        (new_attrs, output_stream)
    }
}

pub fn join_matching_tuples<D: Eq + Clone>(lhs_keys: &Vec<D>, lhs_non_keys: &Vec<D>, key_indices : Vec<usize>, rhs_non_keys: &Vec<D>) -> Vec<D> {
    let length = lhs_keys.len() + lhs_non_keys.len() + rhs_non_keys.len();
    let mut tup = Vec::with_capacity(length);

    for k in lhs_non_keys { tup.push(k.clone()) }
    for (val, index) in zip(lhs_keys, key_indices) { tup.insert(index, val.clone()) }
    for k in rhs_non_keys { tup.push(k.clone())}

    tup
}

pub fn common_bound_variables(fst: Vec<String>, snd: Vec<String>, ) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = fst.clone();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.into_iter().enumerate()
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

#[derive(PartialEq)]
pub enum JoinWithSide { Lhs, Rhs }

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

fn beta_frontier_to_info(frontier: Option<&TDataTime>) -> BetaFrontierInfo {
    match frontier {
        None => { AllElapsed }
        Some(td) => {
            match td {
                TimePoint(tp) => {
                    if *tp == 0 { NoneElapsed } else { ElapsedUpTo(*tp-1) }
                }
                Top => { AllElapsed }
            }
        }
    }
}

fn new_frontier(prev_frontier: &mut BetaFrontierInfo, curr_frontier: Option<&TDataTime>) -> bool {
    match prev_frontier {
        AllElapsed => { false }
        NoneElapsed => {
            match curr_frontier {
                None => {
                    *prev_frontier = AllElapsed;
                    true
                }
                Some(curr_td) => {
                    match curr_td {
                        TimePoint(curr_tp) => {
                            if *curr_tp == 0 { false } else {
                                *prev_frontier = ElapsedUpTo(curr_tp-1);
                                true
                            }
                        }
                        Top => {
                            *prev_frontier = AllElapsed;
                            true
                        }
                    }
                }
            }
        }
        ElapsedUpTo(prev_tp) => {
            match curr_frontier {
                None => {
                    *prev_frontier = AllElapsed;
                    true
                }
                Some(curr_td) => {
                    match curr_td {
                        TimePoint(curr_tp) => {
                            if *curr_tp <= *prev_tp { false } else {
                                *prev_frontier = ElapsedUpTo(curr_tp-1);
                                true
                            }
                        }
                        Top => {
                            *prev_frontier = AllElapsed;
                            true
                        }
                    }
                }
            }
        }
    }
}

fn rational_ranges_to_result_unsorted_unmerged(tups: Vec<Valuation>, tps: usize, results: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    for tup in tups {
        results.entry(tup).or_insert_with(|| Vec::new()).push(Single(tps))
    }
}

fn rational_sorted_merged_ranges(results: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    for (_, vecs) in results.iter_mut() {
        merge_and_sort_ranges(vecs);
    }
}

fn merge_and_sort_ranges(ranges: &mut Vec<TransmissionRange>) {
    // Step 1: Sort the ranges by their start value
    ranges.sort_unstable_by(|a, b| a.start().cmp(&b.start()));

    // Step 2: Merge overlapping or bordering ranges
    let initial_capacity = (ranges.len() / 2).max(1);
    let mut merged_ranges : Vec<TransmissionRange> = Vec::with_capacity(initial_capacity);
    for range in ranges.clone() {
        if let Some(last) = merged_ranges.last_mut() {
            if range.start() <= last.end() + 1 {
                // Merge the ranges by updating the end value
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
            } else {
                // No overlap or adjacency, add the current range as a new entry
                merged_ranges.push(range);
            }
        } else {
            // First range, just add it
            merged_ranges.push(range);
        }
    }

    *ranges = merged_ranges;
}