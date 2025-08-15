use std::cmp::max;
use std::collections::HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::SafeCleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{MergedConnectiveNestedStash, MergedConnectiveStash, operator_typ_to_state_cleaner, unfold_operator_typ, unfold_operator_typ_nested};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{common_bound_variables, join_matching_tuples, JoinWithSide};
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::{TimePoint, Top};

pub trait MergedJoinOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_join_operator(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);

    fn merged_join_operator_eq_attrs(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedJoinOperator<G> for MonitorStream<G> {
    fn merged_join_operator(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>) {
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) = unfold_operator_typ_nested(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) = unfold_operator_typ_nested(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Join",move |capability, _| {
            let mut cap = Some(capability);
            let top_chain = Antichain::from_elem(Top);
            let mut notificator = NotificatorWithMemory::init();

            let mut highest_tp = 0usize;
            let mut lhs_state_cleaner = operator_typ_to_state_cleaner(lhs_operator, options.clone());
            let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());

                    let tp = time.time().unwrap();
                    highest_tp = max(highest_tp, tp);
                    let ts = data.pop().unwrap();
                    obs_seq.insert(tp, ts);

                    // time update lhs
                    if let Some(relevant_range) = lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp) {
                        lhs_state.iter_mut().for_each(|(key, alphas)| {
                            alphas.iter_mut().for_each(|(non_key, alpha)| {
                                let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                join_with_ohs(key, non_key, vals, rhs_key_indices.clone(), Lhs, &mut rhs_state)
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        transmission_ranges_to_result(tup, val, &mut results);
                                    });
                            });
                        });
                    }

                    // time update rhs
                    if let Some(relevant_range) = rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp) {
                        rhs_state.iter_mut().for_each(|(key, alphas)| {
                            alphas.iter_mut().for_each(|(non_key, alpha)| {
                                let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                join_with_ohs(key, non_key, vals, lhs_key_indices.clone(), Rhs, &mut lhs_state)
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        transmission_ranges_to_result(tup, val, &mut results);
                                    });
                            });
                        });
                    }
                });

                lhs_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (tuple, sats) in transmission_vector {
                            let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                            if !lhs_state.contains_key(&key) {
                                lhs_state.insert(key.clone(),HashMap::from([(non_key.clone(), lhs_constructor(lhs_interval))]));
                            } else {
                                let inner = lhs_state.get_mut(&key).unwrap();
                                if !inner.contains_key(&non_key) {
                                    inner.insert(non_key.clone(), lhs_constructor(lhs_interval));
                                }
                            }

                            let pseq = lhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();

                            let vals = pseq.insert_into(sats, &mut obs_seq);
                            join_with_ohs(&key, &non_key, vals, lhs_key_indices.clone(), Lhs, &mut rhs_state)
                                .into_iter()
                                .for_each(|(tup, val)| {
                                    transmission_ranges_to_result(tup, val, &mut results);
                                });

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if let Some(tp) = rhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], rhs_interval, &mut obs_seq) {
                    rhs_state.retain(|_, inner| {
                        inner.retain(|_, seq| {
                            CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut rhs_state_cleaner)
                        });
                        !inner.is_empty()
                    })
                }

                rhs_input.for_each(|time, data| {
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (tuple, sats) in transmission_vector {
                            let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                            if !rhs_state.contains_key(&key) {
                                rhs_state.insert(key.clone(),HashMap::from([(non_key.clone(), rhs_constructor(rhs_interval))]));
                            } else {
                                let inner = rhs_state.get_mut(&key).unwrap();
                                if !inner.contains_key(&non_key) {
                                    inner.insert(non_key.clone(), rhs_constructor(rhs_interval));
                                }
                            }

                            let pseq = rhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();

                            let vals = pseq.insert_into(sats, &mut obs_seq);
                            join_with_ohs(&key, &non_key, vals, lhs_key_indices.clone(), Rhs, &mut lhs_state)
                                .into_iter()
                                .for_each(|(tup, val)| {
                                    transmission_ranges_to_result(tup, val, &mut results);
                                });

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if let Some(tp) = lhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], lhs_interval, &mut obs_seq) {
                    lhs_state.retain(|_, inner| {
                        inner.retain(|_, seq| {
                            CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut lhs_state_cleaner)
                        });
                        !inner.is_empty()
                    });
                }

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                if let Some(tp) = notificator.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                        if let Some(capability) = cap.as_mut() { capability.downgrade(&TimePoint(tp+1)); }
                    }
                }

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }

    fn merged_join_operator_eq_attrs(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) = unfold_operator_typ(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) = unfold_operator_typ(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());

        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Join Eq Attributes",move |capability, _| {
            let mut cap = Some(capability);
            let top_chain = Antichain::from_elem(Top);
            let mut notificator = NotificatorWithMemory::init();

            let mut highest_tp = 0usize;
            let mut lhs_state_cleaner = operator_typ_to_state_cleaner(lhs_operator, options.clone());
            let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());

                    let tp = time.time().unwrap();
                    highest_tp = max(highest_tp, tp);
                    let ts = data.pop().unwrap();
                    obs_seq.insert(tp, ts);

                    if let Some(relevant_range) = lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp) {
                        lhs_state.iter_mut().for_each(|(key, alpha)| {
                            let (old_min, old_max, old_n) = alpha.get_min_max_len();
                            let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                            let (new_min, new_max, new_n) = alpha.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                            let val = join_with_ohs_eq(key, vals, &mut rhs_state);
                            for (k, v) in val { transmission_ranges_to_result(k, v, &mut results); }
                        });

                    }

                    // time update rhs
                    if let Some(relevant_range) = rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp) {
                        rhs_state.iter_mut().for_each(|(key, alpha)| {
                            let (old_min, old_max, old_n) = alpha.get_min_max_len();
                            let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                            let (new_min, new_max, new_n) = alpha.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                            let val = join_with_ohs_eq(key, vals, &mut lhs_state);
                            for (k, v) in val { transmission_ranges_to_result(k, v, &mut results); }
                        });
                    }
                });

                lhs_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (key, sats) in transmission_vector {
                            if !lhs_state.contains_key(&key) {
                                lhs_state.insert(key.clone(),lhs_constructor(lhs_interval));
                            }

                            let pseq = lhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();

                            let val = join_with_ohs_eq(&key, pseq.insert_into(sats, &mut obs_seq), &mut rhs_state);
                            for (k, v) in val { transmission_ranges_to_result(k, v, &mut results); }

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if let Some(tp) = rhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], rhs_interval, &mut obs_seq) {
                    rhs_state.retain(|_, seq| {
                        CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut rhs_state_cleaner)
                    });
                }

                rhs_input.for_each(|time, data| {
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (key, sats) in transmission_vector {
                            if !rhs_state.contains_key(&key) {
                                rhs_state.insert(key.clone(),rhs_constructor(rhs_interval));
                            }

                            let pseq = rhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();

                            let val = join_with_ohs_eq(&key, pseq.insert_into(sats, &mut obs_seq), &mut lhs_state);
                            for (k, v) in val { transmission_ranges_to_result(k, v, &mut results); }

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if let Some(tp) = lhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], lhs_interval, &mut obs_seq) {
                    lhs_state.retain(|_, seq| {
                        CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut lhs_state_cleaner)
                    });
                }

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                if let Some(tp) = notificator.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                        if let Some(capability) = cap.as_mut() { capability.downgrade(&TimePoint(tp+1)); }
                    }
                }

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream)
    }
}

fn join_with_ohs(key: &Vec<Constant>, non_key: &Vec<Constant>, ranges: Vec<TransmissionRange>, key_indices: Vec<usize>, join_with: JoinWithSide, stash: &mut MergedConnectiveNestedStash) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if ranges.is_empty() || !stash.contains_key(key) { return vec![] }
    let inner_stash = stash.get_mut(key).unwrap() ;

    inner_stash.into_iter().flat_map(|(ohs_non_key, sats_seq)| {
        let sub_res = sats_seq.join_wrapper(&ranges);
        if sub_res.is_empty() { None } else {
            let (v1,v2) = if join_with == Lhs { (non_key, ohs_non_key) } else { (ohs_non_key, non_key) };
            let key = join_matching_tuples(&key, v1, key_indices.clone(), v2);
            Some((key, sub_res))
        }
    }).collect()
}

fn join_with_ohs_eq(key: &Vec<Constant>, ranges: Vec<TransmissionRange>, stash: &mut MergedConnectiveStash) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if ranges.is_empty() || !stash.contains_key(key) { return vec![] }

    let sats_seq = stash.get_mut(key).unwrap();
    let sub_res = sats_seq.join_wrapper(&ranges);
    if sub_res.is_empty() { vec![] } else {
        vec![(key.clone(), sub_res)]
    }
}