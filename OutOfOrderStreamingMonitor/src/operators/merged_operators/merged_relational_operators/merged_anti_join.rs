use std::cmp::max;
use std::collections::HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::NoneElapsed;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::SafeCleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{MergedConnectiveAlpha, MergedConnectiveBeta, operator_typ_to_state_cleaner, unfold_anti_join_alpha, unfold_anti_join_beta};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{beta_frontier_to_info, common_bound_variables, new_frontier};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::{TimePoint, Top};

pub trait MergedAntiJoinOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_anti_join_operator(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);

    fn merged_anti_join_operator_eq_attrs(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedAntiJoinOperator<G> for MonitorStream<G> {
    fn merged_anti_join_operator(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        let lhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) = unfold_anti_join_alpha(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) = unfold_anti_join_beta(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Anti Join",move |capability, _| {
            let mut cap = Some(capability);
            let top_chain = Antichain::from_elem(Top);
            let mut notificator = NotificatorWithMemory::init();

            let mut beta_frontier = NoneElapsed;

            let mut highest_tp = 0usize;
            let mut lhs_state_cleaner = operator_typ_to_state_cleaner(lhs_operator, options.clone());
            let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);

            move |time_input, lhs_input,  rhs_input, output| {
                let tmp_beta_frontier = beta_frontier_to_info(rhs_input.frontier().frontier().as_option());
                time_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());

                    let tp = time.time().unwrap();
                    highest_tp = max(highest_tp, tp);
                    let ts = data.pop().unwrap();
                    obs_seq.insert(tp, ts);

                    if let Some(relevant_range) = lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp) {
                        for (key, alpha) in lhs_state.iter_mut() {
                            let (old_min, old_max, old_n) = alpha.get_min_max_len();
                            let vals = alpha.update_time_lhs(&mut obs_seq, relevant_range.clone(), tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                            if vals.is_empty() { continue }

                            let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                            let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                beta.anti_join_wrapper(vals)
                            } else { vals };

                            transmission_ranges_to_result(key.clone(), join_res, &mut results);
                        }
                    }

                    if let Some(relevant_range) = rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp) {
                        for (_, beta) in rhs_state.iter_mut() {
                            let (old_min, old_max, old_n) = beta.get_min_max_len();
                            let _ = beta.update_time_rhs(&mut obs_seq, relevant_range.clone());
                            let (new_min, new_max, new_n) = beta.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    lhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (tuple, sats) in transmission_vector {
                            let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                            if !lhs_state.contains_key(&key) {
                                lhs_state.insert(key.clone(),lhs_constructor(lhs_interval));
                            }

                            let alpha = lhs_state.get_mut(&key).unwrap();
                            alpha.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = alpha.get_min_max_len();
                            let vals = alpha.insert_into_lhs(sats, &mut obs_seq, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                            if vals.is_empty() { continue }

                            let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                            let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                beta.anti_join_wrapper(vals)
                            } else { vals };

                            transmission_ranges_to_result(key.clone(), join_res, &mut results);
                        };
                    }
                });

                rhs_input.for_each(|time, data| {
                    rhs_state_cleaner.register_time(time.time().clone());
                    notificator.register_time_point(time.time().unwrap());
                    for transmission_vector in data.drain(..) {
                        for (key, sats) in transmission_vector {
                            if !rhs_state.contains_key(&key) {
                                rhs_state.insert(key.clone(),rhs_constructor(rhs_interval));
                            }

                            let beta = rhs_state.get_mut(&key).unwrap();
                            beta.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = beta.get_min_max_len();
                            let _ = beta.insert_beta_rhs(sats, &mut obs_seq);
                            let (new_min, new_max, new_n) = beta.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if new_frontier(&mut beta_frontier, rhs_input.frontier().frontier().as_option()) {
                    anti_join_result(&mut lhs_state, &mut rhs_state, beta_frontier, &lhs_key_indices, &mut results);
                }

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                if let Some(tp) = rhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], rhs_interval, &mut obs_seq) {
                    rhs_state.retain(|_, seq| {
                        CleanUp::Keep == seq.clean_up_to_rhs(tp, &mut obs_seq, &mut rhs_state_cleaner)
                    })
                }

                if let Some(tp) = lhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], lhs_interval, &mut obs_seq) {
                    lhs_state.retain(|_, seq| {
                        CleanUp::Keep == seq.clean_up_to_lhs(tp, &mut obs_seq, &mut lhs_state_cleaner)
                    });
                }

                if let Some(tp) = notificator.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                        if let Some(capability) = cap.as_mut() { capability.downgrade(&TimePoint(tp+1)); }
                    }
                }

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    anti_join_result(&mut lhs_state, &mut rhs_state, beta_frontier, &lhs_key_indices, &mut results);
                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                    cap = None;
                }
            }
        });

        (lhs_attrs.clone(), output_stream)
    }

    fn merged_anti_join_operator_eq_attrs(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        todo!()
    }
}


fn anti_join_result(lhs_state: &mut MergedConnectiveAlpha, rhs_state: &mut MergedConnectiveBeta, beta_frontier: BetaFrontierInfo, keys_indices: &Vec<usize>, results: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    for (alpha_key, anti_sats_alpha) in lhs_state.iter_mut() {
        let vals = anti_sats_alpha.unpark_stashed_lhs(beta_frontier);
        if vals.is_empty() { continue }

        let beta_key = split_keys(alpha_key.clone(), keys_indices).0;
        let join_res = if let Some(anti_sats_beta) = rhs_state.get_mut(&beta_key) {
            anti_sats_beta.anti_join_wrapper(vals)
        } else { vals };

        if join_res.is_empty() { continue }
        transmission_ranges_to_result(alpha_key.clone(), join_res, results);
    }
}

