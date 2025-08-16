use std::cmp::max;
use std::collections::HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{init_satisfaction_sequence, SatisfactionSequence};
use crate::operators::data_structures::types::CleanUp;

use crate::operators::merged_operators::merged_relational_operators::shared_functions::SafeCleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{operator_typ_to_state_cleaner, unfold_operator_typ};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{common_bound_variables, reorder_attributes};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::{TimePoint, Top};

pub trait MergedUnionOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_union_operator(
        self,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedUnionOperator<G> for MonitorStream<G> {
    fn merged_union_operator(self, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_operator: OperatorTyp, rhs_operator: OperatorTyp, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        let rhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).2;
        let mut stash : HashMap<Valuation, Box<dyn SatisfactionSequence>> = HashMap::with_capacity(8);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let mut obs_seq = ObservationSequence::init();

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) = unfold_operator_typ(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) = unfold_operator_typ(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Union",move |capability, _| {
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

                    if let TimePoint(tp) = time.time().clone() {
                        highest_tp = max(highest_tp, tp);
                        let ts = data.pop().unwrap();
                        obs_seq.insert(tp, ts);

                        // time update lhs
                        if let Some(relevant_range) = lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp) {
                            lhs_state.iter_mut().for_each(|(key, alpha)| {
                                let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !stash.contains_key(key) {
                                    stash.insert(key.clone(), init_satisfaction_sequence());
                                }

                                let res = stash.get_mut(key).unwrap().insert(vals);
                                transmission_ranges_to_result(key.clone(), res, &mut results);
                            });
                        }

                        // time update rhs
                        if let Some(relevant_range) = rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp) {
                            rhs_state.iter_mut().for_each(|(key, alpha)| {
                                let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !stash.contains_key(key) {
                                    stash.insert(key.clone(), init_satisfaction_sequence());
                                }

                                let res = stash.get_mut(key).unwrap().insert(vals);
                                transmission_ranges_to_result(key.clone(), res, &mut results);
                            });
                        }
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
                            let vals = pseq.insert_into(sats, &mut obs_seq);

                            if !stash.contains_key(&key) {
                                stash.insert(key.clone(), init_satisfaction_sequence());
                            }

                            let res = stash.get_mut(&key).unwrap().insert(vals);
                            transmission_ranges_to_result(key.clone(), res, &mut results);

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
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

                            let pseq = rhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();
                            let vals = pseq.insert_into(sats, &mut obs_seq);

                            let key = reorder_attributes(key, &rhs_key_indices);
                            if !stash.contains_key(&key) {
                                stash.insert(key.clone(), init_satisfaction_sequence());
                            }

                            let res = stash.get_mut(&key).unwrap().insert(vals);
                            transmission_ranges_to_result(key.clone(), res, &mut results);

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        };
                    }
                });

                if let Some(tp) = lhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], lhs_interval, &mut obs_seq) {
                    lhs_state.retain(|_, seq| { CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut lhs_state_cleaner) });
                }

                if let Some(tp) = rhs_state_cleaner.highest_tp(vec![lhs_input.frontier().frontier().as_option(), rhs_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()], rhs_interval, &mut obs_seq) {
                    rhs_state.retain(|_, seq| { CleanUp::Keep == seq.cleaning_up(tp, &mut obs_seq, &mut rhs_state_cleaner) })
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

        (lhs_attrs.clone(), output_stream)
    }
}