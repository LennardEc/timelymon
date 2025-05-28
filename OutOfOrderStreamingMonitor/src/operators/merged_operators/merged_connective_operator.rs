use std::cmp::max;
use std::collections::HashMap;
use std::ops::Range;
use num_format::Locale::ps;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::FrontierNotificator;
use timely::dataflow::Scope;
use timely::progress::Antichain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::types::TemporalSatisfactionSequence;
use crate::operators::data_structures::satisfaction_sequence::shared_functions::range_to_transmission_range;
use crate::operators::merged_operators::shared_functions::{init_connective};
use crate::operators::merged_operators::shared_types::MergedTemporalOperator;
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{common_bound_variables, join_matching_tuples, JoinWithSide};
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::operators::temporal_shared_functions::{transmission_ranges_to_result};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{flatten_transmission_ranges, get_last, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::{TimePoint, Top};

// temp temp

// temp normal / normal temp


pub trait MergedConnectiveOperator<G: Scope<Timestamp = TDataTime>> {
    fn merged_connective_operator_both_sides(
        self, visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: MergedTemporalOperator,
        lhs_interval: TimeInterval,
        rhs_operator: MergedTemporalOperator,
        rhs_interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MergedConnectiveOperator<G> for MonitorStream<G> {
    fn merged_connective_operator_both_sides(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_operator: MergedTemporalOperator, lhs_interval: TimeInterval, rhs_operator: MergedTemporalOperator, rhs_interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        *visitor += 1;
        println!("merged join todo() the setting max/min tps for temporal operators is flawed");
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Merged Connective Temporal Temporal",move |capability, _| {
            //let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);
            let top_chain = Antichain::from_elem(Top);

            let mut time_data = Vec::new();
            let mut lhs_data = Vec::new();
            let mut rhs_data = Vec::new();

            let mut obs_seq = ObservationSequence::init();
            let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

            let mut highest_tp = 0usize;

            let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) = init_connective(lhs_operator, lhs_interval);
            let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) = init_connective(rhs_operator, rhs_interval);

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        highest_tp = max(highest_tp, tp);
                        data.swap(&mut time_data);
                        //notificator.notify_at(time.delayed(&TimePoint(tp)));
                        let ts = time_data.pop().unwrap();
                        obs_seq.insert(tp, ts);

                        if let Some(relevant_range) = lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp) {
                            lhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    //println!("time lhs {:?} {:?} => {:?}", key, non_key, vals);
                                    let mut join_res = join_with_stash(key, non_key, vals, lhs_key_indices.clone(),Lhs, &mut rhs_state);
                                    if !join_res.is_empty() {
                                        join_res.into_iter().for_each(|(tup, val)|  {
                                            transmission_ranges_to_result(tup, val, &mut results);
                                        });
                                    }
                                });
                            });
                        }

                        if let Some(relevant_range) = rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp) {
                            rhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    //println!("time rhs {:?} {:?} => {:?}", key, non_key, vals);
                                    let mut join_res = join_with_stash(key, non_key, vals, lhs_key_indices.clone(),Rhs, &mut lhs_state);
                                    if !join_res.is_empty() {
                                        join_res.into_iter().for_each(|(tup, val)| {
                                            transmission_ranges_to_result(tup, val, &mut results);
                                        });
                                    }
                                });
                            });
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(_) = time.time().clone() {
                        data.swap(&mut lhs_data);
                        //notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for transmission_vector in lhs_data.drain(..) {
                            for (tuple, sats) in transmission_vector {
                                //println!("\nlhs {:?} => {:?}", tuple, sats);
                                let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                                //println!("  {:?} {:?}", key, non_key);
                                if !lhs_state.contains_key(&key) {
                                    lhs_state.insert(key.clone(),HashMap::from([(non_key.clone(), lhs_constructor(lhs_interval))]));
                                } else {
                                    let mut inner = lhs_state.get_mut(&key).unwrap();
                                    if !inner.contains_key(&non_key) {
                                        inner.insert(non_key.clone(), lhs_constructor(lhs_interval));
                                    }
                                }

                                //println!("lhs keys {:?}", lhs_state.keys());

                                let pseq = lhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                                pseq.set_max_tp_into(max(highest_tp,get_last(&sats)));
                                flatten_transmission_ranges(sats).into_iter().for_each(|tp| {
                                    let vals = pseq.insert_beta_into(tp, &mut obs_seq);
                                    let mut join_res = join_with_stash(&key, &non_key, vals, lhs_key_indices.clone(),Lhs, &mut rhs_state);
                                    if !join_res.is_empty() {
                                        join_res.into_iter().for_each(|(tup, val)|  {
                                            transmission_ranges_to_result(tup, val, &mut results);
                                        });
                                    }
                                });
                            }
                        };
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(_) = time.time().clone() {
                        data.swap(&mut rhs_data);
                        //notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for transmission_vector in rhs_data.drain(..) {
                            for (tuple, sats) in transmission_vector {
                                //println!("\nrhs {:?} => {:?}", tuple, sats);
                                let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                                if !rhs_state.contains_key(&key) {
                                    rhs_state.insert(key.clone(),HashMap::from([(non_key.clone(), rhs_constructor(rhs_interval))]));
                                } else {
                                    let mut inner = rhs_state.get_mut(&key).unwrap();
                                    if !inner.contains_key(&non_key) {
                                        inner.insert(non_key.clone(), rhs_constructor(rhs_interval));
                                    }
                                }

                                //println!("rhs keys {:?}", lhs_state.keys());

                                let pseq = rhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                                pseq.set_max_tp_into(max(highest_tp,get_last(&sats)));
                                flatten_transmission_ranges(sats).into_iter().for_each(|tp| {
                                    let vals = pseq.insert_beta_into(tp, &mut obs_seq);
                                    let mut join_res = join_with_stash(&key, &non_key, vals, lhs_key_indices.clone(),Rhs, &mut lhs_state);
                                    if !join_res.is_empty() {
                                        join_res.into_iter().for_each(|(tup, val)| {
                                            transmission_ranges_to_result(tup, val, &mut results);
                                        });
                                    }
                                });
                            };
                        }
                    }
                });

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                /*notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(*tp, *tp, Future)  {
                            let upper_bound = interval.get_raw_end();
                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off, Future) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(a));
                                        }

                                        /*alphas.retain(|_, beta| {
                                            beta.clean_up(a, &mut obs_seq, None)
                                        });

                                        obs_seq.clean_up(a);*/
                                    }
                                    _ => {}
                                };
                            }
                        }
                    }
                });*/

                //println!("lhs {:?} rhs {:?} time {:?}", lhs_input.frontier().frontier(), rhs_input.frontier().frontier(), time_input.frontier().frontier());
                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    //println!("Done");
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }
}

fn join_with_stash(key: &Vec<Constant>, non_key: &Vec<Constant>, input_ranges: Vec<Range<usize>>, key_indices: Vec<usize>, join_with: JoinWithSide, stash: &mut HashMap<Valuation, HashMap<Valuation, Box<dyn TemporalSatisfactionSequence>>>) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    //println!("before {:?}", key);
    if input_ranges.is_empty() || !stash.contains_key(key) { return vec![] }
    //println!("after");
    //println!("  {:?}", stash.keys());
    let ranges = input_ranges.iter().flat_map(|x| { range_to_transmission_range(x) }).collect::<Vec<TransmissionRange>>();
    let inner_stash = stash.get_mut(key).unwrap() ;

    // iterate over inner_stash and produce all possible tuples
    let mut res = Vec::new();
    for (ohs_non_key, sats_seq) in inner_stash {
        //println!("    Ohs non key {:?}", ohs_non_key);
        let sub_res = sats_seq.join(&ranges);
        //println!("    {:?}", sub_res);
        if !sub_res.is_empty() {
            let (v1,v2) = if join_with == Lhs { (non_key, ohs_non_key) } else { (ohs_non_key, non_key) };
            let key = join_matching_tuples(&key, v1, key_indices.clone(), v2);
            res.push((key, sub_res))
        }
    }

    res
}