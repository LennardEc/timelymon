use std::cmp::{max, min};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator};
use timely::progress::Antichain;
use crate::constants::dprintln;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators;
use crate::types::{OperatorOptions, Valuation, TDataTime};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{init_overlap_free_partial_since, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::init_overlap_free_partial_neg_since;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::past_temporal::past_shared_functionalities::{relevant_range_0_b, relevant_range_a_b, relevant_range_since_a_b};
use crate::operators::temporal_shared_functions::{stream_out_range};
use crate::parser::formula_syntax_tree::Constant;
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::timeunits::TimeInterval;
use crate::types::FlowControlSetting::{Advanced, Medium, Simple};

pub trait PastOperators<G: Scope<Timestamp = TDataTime>> {
    fn since_finite(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn since_infinite(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn prev(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, MonitorStream<G>);

    fn once_finite(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn once_infinite(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn neg_since(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> PastOperators<G> for MonitorStream<G> {
    fn since_finite(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        //println!("Since finite {:?}", interval);

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Past);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_past_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_since_a_b };

        let (output_stream, alpha_feedback, beta_feedback, time_feedback) =
            self.past_ternary_frontier_flow_control(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Since finite", summary, move |capability, _| {
            let mut notificator = FrontierNotificator::default();
                let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (_, alpha) in alphas.iter_mut() {
                                for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone(), tp) {
                                    if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_output.session(&time.delayed_for_output(&TimePoint(tp), 0)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            // new process alpha
                            if alphas.contains_key(&tuple) {
                                // attempt update
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_since(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                }
                                alphas.insert(tuple, pseq);
                            }
                        };

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                alpha_output.session(&time.delayed_for_output(&TimePoint(tp), 1)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    stream_out_range(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_since(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                                alphas.insert(key_assignments, pseq);
                            }
                        };

                        if level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                beta_output.session(&time.delayed_for_output(&TimePoint(tp), 2)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }

                        alphas.retain(|_, alpha| {
                            alpha.clean_up(tp, &mut obs_seq)
                        });

                        let mut flag = false;
                        let mut min_active_tp = 0usize;
                        for (_, beta) in alphas.iter_mut() {
                            if let Some(tp) = beta.min_tp() {
                                if !flag {
                                    min_active_tp = tp;
                                    flag = true;
                                } else {
                                    min_active_tp = min(min_active_tp, tp);
                                }
                            }
                        }

                        if let InfinityIntervalsReturn::Literal(frontier_ts) = obs_seq.associated_interval_tp(tp) {
                            if frontier_ts > interval.get_raw_end() {
                                obs_seq.clean_up(frontier_ts - interval.get_raw_end())
                            }
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream, alpha_feedback, beta_feedback, time_feedback)
    }

    fn since_infinite(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Past);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        //let top_chain = Antichain::from_elem(Top);
        let level = options.get_past_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        let (output_stream, alpha_feedback, beta_feedback, time_feedback) =
            self.past_ternary_frontier_flow_control(&rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Since infinite", summary, move |capability, _| {
            let mut notificator = FrontierNotificator::default();
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if interval.get_raw_start() != 0 {
                            if let Some(relevant_range) = relevant_range_opt {
                                for (_, alpha) in alphas.iter_mut() {
                                    for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone(), tp) {
                                        if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                    }
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_output.session(&time.delayed_for_output(&TimePoint(tp), 0)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            if alphas.contains_key(&tuple) {
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_since(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                }
                                alphas.insert(tuple, pseq);
                            }
                        };

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                alpha_output.session(&time.delayed_for_output(&TimePoint(tp), 1)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    stream_out_range(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_since(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                                alphas.insert(key_assignments, pseq);
                            }
                        };

                        if level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                beta_output.session(&time.delayed_for_output(&TimePoint(tp), 2)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }

                        alphas.retain(|x, alpha| {
                            alpha.clean_up(tp, &mut obs_seq)
                        });

                        let mut flag = false;
                        let mut min_active_tp = 0usize;
                        for (_, beta) in alphas.iter_mut() {
                            if let Some(tp) = beta.min_tp() {
                                if !flag {
                                    min_active_tp = tp;
                                    flag = true;
                                } else {
                                    min_active_tp = min(min_active_tp, tp);
                                }
                            }
                        }

                        if flag && min_active_tp > 0 {
                            let to_remove = min_active_tp-1;
                            if to_remove <= tp { obs_seq.clean_up(to_remove); }
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream, alpha_feedback, beta_feedback, time_feedback)
    }

    fn prev(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let mut obs_seq = ObservationSequence::init(Past);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let off_set = 1usize;

        let output = self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Prev", TimePoint(1), |capability, _| {
            let mut notifier = FrontierNotificator::default();
            let mut cap = Some(capability);
            move |time_input, data_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for ts in data.drain(..) { obs_seq.insert(tp, ts); }

                        let relevant_range = (if tp > 0 { tp-1 } else { 0 })..tp+1;
                        for (tup, sats) in betas.iter_mut() {
                            let res = sats.update(interval, &mut obs_seq, relevant_range.clone());
                            if !res.is_empty() {
                                stream_out_range(res, tup.clone(), &mut results)
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta_sats = init_overlap_free_past_prev();
                                let res = beta_sats.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta_sats);
                                res
                            };

                            if !vals.is_empty() { stream_out_range(vals, tuple, &mut results); }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(capa) = cap.as_mut() {
                            capa.downgrade(&TimePoint(tp));
                        }

                        betas.retain(|_, beta| {
                            !beta.clean_up(tp, interval, &mut obs_seq)
                        });

                        obs_seq.clean_up(tp);
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output)
    }

    fn once_finite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init(Past);
        let level = options.get_past_flow_control_level();

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let (output_stream, output_time, output_data) = self.past_binary_frontier_flow_control(time_stream, Pipeline, Pipeline, "Once finite", summary, move |capability, _info| {
            let mut notifier = FrontierNotificator::default();
            //notifier.notify_at(capability.delayed(&TimePoint(0)));
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});
            let mut times: Vec<usize> = Vec::new();

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = once_relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (beta, beta_sats) in betas.iter_mut() {
                                let res = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                if !res.is_empty() { stream_out_range(res, beta.clone(), &mut results); }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 0)).give(vec![]);
                            }
                        }

                        times.push(tp);
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            //println!("  TIME send {tp_tmp}");
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            println!("   @{tp}  DATA {:?}", tuple);
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta_sats = init_overlap_free_past_once(interval);
                                let res = beta_sats.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta_sats);
                                res
                            };

                            if !vals.is_empty() { stream_out_range(vals, tuple, &mut results); }
                        };

                        if level == Medium || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                data_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 1)).give(vec![]);
                            }
                        }

                        times.push(tp);
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            //println!("  DATA send {tp_tmp}");
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        println!("============> NOTIFIED @{tp}");
                        if let Some(capa) = cap.as_mut() {
                            if let TimePoint(cap_tp) = capa.time().clone() {
                                if cap_tp < tp {
                                    println!("-=======> Downgrade {tp}");
                                    capa.downgrade(&TimePoint(tp));
                                }
                            }
                        }

                        betas.retain(|_, beta| {
                            !beta.clean_up(tp, interval, &mut obs_seq)
                        });

                        let mut flag = false;
                        let mut min_active_tp = 0usize;
                        for (_, beta) in betas.iter_mut() {
                            if let Some(tp) = beta.min_tp() {
                                if !flag {
                                    min_active_tp = tp;
                                    flag = true;
                                } else {
                                    min_active_tp = min(min_active_tp, tp);
                                }
                            }
                        }

                        if flag && min_active_tp > 0 {
                            let to_remove = min_active_tp-1;
                            if to_remove <= tp { obs_seq.clean_up(to_remove); }
                        }
                    }
                });

                println!("\nData Frontier {:?}\nTime Frontier {:?}\n", data_input.frontier().frontier(), time_input.frontier().frontier());
                times.dedup();
                times.sort();
                println!("Times {:?}", times);
                times.retain(|tp| {
                    if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&TimePoint(*tp)) || f.frontier() == top_chain.borrow()) {
                        println!("==========  {:?}", tp);
                        println!("  capas {:?}", cap);
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp+1));
                            false
                        } else { true }
                    } else { true }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    println!("CAP NONE\n   {:?}", betas.keys());
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }

    fn once_infinite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init(Past);
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        dprintln(format!("ONCE infinite [{:?},*)", interval.get_raw_start()));

        let (output_stream, output_time, output_data) = self.past_binary_frontier_flow_control(time_stream, Pipeline, Pipeline, "Once infinite", summary, move |capability, _info| {
            let mut notifier = FrontierNotificator::default();
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});
            let mut highest_tp = 0;

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        highest_tp = max(highest_tp, tp);
                        for ts in data.drain(..) {
                            if interval.get_raw_start() != 0 { obs_seq.insert(tp, ts); }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                beta.set_max_tp(highest_tp);
                                let res = beta.update(interval, &mut obs_seq, 0..0);
                                if !res.is_empty() { stream_out_range(res, tuple.clone(), &mut results); }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 0)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        highest_tp = max(highest_tp, tp);
                        for tuple in data.drain(..) {
                            let res = if betas.contains_key(&tuple) {
                                if let Some(beta) = betas.get_mut(&tuple) {
                                    beta.set_max_tp(highest_tp);
                                    beta.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta = init_overlap_free_past_once(interval);
                                beta.set_max_tp(highest_tp);
                                let x = beta.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta);
                                x
                            };
                            stream_out_range(res, tuple, &mut results);
                        };

                        if level == Medium || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                data_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 1)).give(vec![]);
                            }
                        }
                    }

                    results.drain().for_each(|(tp_tmp, data)| {
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        }
                    })
                });

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        betas.retain(|_, beta| {
                            !beta.clean_up(tp, interval, &mut obs_seq)
                        });

                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }

                        let mut flag = false;
                        let mut min_active_tp = 0usize;
                        for (_, beta) in betas.iter_mut() {
                            if let Some(tp) = beta.min_tp() {
                                if !flag {
                                    min_active_tp = tp;
                                    flag = true;
                                } else {
                                    min_active_tp = min(min_active_tp, tp);
                                }
                            }
                        }

                        if flag && interval.get_raw_start() != 0 && min_active_tp > 0 {
                            let to_remove = min_active_tp-1;
                            if to_remove <= tp {
                                obs_seq.clean_up(to_remove);
                            }
                        }
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }

    fn neg_since(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        println!("Neg Since");

        // data structures
        let mut alphas: HashMap<Vec<Constant>, Box<dyn operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq: ObservationSequence = ObservationSequence::init(Past);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        // explicitly target the relevant alphas, betas and time points
        /*let mut time_updates: Vec<usize> = Vec::new();
        let mut alpha_updates: HashSet<Vec<Constant>> = HashSet::new();
        let mut beta_updates: HashMap<Vec<Constant>, Vec<Vec<Constant>>> = HashMap::new();*/

        let mut max_tp: Option<usize> = None;

        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        let output_stream = self.past_ternary_frontier(&rhs_stream, &time_stream,Pipeline, Pipeline, Pipeline, "Negative Since", summary,move |capability, _| {
            let mut clean_up_notificator = FrontierNotificator::default();
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        //println!("Max tp {:?}\n    tp {:?}", max_tp, tp);
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for ts in data.drain(..) {
                            if !(interval.is_infinite() && interval.get_raw_start() == 0) {
                                obs_seq.insert(tp, ts);
                                //time_updates.push(tp);
                            }
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            //alpha_updates.insert(tuple.clone());
                            if alphas.contains_key(&tuple) {
                                let _ = alphas.get_mut(&tuple).unwrap().insert_alpha(tp, &mut obs_seq);
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_neg_since(interval);
                                let _ = pseq.insert_alpha(tp, &mut obs_seq);
                                alphas.insert(tuple, pseq);
                            }
                        };
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for tuple in data.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            //beta_updates.entry(key_assignments.clone()).or_insert_with(|| Vec::new()).push(tuple.clone());
                            if alphas.contains_key(&key_assignments) {
                                let res = alphas.get_mut(&key_assignments).unwrap().insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                            } else {
                                let mut pseq = init_overlap_free_partial_neg_since(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                                alphas.insert(key_assignments, pseq);
                            }
                        }
                    }
                });


                let lhs_frontier = lhs_input.frontier().frontier();
                let frontier_lhs = lhs_frontier.as_option();
                let max_relevant_tp = if let Some(TimePoint(curr_frontier_tp)) = frontier_lhs {
                    *curr_frontier_tp
                } else { max_tp.unwrap_or(0)+1 };

                for (_, betas) in alphas.iter_mut() {
                    let min_relevant_tp = betas.min_tp().unwrap_or(0);
                    if !(min_relevant_tp..max_relevant_tp+1).is_empty() && max_relevant_tp > 0 {
                        for res in betas.compute_sats(max_relevant_tp, &mut obs_seq) {
                            stream_out_range(res.1, res.0, &mut results);
                        }
                    }
                }

                /* A single alpha update should not trigger a full iteration
                if !time_updates.is_empty() {
                    for (_, betas) in alphas.iter_mut() {
                        let min_relevant_tp = betas.min_tp().unwrap_or(0);
                        if !(min_relevant_tp..max_relevant_tp+1).is_empty() {
                            c += 1;
                            for res in betas.compute_time(max_relevant_tp, &mut obs_seq) {
                                stream_out_range(res.1, res.0, &mut results);
                            }
                        }
                    }
                    time_updates.clear();
                    alpha_updates.clear();
                    beta_updates.clear();
                }

                for alpha in alpha_updates.drain() {
                    if let Some(betas) = alphas.get_mut(&alpha) {
                        for res in betas.compute_time(max_relevant_tp, &mut obs_seq) {
                            stream_out_range(res.1, res.0, &mut results);
                        }
                    }

                    //let _ = beta_updates.remove(&alpha);
                }

                for (alpha, beta_keys) in beta_updates.drain() {
                    if let Some(betas) = alphas.get_mut(&alpha) {
                        for res in betas.compute_beta(max_relevant_tp, &mut obs_seq, beta_keys) {
                            stream_out_range(res.1, res.0, &mut results);
                        }
                    }
                }*/

                results.drain().for_each(|(tp_tmp, data)| {
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                    }
                });

                clean_up_notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()],|time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }

                        /*alphas.retain(|_, beta| {
                            beta.clean_up(tp, &mut obs_seq)
                        });*/

                        // alphas clean up
                        if !interval.is_infinite() {
                            if let InfinityIntervalsReturn::Literal(frontier_ts) = obs_seq.associated_interval_tp(tp) {
                                if frontier_ts > interval.get_raw_end() {
                                    obs_seq.clean_up(frontier_ts - interval.get_raw_end())
                                }
                            }
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()]
                    .iter()
                    .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream)
    }
}