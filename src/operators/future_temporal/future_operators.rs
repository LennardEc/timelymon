use std::cmp::{max};
use std::collections::{HashMap};
use std::ops::Range;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Antichain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::types::{OperatorOptions, Valuation, TDataTime};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::init_overlap_free_future_neg_until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::future_temporal::future_shared_functionalities::{relevant_range_0_b, relevant_range_a_b};
use crate::operators::temporal_shared_functions::stream_out_range;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::FlowControlSetting::{Advanced, Simple};

pub trait FutureOperators<G: Scope<Timestamp = TDataTime>> {
    fn until_finite(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn until_infinite(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn next(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, MonitorStream<G>);

    fn eventually_finite(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn eventually_infinite(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn neg_until(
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

impl<G: Scope<Timestamp = TDataTime>> FutureOperators<G> for MonitorStream<G> {
    fn until_finite(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Future);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_future_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let (output_stream, alpha_feedback, beta_feedback, time_feedback) = self.future_ternary_frontier_flow_control(
            &rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Until finite",move |capability, _| {
            let mut notificator = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, time_vec| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in time_vec.drain(..) {
                            obs_seq.insert(tp, ts);
                            relevant_range_opt = relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (_, alpha) in alphas.iter_mut() {
                                for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone(), tp) {
                                    if !vals.is_empty() {
                                        stream_out_range(vals, tup, &mut results);
                                    }
                                }
                            }
                        }

                        if level == Simple || level == Advanced { time_output.session(&time).give(vec![]); }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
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
                                let mut pseq = init_overlap_free_partial_future(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                }
                                alphas.insert(tuple, pseq);
                            }
                        };

                        if level == Simple || level == Advanced { alpha_output.session(&time).give(vec![]); }
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    stream_out_range(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_future(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                                alphas.insert(key_assignments, pseq);
                            }
                        };

                        if level == Advanced { beta_output.session(&time).give(vec![]); }
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        output.session(&capas.delayed(&TimePoint(tp_tmp))).give_iterator(data.drain(..));
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(*tp, *tp)  {
                            let upper_bound = interval.get_raw_end();
                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(a));
                                        }

                                        alphas.retain(|_, beta| {
                                            beta.clean_up(a, &mut obs_seq, None)
                                        });

                                        obs_seq.clean_up(a);
                                    }
                                    _ => {}
                                };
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

    fn until_infinite(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        //dprintln(format!("Until infinite {:?}", interval));

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Future);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_future_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let (output_stream, alpha_feedback, beta_feedback, time_feedback) = self.future_ternary_frontier_flow_control(
            &rhs_stream, &time_stream, Pipeline, Pipeline, Pipeline, "Until finite", move |capability, _| {
            let mut notificator = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                            relevant_range_opt = relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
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

                        if level == Simple || level == Advanced { time_output.session(&time).give(vec![]); }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            if alphas.contains_key(&tuple) {
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_future(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() { stream_out_range(vals, tup, &mut results); }
                                }
                                alphas.insert(tuple, pseq);
                            }
                        };

                        if level == Simple || level == Advanced { alpha_output.session(&time).give(vec![]); }
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    stream_out_range(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_future(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                                alphas.insert(key_assignments, pseq);
                            }
                        };

                        if level == Advanced { beta_output.session(&time).give(vec![]); }
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        output.session(&capas.delayed(&TimePoint(tp_tmp))).give_iterator(data.drain(..));
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(*tp, *tp)  {
                            let upper_bound = interval.get_raw_start();
                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                                        let mut no_gap = false;
                                        alphas.iter_mut().for_each(|(_, pseq)| {
                                            if let Some(gap) = pseq.has_gap(*tp) {
                                                gaps.push(gap)
                                            } else { no_gap = true }
                                        });

                                        let max_gap = if !no_gap && !gaps.is_empty() { gaps.iter().max() } else { None };
                                        if let Some(max_gaps) = max_gap {
                                            if let Some(cap) = cap.as_mut() {
                                                cap.downgrade(&TimePoint(*max_gaps));
                                            }
                                        }

                                        alphas.retain(|_, beta| {
                                            beta.clean_up(a, &mut obs_seq, max_gap)
                                        });

                                        obs_seq.clean_up(a);
                                    }
                                    _ => {}
                                };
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

    fn next(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;

        let mut obs_seq = ObservationSequence::init(Future);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        let output = self.binary_frontier(time_stream, Pipeline, Pipeline, "Next", |capability,_| {
            let mut notificator = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |data_input, time_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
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
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta_sats = init_overlap_free_future_next();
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

                notificator.for_each(&[data_input.frontier(), time_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if !interval.is_infinite() && *tp > 0 {
                            let cut_off = *tp - 1;
                            if let Some(cap) = cap.as_mut() {
                                if let TimePoint(tp) = cap.time().clone() {
                                    if tp < cut_off {
                                        cap.downgrade(&TimePoint(cut_off));
                                    }
                                }
                            }

                            obs_seq.clean_up(cut_off);
                        }
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output)
    }

    fn eventually_finite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init(Future);
        let level = options.get_future_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let (output_stream, output_time, output_data) = self.future_binary_frontier_flow_control(time_stream, Pipeline, Pipeline, "Eventually finite", move |capability, _info| {
            let mut notifier = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                            relevant_range_opt = once_relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (beta, beta_sats) in betas.iter_mut() {
                                let res = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                if !res.is_empty() { stream_out_range(res, beta.clone(), &mut results); }
                            }
                        }

                        if level == Simple || level == Advanced {
                            time_feedback.session(&time).give(vec![]);
                        }
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta_sats = init_overlap_free_future_eventually(interval);
                                let res = beta_sats.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta_sats);
                                res
                            };

                            if !vals.is_empty() { stream_out_range(vals, tuple, &mut results); }
                        };

                        if level == Simple || level == Advanced {
                            data_feedback.session(&time).give(vec![]);
                        }
                    }
                });

                if let Some(cap) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        output.session(&cap.delayed(&TimePoint(tp_tmp))).give_iterator(data.drain(..));
                    });
                }

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(*tp, *tp)  {
                            let upper_bound = interval.get_raw_end();

                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(a + 1));
                                        }

                                        betas.retain(|_, beta| {
                                            !beta.clean_up(a, interval, &mut obs_seq)
                                        });

                                        obs_seq.clean_up(a);
                                    }
                                    _ => {}
                                };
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

    fn eventually_infinite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init(Future);
        let level = options.get_future_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);

        let (output_stream, output_time, output_data) = self.future_binary_frontier_flow_control(time_stream, Pipeline, Pipeline, "Eventually infinite", move |capability, _info| {
            let mut notifier = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        for ts in data.drain(..) {
                            if interval.get_raw_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                let res = beta.update(interval, &mut obs_seq, 0..0);
                                if !res.is_empty() { stream_out_range(res, tuple.clone(), &mut results); }
                            }
                        }

                        if level == Simple || level == Advanced { time_feedback.session(&time).give(vec![]); }
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            let res = if betas.contains_key(&tuple) {
                                if let Some(beta) = betas.get_mut(&tuple) {
                                    beta.insert(tp, interval, &mut obs_seq)
                                } else { vec![] }
                            } else {
                                let mut beta = init_overlap_free_future_eventually(interval);
                                let x = beta.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta);
                                x
                            };
                            if !res.is_empty() { stream_out_range(res, tuple, &mut results); }
                        };

                        if level == Simple || level == Advanced { data_feedback.session(&time).give(vec![]); }
                    }
                });

                if let Some(cap) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        output.session(&cap.delayed(&TimePoint(tp_tmp))).give_iterator(data.drain(..));
                    })
                }

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(*tp, *tp)  {
                            let upper_bound = interval.get_raw_start();

                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        betas.retain(|_, beta| {
                                            !beta.clean_up(a, interval, &mut obs_seq)
                                        });

                                        obs_seq.clean_up(a);
                                    }
                                    _ => {}
                                };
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

    fn neg_until(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, Valuation>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Future);

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let top_chain = Antichain::from_elem(Top);

        let mut max_tp: Option<usize> = None;

        let output_stream = self.future_ternary_frontier(&rhs_stream, &time_stream,Pipeline, Pipeline, Pipeline, "Negative Until",move |capability, _| {
            let mut cap = Some(capability);
            let mut clean_up_notificator = FrontierNotificator::default();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for ts in data.drain(..) {
                            obs_seq.insert(tp, ts);
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            if alphas.contains_key(&tuple) {
                                let _ = alphas.get_mut(&tuple).unwrap().insert_alpha(tp, &mut obs_seq);
                            } else {
                                let mut pseq = init_overlap_free_future_neg_until(interval);
                                let _ = pseq.insert_alpha(tp, &mut obs_seq);
                                alphas.insert(tuple, pseq);
                            }
                        };
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp)));
                        for tuple in data.drain(..) {
                            //println!("@{tp} {:?}", tuple.clone());
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                let res = alphas.get_mut(&key_assignments).unwrap().insert_beta(tuple, tp, &mut obs_seq);
                                stream_out_range(res.1, res.0, &mut results);
                            } else {
                                let mut pseq = init_overlap_free_future_neg_until(interval);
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

                // max_relevant_tp is inclusive
                for (_, betas) in alphas.iter_mut() {
                    let min_relevant_tp = betas.min_tp().unwrap_or(0);
                    //println!("max {:?}\n   {:?}\n  {:?}", max_relevant_tp, !(min_relevant_tp..max_relevant_tp+1).is_empty(), (min_relevant_tp..max_relevant_tp+1));
                    if !(min_relevant_tp..max_relevant_tp+1).is_empty() && max_relevant_tp > 0 {
                        for res in betas.compute_sats(max_relevant_tp, &mut obs_seq) {
                            stream_out_range(res.1, res.0, &mut results);
                        }
                    }
                }

                results.drain().for_each(|(tp_tmp, data)| {
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                    }
                });

                clean_up_notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()],|time, _| {
                   if let TimePoint(frontier_tp) = time.time().clone() {
                       if let Literal(current_ts) = obs_seq.associated_interval_ts_exact(frontier_tp, frontier_tp)  {
                           let upper_bound = if interval.is_infinite() { interval.get_raw_start() } else { interval.get_raw_end() };
                           if upper_bound <= current_ts {
                               let cut_off = current_ts - upper_bound;
                               match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                   Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                       if interval.is_infinite() {
                                           let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                                           let mut no_gap = false;
                                           alphas.iter_mut().for_each(|(_, pseq)| {
                                               if let Some(gap) = pseq.has_gap(frontier_tp) {
                                                   gaps.push(gap)
                                               } else { no_gap = true }
                                           });

                                           let max_gap = if !no_gap && !gaps.is_empty() { gaps.iter().max() } else { None };
                                           if let Some(max_gaps) = max_gap {
                                               if let Some(cap) = cap.as_mut() {
                                                   cap.downgrade(&TimePoint(*max_gaps));
                                               }
                                           }

                                           alphas.retain(|_, beta| {
                                               beta.clean_up(a, max_gap, &mut obs_seq)
                                           });

                                           //println!("\nFrontier {:?}\na      {:?}\n", frontier_tp, a);
                                           obs_seq.clean_up(a);
                                       } else {
                                           if let Some(cap) = cap.as_mut() {
                                               //cap.downgrade(&TimePoint(a));
                                           }

                                           alphas.retain(|_, beta| {
                                               beta.clean_up(a, None, &mut obs_seq)
                                           });

                                           //obs_seq.clean_up(a);
                                       }
                                   }
                                   _ => {}
                               };
                           }
                       }
                    }
                });

                if [time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream)
    }
}