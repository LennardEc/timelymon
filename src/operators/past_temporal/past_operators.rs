use std::cmp::{max, min};
use std::collections::{HashMap};
use std::ops::Range;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator};
use timely::progress::Antichain;
use crate::building_blocks::frontiered_notificator_with_state::{NotificatorWithState, NotificatorWithStateData};
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators;
use crate::types::{OperatorOptions, Valuation, TDataTime, flatten_transmission_ranges, TransmissionRange};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{init_overlap_free_partial_since, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::init_overlap_free_partial_neg_since;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::past_temporal::past_shared_functionalities::{relevant_range_0_b, relevant_range_a_b, relevant_range_since_a_b};
use crate::operators::temporal_shared_functions::{ranges_to_result};
use crate::parser::formula_syntax_tree::Constant;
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
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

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
                                    if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_output.session(&time.delayed_for_output(&TimePoint(tp), 0)).give(vec![]);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                if alphas.contains_key(&tuple) {
                                    // attempt update
                                    if let Some(pseq) = alphas.get_mut(&tuple) {
                                        for tp in flatten_transmission_ranges(sats) {
                                            for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                                if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                            }
                                        }
                                    }
                                } else {
                                    // create ds entry and done
                                    let mut pseq = init_overlap_free_partial_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                            if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                        }
                                    }
                                    alphas.insert(tuple, pseq);
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                alpha_output.session(&time.delayed_for_output(&TimePoint(tp), 1)).give(vec![]);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                                if alphas.contains_key(&key_assignments) {
                                    if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                        for tp in flatten_transmission_ranges(sats) {
                                            let res = pseq.insert_beta(tuple.clone(), tp, &mut obs_seq);
                                            if !res.1.is_empty() { ranges_to_result(res.0, res.1, &mut results);}
                                        }
                                    }
                                } else {
                                    let mut pseq = init_overlap_free_partial_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        let res = pseq.insert_beta(tuple.clone(), tp, &mut obs_seq);
                                        if !res.1.is_empty() { ranges_to_result(res.0, res.1, &mut results);}
                                    }
                                    alphas.insert(key_assignments, pseq);
                                }
                            }
                        }

                        if level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                beta_output.session(&time.delayed_for_output(&TimePoint(tp), 2)).give(vec![]);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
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
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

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
                                        if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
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

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                if alphas.contains_key(&tuple) {
                                    if let Some(pseq) = alphas.get_mut(&tuple) {
                                        for tp in flatten_transmission_ranges(sats) {
                                            for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                                if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                            }
                                        }
                                    }
                                } else {
                                    let mut pseq = init_overlap_free_partial_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                            if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                        }
                                    }
                                    alphas.insert(tuple, pseq);
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                alpha_output.session(&time.delayed_for_output(&TimePoint(tp), 1)).give(vec![]);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));

                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                                if alphas.contains_key(&key_assignments) {
                                    if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                        for tp in flatten_transmission_ranges(sats) {
                                            let (tup, vals) = pseq.insert_beta(tuple.clone(), tp, &mut obs_seq);
                                            if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                        }
                                    }
                                } else {
                                    let mut pseq = init_overlap_free_partial_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        let (tup, vals) = pseq.insert_beta(tuple.clone(), tp, &mut obs_seq);
                                        if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                    }
                                    alphas.insert(key_assignments, pseq);
                                }
                            }
                        }

                        if level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                beta_output.session(&time.delayed_for_output(&TimePoint(tp), 2)).give(vec![]);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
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
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        let output = self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Prev", TimePoint(1), |capability, _| {
            let mut notifier = NotificatorWithStateData::init();
            let mut time_notifier = FrontierNotificator::default();
            let mut cap = Some(capability);

            move |time_input, data_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);
                        time_notifier.notify_at(time.delayed(&TimePoint(tp)));
                        for ts in data.drain(..) { obs_seq.insert(tp, ts); }

                        let relevant_range = (if tp > 0 { tp - 1 } else { 0 })..tp + 1;
                        for (tup, sats) in betas.iter_mut() {
                            let vals = sats.update(interval, &mut obs_seq, relevant_range.clone());
                            if !vals.is_empty() { ranges_to_result(tup.clone(), vals, &mut results); }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let vals = if betas.contains_key(&tuple) {
                                    if let Some(beta_sats) = betas.get_mut(&tuple) {
                                        let mut res = Vec::new();
                                        for tp in flatten_transmission_ranges(sats) {
                                            res.append( &mut beta_sats.insert(tp, interval, &mut obs_seq));
                                        }
                                        res
                                    } else { vec![] }
                                } else {
                                    let mut beta_sats = init_overlap_free_past_prev();
                                    let mut res = Vec::new();
                                    for tp in flatten_transmission_ranges(sats) {
                                        res.append(&mut beta_sats.insert(tp, interval, &mut obs_seq));
                                    }
                                    betas.insert(tuple.clone(), beta_sats);
                                    res
                                };

                                if !vals.is_empty() { ranges_to_result(tuple, vals, &mut results);}
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&time.delayed_for_output(&TimePoint(lowest_tp), 0)).give(send_result);
                    }
                });

                for tp in notifier.process_until(vec![data_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    betas.retain(|_, beta| {
                        !beta.clean_up(tp, interval, &mut obs_seq)
                    });

                    obs_seq.clean_up(tp);
                }

                time_notifier.for_each(&[time_input.frontier()], |time, _| {
                    if let Some(capa) = cap.as_mut() {
                        if let TimePoint(tp) = time.time().clone() {
                            capa.downgrade(&TimePoint(tp+1));
                        }
                    }
                });

                if [time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output)
    }

    fn once_finite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init(Past);
        //let level = options.get_past_flow_control_level();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        //let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        // (output_stream, time_feedback, data_feedback)
        let output_stream = self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once finite", summary, move |capability, _info| {
            let mut notifier = NotificatorWithStateData::init();
            let mut time_notifier = FrontierNotificator::default();
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});

            move |time_input, data_input, output| {//} , time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);
                        time_notifier.notify_at(time.delayed(&TimePoint(tp)));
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
                            for (tup, beta_sats) in betas.iter_mut() {
                                let vals = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                if !vals.is_empty() { ranges_to_result(tup.clone(), vals, &mut results);}
                            }
                        }

                        /*if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                time_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 0)).give(vec![]);
                            }
                        }*/
                    }

                    /*if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }*/
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);

                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let vals = if betas.contains_key(&tuple) {
                                    if let Some(beta_sats) = betas.get_mut(&tuple) {
                                        let mut res = Vec::new();
                                        for tp in flatten_transmission_ranges(sats) {
                                            res.append(&mut beta_sats.insert(tp, interval, &mut obs_seq));
                                        }
                                        res
                                    } else { vec![] }
                                } else {
                                    let mut beta_sats = init_overlap_free_past_once(interval);
                                    let mut res = Vec::new();
                                    for tp in flatten_transmission_ranges(sats) {
                                        res.append(&mut beta_sats.insert(tp, interval, &mut obs_seq));
                                    }
                                    betas.insert(tuple.clone(), beta_sats);
                                    res
                                };

                                if !vals.is_empty() { ranges_to_result(tuple, vals, &mut results);}
                            }
                        }

                        /*if level == Medium || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                data_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 1)).give(vec![]);
                            }
                        }*/
                    }

                    /*if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&time.delayed_for_output(&TimePoint(lowest_tp), 0)).give(send_result);
                    }*/
                    /*if interval.get_raw_start() == 0 {
                        if !results.is_empty() {
                            let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result)
                            }
                        }
                    } else {
                        if !results.is_empty() {
                            let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output.session(&time.delayed_for_output(&TimePoint(lowest_tp), 0)).give(send_result);
                        }
                    }*/
                });

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    //analyze_vec(send_result.clone());
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                for tp in notifier.process_until(vec![data_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    //counter += 1;
                    betas.retain(|_, beta| {
                        !beta.clean_up(tp, interval, &mut obs_seq)
                    });

                    let mut flag = false;
                    let mut min_active_tp = 0usize;
                    for (_, beta) in betas.iter_mut() {
                        if let Some(tp) = beta.min_tp() {
                            if !flag {
                                min_active_tp = tp; flag = true;
                            } else { min_active_tp = min(min_active_tp, tp); }
                        }
                    }

                    if flag && min_active_tp > 0 {
                        let to_remove = min_active_tp-1;
                        if to_remove <= tp { obs_seq.clean_up(to_remove); }
                    }
                }

                time_notifier.for_each(&[time_input.frontier()], |time, _| {
                    if let Some(capa) = cap.as_mut() {
                       if let TimePoint(tp) = time.time().clone() {
                           capa.downgrade(&TimePoint(tp+1));
                       }
                    }
                });

                if [time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                    //println!("Counter {:?}", counter);
                }
            }
        });

        (attrs.clone(), output_stream.clone(), output_stream.clone(), output_stream.clone())
    }

    fn once_infinite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init(Past);
        //let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_raw_start() == 0 { TimePoint(0) } else { TimePoint(1) };
        let off_set = if interval.get_raw_start() == 0 { 0usize } else { 1usize };

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);

        // (output_stream, time_feedback, data_feedback)
        let output_stream = self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once infinite", summary, move |capability, _info| {
            let mut notifier = NotificatorWithStateData::init();
            let mut time_notifier = FrontierNotificator::default();
            let mut cap = Some(if interval.get_raw_start() == 0 { capability } else { capability.delayed(&TimePoint(1))});
            let mut highest_tp = 0;

            move |time_input, data_input, output| {//}, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);
                        time_notifier.notify_at(time.delayed(&TimePoint(tp)));

                        highest_tp = max(highest_tp, tp);
                        for ts in data.drain(..) {
                            if interval.get_raw_start() != 0 { obs_seq.insert(tp, ts); }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                beta.set_max_tp(highest_tp);
                                let vals = beta.update(interval, &mut obs_seq, 0..0);
                                if !vals.is_empty() { ranges_to_result(tuple.clone(), vals, &mut results);}
                            }
                        }

                        /*if level == Simple || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                // time_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 0)).give(vec![]);
                                time_feedback.session(&time.delayed(&TimePoint(tp+off_set))).give(vec![]);
                            }
                        }*/
                    }

                    /*if !results.is_empty() {
                        let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                        }
                    }*/

                    /*if let Some(capas) = cap.as_mut() {
                        results.drain().for_each(|(tp_tmp, data)| {
                            output.session(&capas.delayed(&TimePoint(tp_tmp))).give_container(&mut data.clone())
                        });
                    }*/
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.register_time_point(tp);
                        highest_tp = max(highest_tp, tp);

                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let vals = if betas.contains_key(&tuple) {
                                    if let Some(beta) = betas.get_mut(&tuple) {
                                        beta.set_max_tp(highest_tp);
                                        let mut res = Vec::new();
                                        for tp in flatten_transmission_ranges(sats) {
                                            res.append(&mut beta.insert(tp, interval, &mut obs_seq));
                                        }
                                        res
                                    } else { vec![] }
                                } else {
                                    let mut beta = init_overlap_free_past_once(interval);
                                    beta.set_max_tp(highest_tp);
                                    let mut res = Vec::new();
                                    for tp in flatten_transmission_ranges(sats) {
                                        res.append(&mut beta.insert(tp, interval, &mut obs_seq));
                                    }
                                    betas.insert(tuple.clone(), beta);
                                    res
                                };
                                if !vals.is_empty() { ranges_to_result(tuple, vals, &mut results);}
                            }
                        }

                        /*if level == Medium || level == Advanced {
                            if let TimePoint(tp) = time.time().clone() {
                                // data_feedback.session(&time.delayed_for_output(&TimePoint(tp+off_set), 1)).give(vec![]);
                                data_feedback.session(&time.delayed(&TimePoint(tp+off_set))).give(vec![]);
                            }
                        }*/
                    }

                    /*if interval.get_raw_start() == 0 {
                        if !results.is_empty() {
                            let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result)
                            }
                        }
                    } else {
                        if !results.is_empty() {
                            let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output.session(&time.delayed_for_output(&TimePoint(lowest_tp), 0)).give(send_result);
                        }
                    }*/
                });

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    //analyze_vec(send_result.clone());
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                /*for tp in notifier.process_until(vec![data_input.frontier().frontier().as_option(), time_input.frontier().frontier().as_option()]) {
                    betas.retain(|_, beta| {
                        !beta.clean_up(tp, interval, &mut obs_seq)
                    });

                    let mut flag = false;
                    let mut min_active_tp = 0usize;
                    for (_, beta) in betas.iter_mut() {
                        if let Some(tp) = beta.min_tp() {
                            if !flag {
                                min_active_tp = tp; flag = true;
                            } else { min_active_tp = min(min_active_tp, tp); }
                        }
                    }

                    if flag && interval.get_raw_start() != 0 && min_active_tp > 0 {
                        let to_remove = min_active_tp-1;
                        if to_remove <= tp {
                            obs_seq.clean_up(to_remove);
                        }
                    }
                }*/

                let frontiers = if interval.get_raw_start() == 0 {&[time_input.frontier, data_input.frontier]} else { &[time_input.frontier, time_input.frontier] };
                time_notifier.for_each(frontiers, |time, _| {
                    if let Some(capa) = cap.as_mut() {
                        if let TimePoint(tp) = time.time().clone() {
                            //println!("downgrade to {:?}", tp+off_set);
                            capa.downgrade(&TimePoint(tp+off_set));
                        }
                    }
                });

                if [time_input.frontier(), data_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    //println!("None");
                    cap = None;
                }
            }
        });

        //(attrs.clone(), output_stream, time_feedback, data_feedback)
        (attrs.clone(), output_stream.clone(), output_stream.clone(), output_stream.clone())
    }

    fn neg_since(self, visitor: &mut usize, rhs_stream: MonitorStream<G>, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        let mut alphas: HashMap<Vec<Constant>, Box<dyn operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq: ObservationSequence = ObservationSequence::init(Past);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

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
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for ts in data.drain(..) {
                            if !(interval.is_infinite() && interval.get_raw_start() == 0) {
                                obs_seq.insert(tp, ts);
                            }
                        }
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                if alphas.contains_key(&tuple) {
                                    for tp in flatten_transmission_ranges(sats) {
                                        let _ = alphas.get_mut(&tuple).unwrap().insert_alpha(tp, &mut obs_seq);
                                    }
                                } else {
                                    let mut pseq = init_overlap_free_partial_neg_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        let _ = pseq.insert_alpha(tp, &mut obs_seq);
                                    }
                                    alphas.insert(tuple, pseq);
                                }
                            }
                        }
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = if let Some(curr_max_tp) = max_tp { Some(max(curr_max_tp, tp)) } else { Some(tp) };
                        clean_up_notificator.notify_at(time.delayed(&TimePoint(tp+off_set)));
                        for transmission_data in data.drain(..) {
                            for (tuple, sats) in transmission_data {
                                let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                                if alphas.contains_key(&key_assignments) {
                                    for tp in flatten_transmission_ranges(sats) {
                                        let (tup, vals) = alphas.get_mut(&key_assignments).unwrap().insert_beta(tuple.clone(), tp, &mut obs_seq);
                                        if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                    }
                                } else {
                                    let mut pseq = init_overlap_free_partial_neg_since(interval);
                                    for tp in flatten_transmission_ranges(sats) {
                                        let (tup, vals) = pseq.insert_beta(tuple.clone(), tp, &mut obs_seq);
                                        if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                                    }
                                    alphas.insert(key_assignments, pseq);
                                }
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
                    if !(min_relevant_tp..max_relevant_tp+1).is_empty() && max_relevant_tp > 0 {
                        for (tup, vals) in betas.compute_sats(max_relevant_tp, &mut obs_seq) {
                            if !vals.is_empty() { ranges_to_result(tup, vals, &mut results);}
                        }
                    }
                }

                if !results.is_empty() {
                    let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = results.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

                clean_up_notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()],|time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }

                        alphas.retain(|_, beta| {
                            beta.clean_up(tp, &mut obs_seq)
                        });

                        // alphas clean up
                        if !interval.is_infinite() {
                            if let InfinityIntervalsReturn::Literal(frontier_ts) = obs_seq.associated_interval_tp(tp) {
                                if frontier_ts > interval.get_raw_end() {
                                    obs_seq.clean_up(frontier_ts - interval.get_raw_end())
                                }
                            }
                        }

                        if interval.get_raw_start() != 0 && interval.is_infinite() {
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

fn analyze_vec(v: Vec<(Valuation, Vec<TransmissionRange>)>) {
    let mut sum = 0usize;
    let mut num_ranges = 0usize;

    for (_, vec) in v {
        num_ranges += vec.len();
        sum += analyze_range(vec);
    }

    println!("\noverall length of ranges {:?}\nNumber of ranges {:?}\nAverage range {:?}\n",sum, num_ranges, (sum / num_ranges));
}

fn analyze_range(v: Vec<TransmissionRange>) -> usize {
    let mut c = 0usize;
    for r in v {
        match r {
            TransmissionRange::Single(_) => {c += 1}
            TransmissionRange::Multiple((s,e)) => {c += (e-s)}
        }
    }
    c
}