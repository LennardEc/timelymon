use std::cmp::{max, min};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Antichain;
use crate::constants::dprintln;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::types::{OperatorOptions, Valuation, TDataTime};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::{init_overlap_free_future, OverlapFreeSequencesFuture};
use crate::operators::data_structures::partial_sequence::{contains, PartialSequence, SatisfactionDs};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::{binary_advanced_loop_frontier, ternary_frontier, unary_simple_loop_frontier};
use crate::operators::temporal_shared_functions::{build_range, deduplicated_output, not_deduplicated_output, process_alpha, process_beta, process_interval, process_literal, store_alpha, stream_deduplicated_output, stream_not_deduplicated_output, stream_out, stream_out_range};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;

pub trait FutureOperators<G: Scope<Timestamp = TDataTime>> {
    fn until(
        self,
        visitor: &mut usize,
        rhs_stream: MonitorStream<G>,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, MonitorStream<G>);

    fn next(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, MonitorStream<G>);

    fn next_zero_inf(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>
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

    fn eventually(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn eventually_a_inf(
        &self,
        visitor: &mut usize,
        time_stream: &TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>);

    fn eventually_zero_inf(
        &self,
        visitor: &mut usize,
        attrs: &Vec<String>
    ) -> (Vec<String>, MonitorStream<G>);

    fn eventually_zero_inf_flow_control(
        &self, visitor:
        &mut usize,
        attrs: &Vec<String>
    ) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>);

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
    fn until(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool,) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let out = if !deduplication {deduplicated_output} else {not_deduplicated_output};

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, PartialSequence> = HashMap::with_capacity(8);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);
        // Result: safe time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::new();

        let mut alpha_queue : HashMap<usize, Vec<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut beta_queue : HashMap<usize, Vec<Vec<Constant>>> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let top_chain = Antichain::from_elem(Top);

        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Until", Pipeline, Pipeline, Pipeline,move |capability,_| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator : FrontierNotificator<TDataTime> = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            time_table.entry(tp).or_insert_with(|| ts);
                            if !received {
                                lowest_tp_ts = tp;
                                received = true;

                                ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                            } else {
                                lowest_tp_ts = min(lowest_tp_ts, tp);

                                if ts_to_tp.contains_key(&ts) {
                                    if let Some(tup) = ts_to_tp.get_mut(&ts) {
                                        tup.0 = min(tup.0, tp);
                                        tup.1 = max(tup.1, tp);
                                    }
                                } else {
                                    ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                                }
                            }
                        }

                        if let Some(val) = beta_queue.get_mut(&tp) {
                            for tuple in val.drain(..) {
                                out(process_beta(tp, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, false, &mut unique_beta), &mut results, &mut unique_res);
                            }
                        }

                        if let Some(val) = alpha_queue.get_mut(&tp) {
                            for tuple in val.drain(..) {
                                out(process_alpha(tuple, &mut alphas, &mut time_table, interval), &mut results, &mut unique_res);
                                //out(process_alpha(tp, &mut time_table, tuple, &mut alphas, interval, false), &mut results, &mut unique_res);
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            if time_table.get(&tp).is_some() {
                                store_alpha(tp, tuple.clone(), &mut alphas, false);
                                out(process_alpha(tuple, &mut alphas, &mut time_table, interval), &mut results, &mut unique_res);
                                //out(process_alpha(tp, &mut time_table, tuple, &mut alphas, interval, false), &mut results, &mut unique_res);
                            } else {
                                // todo integrate directly
                                store_alpha(tp, tuple.clone(), &mut alphas, false);
                                alpha_queue.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        };
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            if time_table.get(&tp).is_some() {
                                out(process_beta(tp, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, false, &mut unique_beta), &mut results, &mut unique_res);
                            } else {
                                beta_queue.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                results.iter_mut().for_each(|(tp_tmp, data)| {
                    if let Some(cap) = cap.as_mut() {
                        output.session(&cap.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                    }
                });

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |tp, _| {
                    if let TimePoint(current_tp) = tp.time().clone() {
                        let has_ts = time_table.contains_key(&current_tp);

                        alphas.iter_mut().for_each(|(_, ds)| {
                            ds.safe_remove_subscriber(&mut time_table, interval, current_tp);
                        });

                        // never release capability if infinite
                        if !interval.is_infinite() && has_ts {
                            let b = interval.get_raw_end();
                            // get the ts of the frontier tp
                            let current_ts = *time_table.entry(current_tp).or_default();

                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();

                                if let Some((_low, up)) = ts_to_tp.get_mut(&cut_off) {
                                    let range: Vec<usize> = (lowest_tp_ts..(*up + 1)).collect();
                                    to_remove = range;
                                }

                                for t in to_remove {
                                    if let Some(cap) = cap.as_mut() {
                                        cap.downgrade(&TimePoint(t));
                                        lowest_tp_ts = t;
                                    }

                                    results.remove(&t);
                                    unique_res.remove(&t).unwrap_or_default();
                                    unique_beta.remove(&t).unwrap_or_default();
                                    beta_queue.remove(&t).unwrap_or_default();
                                    alpha_queue.remove(&t).unwrap_or_default();
                                }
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
    fn next(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;

        let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut stash : HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);

        let output = self.binary_frontier(time_stream, Pipeline, Pipeline, "Next", |capability,_| {
            let mut times : Vec<usize> = Vec::with_capacity(8);
            let mut time_vec = Vec::new();
            let mut data_vec = Vec::new();
            let mut cap = Some(capability);

            move |data_input, time_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            tp_to_ts.entry(tp).or_insert_with(|| ts);
                            for res in next_predecessor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                output.session(&time).give(res);
                            }
                        }

                        for (tmp_tp, res) in next_empty_stash(&mut stash, &mut tp_to_ts, interval) {
                            if let Some(time) = cap.as_mut() {
                                output.session(&time.delayed(&TimePoint(tmp_tp))).give(res);
                            }
                        }
                        times.push(tp);
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            if tp_to_ts.contains_key(&tp) {
                                let ts = *tp_to_ts.entry(tp).or_default();
                                for res in next_successor(tuple, tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    if let Some(time) = cap.as_mut() {
                                        output.session(&time.delayed(&TimePoint(tp - 1))).give(res);
                                    }
                                }

                                for (tmp_tp, res) in next_empty_stash(&mut stash, &mut tp_to_ts, interval) {
                                    if let Some(time) = cap.as_mut() {
                                        output.session(&time.delayed(&TimePoint(tmp_tp))).give(res);
                                    }
                                }
                            } else {
                                stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                let frontiers = &[time_input.frontier(), data_input.frontier()];
                let remove_times : HashSet<usize> = HashSet::new();
                times.iter().for_each(|time| {
                    if frontiers.iter().all(|f| !f.less_equal(&TimePoint(*time))) {
                        let current_tp = time.clone();
                        if !interval.is_infinite() && current_tp > 0 {
                            let cut_off = current_tp - 1;
                            if let Some(cap) = cap.as_mut() {
                                if let TimePoint(tp) = cap.time().clone() {
                                    if tp < cut_off {
                                        cap.downgrade(&TimePoint(cut_off));
                                    }
                                }
                            }
                        }
                    }
                });

                times.retain(|time| {
                    !remove_times.contains(time)
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output)
    }
    fn next_zero_inf(&self, visitor: &mut usize, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let top_chain = Antichain::from_elem(Top);

        let output = self.unary_frontier(Pipeline, "Next_zero_infinity", |capability,_| {
            let mut data_vec = Vec::new();
            let mut times = Vec::with_capacity(8);
            let mut cap = Some(capability);
            move |data_input, output| {
                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            if tp > 0 {
                                if let Some(caps) = cap.as_mut() {
                                    output.session(&caps.delayed(&TimePoint(tp - 1))).give(tuple)
                                }
                            }
                            times.push(tp);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                times.retain(|tp| {
                    if [data_input.frontier()].iter().all(|f| !f.less_equal(&TimePoint(*tp))) {
                        let current_tp = tp.clone();
                        if current_tp > 0 {
                            let cut_off = current_tp - 1;
                            if let Some(cap) = cap.as_mut() {
                                if let TimePoint(tp) = cap.time().clone() {
                                    if tp < cut_off {
                                        cap.downgrade(&TimePoint(cut_off));
                                    }
                                }
                            }
                        }
                        false
                    } else {
                        true
                    }
                });

                if [data_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });
        (attrs.clone(), output)
    }

    fn eventually_finite(&self, visitor: &mut usize, time_stream: &TimeStream<G>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>, MonitorStream<G>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };
        let out = stream_out_range;

        dprintln(format!("Eventually Finite"));

        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Eventually finite", Pipeline, Pipeline, move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut notifier = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            obs_seq.insert(tp, ts);
                            let lower = ts + interval.get_raw_start();
                            let upper = ts + interval.get_raw_end();
                            relevant_range_opt = once_relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (beta, beta_sats) in betas.iter_mut() {
                                dprintln(format!("\n\n@{tp}  Time {:?}  B {:?}", beta, interval.get_raw_end()));
                                let res = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                if !res.is_empty() {
                                    dprintln(format!("Time {:?}", res));
                                    out(res, beta.clone(), &mut results);
                                }
                            }
                        }

                        if level == 1 || level == 3 {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            dprintln(format!("\n\n@{tp}  Beta {:?}  B {:?}", tuple, interval.get_raw_end(), ));
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else {
                                    vec![]
                                }
                            } else {
                                let mut beta_sats = init_overlap_free_future(interval);
                                let res = beta_sats.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta_sats);
                                res
                            };

                            if !vals.is_empty() {
                                dprintln(format!("Beta {:?}", vals));
                                out(vals, tuple, &mut results);
                            }
                        };

                        if level == 2 || level == 3 {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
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
                            let upper_bound = interval.get_raw_end();

                            // get all tps for this ts and below
                            if upper_bound <= current_ts {
                                let cut_off = current_ts - upper_bound;
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(a + 1));
                                        }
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
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);
        let out = stream_out_range;

        dprintln(format!("Eventually Infinite"));

        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Eventually finite", Pipeline, Pipeline, move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut notifier = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            dprintln(format!("\n\n@{tp} Time"));
                            if interval.get_raw_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                let res = beta.update(interval, &mut obs_seq, 0..0);
                                dprintln(format!("Time {:?}", res));
                                out(res, tuple.clone(), &mut results);
                            }
                        }


                        if level == 1 || level == 3 {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {

                            dprintln(format!("\n\n@{tp} Beta: {:?}", tuple));
                            let res = if betas.contains_key(&tuple) {
                                if let Some(beta) = betas.get_mut(&tuple) {
                                    beta.insert(tp, interval, &mut obs_seq)
                                } else {
                                    vec![]
                                }
                            } else {
                                let mut beta = init_overlap_free_future(interval);
                                let x = beta.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), beta);
                                x
                            };
                            dprintln(format!("Beta {:?}", res));
                            out(res, tuple, &mut results);
                        };

                        if level == 2 || level == 3 {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(cap) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        output.session(&cap.delayed(&TimePoint(tp_tmp))).give_iterator(data.drain(..));
                    })
                }

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        // no clean up
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }


    fn eventually(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_future_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // tp -> ts mapping
        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, (HashSet<Valuation>, Vec<Valuation>)> = HashMap::with_capacity(8);
        // beta tp, beta ts, upper bound, lower bound, produced
        // tuple -> Vec<(beta_tp : usize, lower_bound_output : usize, upper_bound_output : usize)>
        let mut betas: HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let mut highest_tp_ts = 0;

        let out = if !options.get_deduplication() {stream_deduplicated_output} else {stream_not_deduplicated_output};

        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Eventually", Pipeline, Pipeline,  move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut notifier = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_tp: HashSet<usize> = HashSet::with_capacity(4);
                        // the betas at the tp also need to know about the new ts/tp
                        relevant_tp.insert(tp);
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            tp_to_ts.entry(tp).or_insert_with(|| ts);
                            obs_seq.insert(tp, ts);
                            if !received {
                                lowest_tp_ts = tp;
                                highest_tp_ts = tp;
                                received = true;

                                ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                            } else {
                                lowest_tp_ts = min(lowest_tp_ts, tp);
                                highest_tp_ts = max(highest_tp_ts, tp);

                                if ts_to_tp.contains_key(&ts) {
                                    if let Some(tup) = ts_to_tp.get_mut(&ts) {
                                        tup.0 = min(tup.0, tp);
                                        tup.1 = max(tup.1, tp);
                                    }
                                } else {
                                    ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                                }
                            }

                            let lower = interval.get_raw_start() + ts;
                            let upper = interval.get_raw_end() + ts;
                            match obs_seq.associated_interval_ts_exact(lower, upper) {
                                Literal(a) => {
                                    for i in a..highest_tp_ts + 1 { relevant_tp.insert(i); }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    for i in a..b + 1 { relevant_tp.insert(i); }
                                }
                                _ => {}
                            };
                        }

                        for (rec, range) in process_eventually_time_finite(&mut betas, &mut obs_seq, interval, relevant_tp) {
                            if !range.is_empty() {
                                let mut vals = Vec::with_capacity(range.len());
                                for x in range {
                                    vals.push(x);
                                }
                                out(vals, rec, &mut results);
                            }
                        }

                        if level == 2 || level == 3 {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            // beta part, subscribe beta
                            if !betas.entry(tp).or_insert_with(|| HashMap::new()).contains_key(&tuple) {
                                // finite interval
                                let vals = process_eventually_data_finite(tuple.clone(), tp, interval, &mut betas, &mut obs_seq);
                                if !vals.is_empty() {
                                    out(vals, tuple, &mut results);
                                }
                            }
                        };

                        if level == 1 || level == 3 {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                // send result at respective time point
                results.iter_mut().for_each(|(tp_tmp, data)| {
                    if let Some(cap) = cap.as_mut() {
                        output.session(&cap.delayed(&TimePoint(*tp_tmp))).give_iterator(data.1.drain(..));
                    }
                });

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        // never release capability if infinite
                        if tp_to_ts.contains_key(tp) {
                            let b = interval.get_raw_end();

                            // get the ts of the frontier tp
                            let current_ts = *tp_to_ts.entry(*tp).or_default();

                            // get all tps for this ts and below
                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();

                                if let Some((_low, up)) = ts_to_tp.get_mut(&cut_off) {
                                    let range: Vec<usize> = (lowest_tp_ts..(*up + 1)).collect();
                                    to_remove = range;
                                }

                                for t in to_remove {
                                    if let Some(cap) = cap.as_mut() {
                                        cap.downgrade(&TimePoint(t + 1));
                                        lowest_tp_ts = t + 1;
                                    }

                                    betas.remove(&t);
                                    results.remove(&t);
                                    obs_seq.clean_up(t);
                                }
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

    fn eventually_a_inf(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_future_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // tp -> ts mapping
        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        // beta tp, beta ts, upper bound, lower bound, produced
        // tuple -> Vec<(beta_tp : usize, lower_bound_output : usize, upper_bound_output : usize)>
        let mut new_beta : HashMap<Vec<Constant>, (usize, usize, usize, bool)> = HashMap::with_capacity(8);
        let out = stream_out;

        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Eventually", Pipeline, Pipeline,  move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        // the betas at the tp also need to know about the new ts/tp
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            tp_to_ts.entry(tp).or_insert_with(|| ts);
                            obs_seq.insert(tp, ts);
                            ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                        }

                        for (rec, range) in process_eventually_time_infinite(&mut new_beta, &mut obs_seq, interval) {
                            if !range.is_empty() {
                                let mut vals = Vec::with_capacity(range.len());
                                for x in range {
                                    vals.push(x);
                                }
                                out(vals, rec, &mut results);
                            }
                        }

                        if level == 2 || level == 3 {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            if new_beta.contains_key(&tuple) {
                                let tup = new_beta.get(&tuple).unwrap();
                                let initialized = tup.3;
                                let relevant = tup.0 < tp;

                                if initialized && relevant {
                                    if let Some(beta) = new_beta.get_mut(&tuple) {
                                        if let Some((high, vals)) = process_eventually_data_infinite_addition(tp, beta.2+1, interval, &mut obs_seq) {
                                            if !vals.is_empty() {
                                                out(vals, tuple, &mut results);
                                            }
                                            beta.2 = high
                                        }
                                        beta.0 = tp;
                                    }
                                } else if relevant {
                                    new_beta.remove(&tuple);
                                    let vals = process_eventually_data_infinite(tuple.clone(), tp, interval, &mut new_beta, &mut obs_seq);
                                    if !vals.is_empty() {
                                        out(vals, tuple, &mut results);
                                    }
                                }
                            } else {
                                // enter new one
                                let vals = process_eventually_data_infinite(tuple.clone(), tp, interval,&mut new_beta, &mut obs_seq);
                                if !vals.is_empty() {
                                    out(vals, tuple, &mut results);
                                }
                            }
                        };

                        if level == 1 || level == 3 {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                results.retain(|_,d| {
                    !d.is_empty()
                });

                // send result at respective time point
                results.iter_mut().for_each(|(tp_tmp, data)| {
                    if let Some(cap) = cap.as_mut() {
                        output.session(&cap.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }

    fn eventually_zero_inf(&self, visitor: &mut usize, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let mut unique_res : HashMap<Vec<Constant>, usize> = HashMap::with_capacity(8);
        let mut max_tp = 0;
        let mut max_tp_modified = false;
        let mut results = HashMap::new();

        let top_chain = Antichain::from_elem(Top);

        let output = self.unary_frontier(Pipeline, "Eventually_zero_inf", |capability, _| {
            let mut data_vec = Vec::new();
            let mut cap = Some(capability);

            move |input, output| {
                input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = max(max_tp, tp);
                        max_tp_modified = true;
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            let range = if unique_res.contains_key(&tuple) {
                                let curr_last = unique_res.entry(tuple.clone()).or_default().clone();
                                if tp >= curr_last {
                                    unique_res.insert(tuple.clone(), tp + 1);
                                    curr_last..tp + 1
                                } else { 0..0 }
                            } else {
                                unique_res.insert(tuple.clone(), tp + 1);
                                0..tp + 1
                            };

                            for v in range {
                                results.entry(v).or_insert(Vec::new()).push(tuple.clone());
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                results.retain(|tp, v| {
                    if let Some(cap) = cap.as_mut() {
                        output.session(&cap.delayed(&TimePoint(*tp))).give_iterator(v.drain(..));
                    }
                    false
                });

                if [input.frontier()].iter().all(|f| f.frontier() == top_chain.borrow() || !f.less_equal(&Top)) {
                    cap = None;
                }
            }
        });
        (attrs.clone(), output)
    }

    fn eventually_zero_inf_flow_control(&self, visitor: &mut usize, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let mut unique_res : HashMap<Vec<Constant>, usize> = HashMap::with_capacity(8);

        let mut max_tp = 0;
        let mut max_tp_modified = false;
        let top_chain = Antichain::from_elem(Top);

        let (output, output_data) = unary_simple_loop_frontier(self, "Eventually Zero Inf Flow",Pipeline, |capability, _| {
            let mut data_vec = Vec::new();
            let mut cap = Some(capability);
            let mut results = HashMap::new();

            move |input, output, data_feedback| {
                input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        max_tp = max(max_tp, tp);
                        max_tp_modified = true;
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            let range = if unique_res.contains_key(&tuple) {
                                let curr_last = unique_res.entry(tuple.clone()).or_default().clone();
                                if tp >= curr_last {
                                    unique_res.insert(tuple.clone(), tp + 1);
                                    curr_last..tp + 1
                                } else { 0..0 }
                            } else {
                                unique_res.insert(tuple.clone(), tp + 1);
                                0..tp + 1
                            };

                            for v in range {
                                results.entry(v).or_insert(Vec::new()).push(tuple.clone());
                            }
                        }
                        data_feedback.session(&time).give(vec![]);
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                results.retain(|tp, v| {
                    if let Some(cap) = cap.as_mut() {
                        output.session(&cap.delayed(&TimePoint(*tp))).give_iterator(v.drain(..));
                    }
                    false
                });

                if [input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });
        (attrs.clone(), output, output_data)
    }

    fn neg_until(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, Valuation>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let out = if !deduplication {deduplicated_output} else {not_deduplicated_output};
        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, (PartialSequence, HashMap<usize, Vec<Vec<Constant>>>)> = HashMap::with_capacity(8);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mode = false;

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;

        let mut alpha_control : HashSet<usize> = HashSet::with_capacity(4);
        let top_chain = Antichain::from_elem(Top);

        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Negative Until",Pipeline, Pipeline, Pipeline, move |capability, _| {
            let mut cap = Some(capability);
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            time_table.entry(tp).or_insert_with(|| ts);
                            if !received {
                                lowest_tp_ts = tp;
                                received = true;
                                ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                            } else {
                                lowest_tp_ts = min(lowest_tp_ts, tp);
                                if ts_to_tp.contains_key(&ts) {
                                    if let Some(tup) = ts_to_tp.get_mut(&ts) {
                                        tup.0 = min(tup.0, tp);
                                        tup.1 = max(tup.1, tp);
                                    }
                                } else {
                                    ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
                                }
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            if !alphas.contains_key(&tuple) {
                                let mut ds = PartialSequence::empty(mode);
                                ds.insert(tp);
                                alphas.insert(tuple.clone(), (ds, HashMap::new()));
                            } else {
                                alphas.entry(tuple.clone()).or_default().0.insert(tp);
                            }

                            alpha_control.insert(tp);
                        };
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            // add betas
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            let tp_exists = unique_beta.contains_key(&tp);
                            let beta_exists = unique_beta.entry(tp).or_default().contains(&tuple);
                            if !(tp_exists && beta_exists) {
                                // get alpha
                                if !alphas.contains_key(&key_assignments) {
                                    let mut tmp = HashMap::with_capacity(2);
                                    tmp.insert(tp, vec![tuple.clone()]);
                                    alphas.insert(key_assignments.clone(), (PartialSequence::empty(mode), tmp));
                                } else {
                                    // add subscriber
                                    let (_, map) = alphas.entry(key_assignments).or_default();
                                    map.entry(tp).or_default().push(tuple.clone());
                                }

                                if interval.get_raw_start() == 0 {
                                    //println!("Send at RHS: @{tp}  {:?}", tuple);
                                    output.session(&time).give(tuple.clone());
                                    unique_res.entry(tp).or_default().insert(tuple.clone());
                                }

                                // add new beta
                                unique_beta.entry(tp).or_default().insert(tuple);
                            }
                        };
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()],|time, _| {
                    if let TimePoint(frontier_tp) = time.time().clone() {

                        // given the alphas and betas, eliminate betas and or output values
                        out(anti_temporal_until(frontier_tp, &mut alphas, &mut time_table, interval, lowest_tp_ts), &mut results, &mut unique_res);

                        // send results
                        if let Some(capas) = cap.as_mut() {
                            results.iter_mut().for_each(|(tp_tmp, data)| {
                                output.session(&capas.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                            });
                        }

                        if !interval.is_infinite() {
                            let b = interval.get_raw_end();
                            // get the ts of the frontier tp
                            let current_ts = *time_table.entry(frontier_tp).or_default();

                            if !(b > current_ts) {
                                let cut_off = current_ts - b;
                                let mut to_remove = Vec::new();

                                if let Some((_low, up)) = ts_to_tp.get_mut(&cut_off) {
                                    let range: Vec<usize> = (lowest_tp_ts..(*up + 1)).collect();
                                    to_remove = range;
                                }

                                for t in to_remove {
                                    if let Some(cap) = cap.as_mut() {
                                        cap.downgrade(&TimePoint(t + 1));
                                        lowest_tp_ts = t + 1;
                                    }

                                    results.remove(&t);
                                    unique_res.remove(&t).unwrap_or_default();
                                    unique_beta.remove(&t).unwrap_or_default();
                                }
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

pub fn mem_until(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b = 0;

    match time_interval.get_start() {
        None => is_left_infinite = true,
        Some(x) => a = x,
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        Some(x) => b = x,
    }

    if !is_right_infinite && !is_left_infinite {
        return alpha_ts + a <= beta_ts && alpha_ts + b >= beta_ts;
    }

    if is_right_infinite {
        return alpha_ts + a <= beta_ts
    }

    return false
}

fn anti_temporal_until(frontier: usize, alphas : &mut HashMap<Vec<Constant>, (PartialSequence, HashMap<usize, Vec<Vec<Constant>>>)>, tp_to_ts : &mut HashMap<usize, usize>, interval : TimeInterval, lowest_tp : usize) -> Vec<(usize, Vec<Constant>)> {
    let mut res = Vec::new();
    let mut keys = Vec::with_capacity(alphas.len());
    for key in alphas.keys() { keys.push(key.clone()); }

    for key in keys {
        let (alpha_ds, tmp) = alphas.entry(key.clone()).or_default();
        for (sub, values) in tmp.iter_mut() {
            if tp_to_ts.contains_key(sub) && *sub <= frontier {
                for tup in values.drain(..) {
                    let beta_ts = *tp_to_ts.entry(sub.clone()).or_default();
                    for tps in (lowest_tp..*sub).rev() {
                        if !contains(alpha_ds.satisfactions.clone(), tps) {
                            let frontier_ts = *tp_to_ts.entry(tps.clone()).or_default();
                            if if interval.is_infinite() { false } else { frontier_ts + interval.get_raw_end() < beta_ts } {
                                break
                            }

                            if mem_until(beta_ts, frontier_ts, interval) {
                                res.push((tps, tup.clone()));
                            }
                        } else {
                            break
                        }
                    }
                }
            }
        }

        tmp.retain(|_,v| {
            !v.is_empty()
        })
    }

    return res
}

fn next_predecessor(tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Valuation> {
    let mut result : Vec<Valuation> = Vec::new();
    if let Some(next) = tp_to_ts.get(&(tp+1)) {
        if let Some(stashed_tuples) = stash.get_mut(&(tp+1)) {
            for tup in stashed_tuples.drain(..) {
                if mem_until(*next, current, time_interval) {
                    result.push(tup);
                }
            }
        }
    }
    result
}

fn next_empty_stash(stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Valuation)> {
    let mut result = Vec::new();
    stash.iter_mut().for_each(|(k_tp, v_tuple)| {
        let positive = *k_tp > 0;
        let exists = tp_to_ts.contains_key(k_tp);
        let prev_exists = if positive {tp_to_ts.contains_key(&(k_tp-1))} else { false };

        v_tuple.retain(|tup| {
            if exists && prev_exists {
                let current= *tp_to_ts.get(k_tp).unwrap_or(&0);
                let previous = *tp_to_ts.get(&(k_tp-1)).unwrap_or(&0);
                if mem_until(current, previous, time_interval) {
                    result.push((k_tp-1, tup.clone()));
                }
                false
            }else {
                true
            }
        });
    });

    result
}

fn next_successor(tuple: Vec<Constant>, tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Valuation> {
    let mut result : Vec<Valuation> = Vec::new();
    if tp > 0 {
        if tp_to_ts.contains_key(&(tp-1)) {
            let previous = *tp_to_ts.get(&(tp-1)).unwrap_or(&0);
            if mem_until(current, previous, time_interval) {
                result.push(tuple);
            }
        } else {
            stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
        }
    }
    result
}



fn process_eventually_time_finite(betas : &mut HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    //println!("Process Alpha Eventually finite");
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (rec, val) in beta.iter_mut() {
                let beta_tp = val.0;

                match obs_seq.associated_interval_tp(beta_tp) {
                    Literal(beta_ts) => {
                        //println!("          Literal case");
                        let lower_bound_ts = if beta_ts >= interval.get_raw_end() { beta_ts - interval.get_raw_end() } else { 0 };
                        let upper_bound_ts = if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
                        let out_of_bounds_negative = interval.get_raw_start() > beta_ts;
                        let zero_ts_satisfied = match obs_seq.zero_ts() {
                            None => {false}
                            Some(low_ts) => {
                                if !out_of_bounds_negative {
                                    beta_ts - interval.get_raw_start() >= low_ts
                                } else {
                                    false
                                }
                            }
                        };
                        let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                            None => {false}
                            Some(lowest_ts) => {
                                if !out_of_bounds_negative {
                                    lower_bound_ts >= lowest_ts
                                } else {
                                    false
                                }
                            }
                        };

                        let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;

                        if lowest_satisfied {
                            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                                Literal(b) => {
                                    //println!("              Literal case @{} {}", beta_tp, b);
                                    if interval.get_raw_start() == 0 {
                                        let x = process_interval(val, b, beta_tp);
                                        //println!("{:?}", x);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    } else {
                                        let x = process_literal(val, b);
                                        //println!("{:?}", x);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    //println!("              Interval case @{}  a{} b{}", beta_tp, a, b);
                                    let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                    let x = process_interval(val, a, up);
                                    //println!("{:?}", x);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                        let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
                        let out_of_bounds_low = interval.get_raw_end() > low_ts;
                        let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
                        let out_of_bounds_higher = interval.get_raw_start() > up_ts;
                        let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

                        let zero_ts_satisfied = match obs_seq.zero_ts() {
                            None => {false}
                            Some(lowest_ts) => {
                                if !out_of_bounds_low {
                                    low_ts - interval.get_raw_end() >= lowest_ts
                                } else {
                                    false
                                }
                            }
                        };
                        let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                            None => {false}
                            Some(lowest_ts) => {
                                if !out_of_bounds_low {
                                    lower >= lowest_ts
                                } else {
                                    false
                                }
                            }
                        };

                        let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;
                        //println!("              {:?}  low {} upper {}    {} {} {}", rec, lower, higher, lowest_satisfied, zero_ts_satisfied, lowest_ts_satisfied);
                        if lowest_satisfied {
                            match obs_seq.associated_interval_ts_exact(lower, higher) {
                                Literal(b) => {
                                    //println!("              Literal case @{} {}", beta_tp, b);
                                    if interval.get_raw_start() == 0 {
                                        let x = process_interval(val, b, beta_tp);
                                        //println!("{:?}", x);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    } else {
                                        let x = process_literal(val, b);
                                        //println!("{:?}", x);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    //println!("              Interval @{}  a{} b{}\n", beta_tp, a, b);
                                    let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                    let x = process_interval(val, a, up);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    res
}
fn process_eventually_data_finite(tuple: Vec<Constant>, tp: usize, interval: TimeInterval, betas: &mut HashMap<usize,HashMap<Vec<Constant>, (usize, usize, usize, bool)>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Eventually Finite");
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case");
            let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_negative = interval.get_raw_start() > beta_ts;
            // check if lower_bound_ts exists or lowest exists
            let zero_ts_satisfied = match obs_seq.zero_ts() {
                None => {false}
                Some(low_ts) => {
                    if !out_of_bounds_negative {
                        beta_ts - interval.get_raw_start() >= low_ts
                    } else {
                        false
                    }
                }
            };
            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_negative {
                        lower_bound_ts >= lowest_ts
                    } else {
                        false
                    }
                }
            };

            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;
            //println!("              {:?}   low {} upper {}    {}", tuple, lower_bound_ts, upper_bound_ts, lowest_satisfied);
            if lowest_satisfied {
                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                    Literal(b) => {
                        //println!("              Literal @{}  b{}\n", tp, b);
                        let irrelevant = tp == 0 && interval.get_raw_start() != 0;
                        if !irrelevant {
                            let up = if interval.get_raw_start() == 0 {tp} else {b};
                            let vals : Vec<usize> = (b..up+1).collect();
                            betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, b, up, true));
                            vals
                        } else {
                            vec![]
                        }
                    }
                    InfinityIntervalsReturn::Interval(a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (a..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, a, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Literal Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, tp, true));
                            vec![tp]
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                if interval.get_raw_start() == 0 {
                    betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, tp, true));
                    vec![tp]
                } else {
                    betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            //println!("          Interval case {} {}", low_ts, up_ts);
            let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
            let out_of_bounds_low = interval.get_raw_end() > low_ts;

            let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_higher = interval.get_raw_start() > up_ts;

            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

            let zero_ts_satisfied = match obs_seq.zero_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_low {
                        low_ts - interval.get_raw_end() >= lowest_ts
                    } else {
                        false
                    }
                }
            };
            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_low {
                        lower >= lowest_ts
                    } else {
                        false
                    }
                }
            };

            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;
            //println!("          low_ts {} - a{} == {}", low_ts, interval.get_raw_start(), (low_ts as i64 - interval.get_raw_start() as i64));
            //println!("              {:?}  low {} upper {}    {}", tuple, lower, higher, lowest_satisfied);
            if lowest_satisfied {
                match obs_seq.associated_interval_ts_exact(lower, higher) {
                    Literal(b) => {
                        //println!("              Literal @{}  {} a{} b{}\n", tp, b, lower, higher);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (b..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, b, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Interval(a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (a..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, a, up, true));
                        //println!("{:?}", vals);
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Interval Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, tp, true));
                            vec![tp]
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                if interval.get_raw_start() == 0 {
                    betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, tp, true));
                    vec![tp]
                } else {
                    betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        _ => {
            //println!("              Match Empty @{}", tp);
            if interval.get_raw_start() == 0 {
                betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, tp, true));
                vec![tp]
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
    }
}

fn process_eventually_time_infinite(betas : &mut HashMap<Vec<Constant>, (usize, usize, usize, bool)>, obs_seq : &mut ObservationSequence, interval: TimeInterval) -> HashMap<Vec<Constant>, HashSet<usize>> {
    //println!("Process Alpha Eventually infinite");
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for (rec, val) in betas.iter_mut() {
        let beta_tp = val.0;
        match obs_seq.associated_interval_tp(beta_tp) {
            Literal(beta_ts) => {
                //println!("          Literal case @{}", beta_tp);
                let upper_bound_ts = if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
                let out_of_bounds = interval.get_raw_start() > beta_ts;
                //println!("              low {}      {} {} = {}", upper_bound_ts, beta_ts, interval.get_raw_start(), out_of_bounds);

                if !out_of_bounds {
                    match obs_seq.associated_upper_bound_ts(upper_bound_ts) {
                        Literal(up) => {
                            let x = process_interval(val, 0, up);
                            //println!("@{} {:?}",beta_tp, x);
                            if !x.is_empty() {
                                for n in x {
                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                }
                            }
                        }
                        InfinityIntervalsReturn::Interval(_a, up) => {
                            let x = process_interval(val, 0, up);
                            //println!("@{} {:?}",beta_tp, x);
                            if !x.is_empty() {
                                for n in x {
                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
                //println!("          Interval case @{}  {} {}", beta_tp, low_ts, up_ts);
                let higher = if low_ts >= interval.get_raw_start() { low_ts - interval.get_raw_start() } else { 0 };
                let out_of_bounds = interval.get_raw_start() > low_ts;
                //println!("           {} {} = {}", low_ts, interval.get_raw_start(), out_of_bounds);

                if !out_of_bounds {
                    match obs_seq.associated_upper_bound_ts(higher) {
                        Literal(up) => {
                            let x = process_interval(val, 0, up);
                            //println!("@{} {:?}",beta_tp, x);
                            if !x.is_empty() {
                                for n in x {
                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                }
                            }
                        }
                        InfinityIntervalsReturn::Interval(_a, b) => {
                            //println!("              Interval @{}  a{} b{}\n", beta_tp, a, b);
                            let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                            let x = process_interval(val, 0, up);
                            //println!("@{} {:?}",beta_tp, x);
                            if !x.is_empty() {
                                for n in x {
                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    res
}
fn process_eventually_data_infinite(tuple: Vec<Constant>, tp: usize, interval: TimeInterval, betas: &mut HashMap<Vec<Constant>, (usize, usize, usize, bool)>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Eventually infinite");
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case");
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > beta_ts;
            //println!("          @{} [{}]", tp, upper_bound_ts);
            if !out_of_bounds {
                match obs_seq.associated_interval_ts_exact(upper_bound_ts, upper_bound_ts) {
                    Literal(up) => {
                        //println!("              Literal @{}  b{}\n", tp, b);
                        let irrelevant = tp == 0 && interval.get_raw_start() != 0;
                        if !irrelevant {
                            let vals : Vec<usize> = (0..up+1).collect();
                            betas.insert(tuple, (tp, 0, up, true));
                            vals
                        } else {
                            vec![]
                        }
                    }
                    InfinityIntervalsReturn::Interval(_a, up) => {
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        betas.insert(tuple, (tp, 0, 0, false));
                        vec![]
                    }
                }
            } else {
                betas.insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
            //println!("          Interval case {} {}", low_ts, up_ts);
            //let lower = if up_ts >= interval.get_raw_end() {up_ts - interval.get_raw_end()} else {0};
            //println!("          up_ts {} - b{} == {}", up_ts, interval.get_raw_end(), (up_ts as i64 - interval.get_raw_end() as i64));
            let higher = if low_ts >= interval.get_raw_start() {low_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > low_ts;
            //println!("          low_ts {} - a{} == {}", low_ts, interval.get_raw_start(), (low_ts as i64 - interval.get_raw_start() as i64));

            if !out_of_bounds {
                match obs_seq.associated_lower_bound_ts(higher) {
                    Literal(up) => {
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Interval(_a, up) => {
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        betas.insert(tuple, (tp, 0, 0, false));
                        vec![]
                    }
                }
            } else {
                betas.insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
        _ => {
            betas.insert(tuple, (tp, 0, 0, false));
            vec![]
        }
    }
}
fn process_eventually_data_infinite_addition(tp: usize, lowest_out: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) ->  Option<(usize, Vec<usize>)>  {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > beta_ts;
            if !out_of_bounds {
                match obs_seq.associated_interval_ts_exact(upper_bound_ts, upper_bound_ts) {
                    Literal(up) => {
                        //println!("              Literal @{}  b{}\n", tp, b);
                        let irrelevant = tp == 0 && interval.get_raw_start() != 0;
                        if !irrelevant {
                            let vals : Vec<usize> = (lowest_out..up+1).collect();
                            Some((up, vals))
                        } else {
                            None
                        }
                    }
                    InfinityIntervalsReturn::Interval(_a, up) => {
                        let vals : Vec<usize> = (lowest_out..up+1).collect();
                        Some((up, vals))
                    }
                    InfinityIntervalsReturn::Empty => {
                        None
                    }
                }
            } else {
                None
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
            let higher = if low_ts >= interval.get_raw_start() {low_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > low_ts;

            if !out_of_bounds {
                match obs_seq.associated_lower_bound_ts(higher) {
                    Literal(up) => {
                        let vals : Vec<usize> = (lowest_out..up+1).collect();
                        Some((up, vals))
                    }
                    InfinityIntervalsReturn::Interval(_a, up) => {
                        let vals : Vec<usize> = (lowest_out..up+1).collect();
                        Some((up, vals))
                    }
                    InfinityIntervalsReturn::Empty => {
                        None
                    }
                }
            } else {
                None
            }
        }
        _ => {
            None
        }
    }
}



fn relevant_range_0_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => {
            Some(a..a+1)
        }
        InfinityIntervalsReturn::Interval(a, b) => {
            Some(a..b+1)
        }
        _ => {
            None
        }
    }
}

fn relevant_range_a_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => {
            Some(build_range(a..a + 1, tp))
        }
        InfinityIntervalsReturn::Interval(a, b) => {
            Some(build_range(a..b + 1, tp))
        }
        _ => {
            Some(tp..tp)
        }
    }
}

