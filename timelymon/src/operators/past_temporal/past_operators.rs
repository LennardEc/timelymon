use std::cmp::max;
use std::collections::{HashMap, HashSet};
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Antichain;
use types::{OperatorOptions, Record, TDataTime};
use types::TDataTime::{TimePoint, Top};
use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use operators::data_structures::partial_sequence::{contains, PartialSequence, SatisfactionDs};
use operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use operators::operator_templates::{binary_advanced_loop_frontier, ternary_frontier};
use operators::temporal_shared_functions::{deduplicated_output, not_deduplicated_output, process_alpha, process_beta, process_interval, process_literal, store_alpha, stream_deduplicated_output, stream_not_deduplicated_output, stream_out};
use parser::formula_syntax_tree::Constant;
use timeunits::TimeInterval;

pub trait PastOperators<G: Scope<Timestamp = TDataTime>> {
    fn since(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Record>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, Record>);

    fn since_0_inf(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Record>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>
    ) -> (Vec<String>, Stream<G, Record>);

    fn prev(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, Stream<G, Record>);

    fn prev_zero_inf(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Record>);

    fn once(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>);

    fn once_0_b(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>);

    fn once_a_inf(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>);

    fn once_zero_inf(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>);

    fn neg_since(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Record>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, Record>);
}

impl<G: Scope<Timestamp = TDataTime>> PastOperators<G> for Stream<G, Record> {
    fn since(self, visitor: &mut usize, rhs_stream: Stream<G, Record>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool,) -> (Vec<String>, Stream<G, Record>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let out = if !deduplication {deduplicated_output} else {not_deduplicated_output};
        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, PartialSequence> = HashMap::with_capacity(8);
        // tp -> ts mapping
        let mut time_table: HashMap<usize, usize> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Record>> = HashMap::with_capacity(8);

        let mut alpha_queue : HashMap<usize, Vec<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut beta_queue : HashMap<usize, Vec<Vec<Constant>>> = HashMap::with_capacity(8);

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Since", Pipeline, Pipeline, Pipeline, move |_, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for tfv in time_vec.drain(..) {
                            time_table.entry(tp).or_insert_with(|| tfv);
                        }

                        if let Some(val) = beta_queue.get_mut(&tp) {
                            for tuple in val.drain(..) {
                                out(process_beta(tp, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, true, &mut unique_beta), &mut results, &mut unique_res);
                            }
                        }

                        if let Some(val) = alpha_queue.get_mut(&tp) {
                            for tuple in val.drain(..) {
                                out(process_alpha(tuple, &mut alphas, &mut time_table, interval), &mut results, &mut unique_res);
                            }
                        }

                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if tp_tmp >= &tp {
                                output.session(&time.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                            }
                        });
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            // todo try to deduct from context if we can output without knowing the ts
                            if time_table.get(&tp).is_some() {
                                store_alpha(tp, tuple.clone(), &mut alphas, true);
                                out(process_alpha(tuple, &mut alphas, &mut time_table, interval), &mut results, &mut unique_res);
                            } else {
                                store_alpha(tp, tuple.clone(), &mut alphas, true);
                                alpha_queue.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        };

                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if tp_tmp >= &tp {
                                output.session(&time.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                            }
                        });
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
                                out(process_beta(tp, &mut time_table, tuple, rhs_index_location.clone(), &mut alphas, interval, true, &mut unique_beta), &mut results, &mut unique_res);
                            } else {
                                beta_queue.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        };

                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            if tp_tmp >= &tp {
                                output.session(&time.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                            }
                        });
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        alphas.iter_mut().for_each(|(_, ds)| {
                           ds.safe_remove_subscriber(&mut time_table, interval, tp);
                        });

                        results.remove(&tp);
                        unique_res.remove(&tp).unwrap_or_default();
                        unique_beta.remove(&tp).unwrap_or_default();
                        beta_queue.remove(&tp).unwrap_or_default();
                        alpha_queue.remove(&tp).unwrap_or_default();
                    }
                });
            }
        });

        (rhs_attrs.clone(), output_stream)
    }

    fn since_0_inf(self, visitor: &mut usize, rhs_stream: Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {
        todo!()
    }

    fn prev(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;

        let mut tp_to_ts : HashMap<usize, usize> = HashMap::new();
        let mut stash : HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();

        let output = self.binary_frontier(time_stream, Pipeline, Pipeline, "Prev", |_,_| {
            let mut time_vec = Vec::new();
            let mut data_vec = Vec::new();
            move |data_input, time_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            tp_to_ts.entry(tp).or_insert_with(|| ts);
                            for res in prev_successor(tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                output.session(&time).give(res);
                            }
                        }

                        for (tmp_tp, res) in prev_empty_stash(&mut stash, &mut tp_to_ts, interval) {
                            if tmp_tp > tp {
                                output.session(&time.delayed(&TimePoint(tp + 1))).give(res);
                            } else {
                                output.session(&time).give(res);
                            }
                        }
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
                                for res in prev_predecessor(tuple, tp, ts, &mut stash, &mut tp_to_ts, interval) {
                                    output.session(&time.delayed(&TimePoint(tp + 1))).give(res);
                                }
                            } else {
                                stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                stash.retain(|_, entries| {
                    !entries.is_empty()
                });
            }
        });

        (attrs.clone(), output)
    }

    fn prev_zero_inf(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;
        let mut max_tp = 0;
        let mut stash : HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
        let top_chain = Antichain::from_elem(Top);

        let output = self.binary_frontier(time_stream, Pipeline, Pipeline, "Prev_zero_inf", |capability,_| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut times : Vec<usize> = Vec::with_capacity(8);
            let mut cap = Some(capability);

            move |data_input, time_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut time_vec);
                        for _ in time_vec.drain(..) {
                            if tp >= max_tp {
                                max_tp = tp;
                                stash.retain(|k, v| {
                                    if *k < max_tp {
                                        for tup in v.drain(..) {
                                            if let Some(capas) = cap.as_mut() {
                                                output.session(&capas.delayed(&TimePoint(k + 1))).give(tup);
                                            }
                                        }
                                        false
                                    } else {
                                        true
                                    }
                                });
                            }

                            times.push(tp);
                            times.sort();
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            if tp < max_tp {
                                if let Some(capas) = cap.as_mut() {
                                    output.session(&capas.delayed(&TimePoint(tp + 1))).give(tuple);
                                }
                            } else {
                                stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
                            }

                            stash.retain(|k, v| {
                                if *k < max_tp {
                                    for tup in v.drain(..) {
                                        if let Some(capas) = cap.as_mut() {
                                            output.session(&capas.delayed(&TimePoint(k + 1))).give(tup);
                                        }
                                    }
                                    false
                                } else {
                                    true
                                }
                            });
                            max_tp = max(max_tp, tp);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                times.retain(|tp| {
                    if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&TimePoint(*tp))) {
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp+1));
                        }
                        false
                    } else {
                        true
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| f.frontier() == top_chain.borrow() || !f.less_equal(&Top)) {
                    cap = None;
                }
            }
        });
        (attrs.clone(), output)
    }

    fn once(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init();
        let deduplication = options.get_deduplication();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // tp -> ts mapping
        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Record>> = HashMap::with_capacity(8);

        // beta tp, beta ts, upper bound, lower bound, produced
        // tuple -> Vec<(beta_tp : usize, lower_bound_output : usize, upper_bound_output : usize)>
        let mut new_beta : HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>> = HashMap::with_capacity(8);
        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let out = if !deduplication {stream_deduplicated_output} else {stream_not_deduplicated_output};
        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Once", Pipeline, Pipeline, move |capability, _info| {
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

                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };

                            if lower.is_some() && upper.is_some() {
                                match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                                    Literal(a) => { relevant_tp.insert(a); }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        for i in a..b + 1 { relevant_tp.insert(i); }
                                    }
                                    _ => {}
                                };
                            } else if lower.is_some() {
                                match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                                    Literal(a) => {
                                        for i in 0..a + 1 {
                                            relevant_tp.insert(i);
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        for i in a..b + 1 { relevant_tp.insert(i); }
                                    }
                                    _ => {}
                                };
                            }
                        }

                        for (rec, range) in process_once_time_a_finite(&mut new_beta, &mut obs_seq, interval, relevant_tp) {
                            if !range.is_empty() {
                                let mut vals = Vec::with_capacity(range.len());
                                for x in range {
                                    vals.push(x);
                                }
                                out(vals, rec, &mut results, &mut unique_res);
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
                            let has_tp = unique_beta.contains_key(&tp);
                            let is_contained = if has_tp {
                                unique_beta.entry(tp).or_insert_with(|| HashSet::new()).contains(&tuple)
                            } else { false };

                            if !is_contained {
                                unique_beta.entry(tp).or_insert_with(|| HashSet::new()).insert(tuple.clone());
                                // beta part, subscribe beta
                                // finite interval
                                let vals = process_once_data_finite(tuple.clone(), tp, interval, &mut new_beta, &mut obs_seq);
                                if !vals.is_empty() {
                                    out(vals, tuple, &mut results, &mut unique_res);
                                }
                            }
                        };

                        if level == 2 || level == 3 {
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

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }

                        // no clean up if infinite
                        if let Some(frontier_ts) = tp_to_ts.get(tp) {
                            // compute highest tp
                            let highest_ts = *frontier_ts;
                            new_beta.retain(|k, _v| {
                                // the output is the problem
                                if let Some(beta_ts) = tp_to_ts.get(k) {
                                    let beta_high = beta_ts + interval.get_raw_end();
                                    !(highest_ts > beta_high)
                                } else {
                                    true
                                }
                            });
                        }

                        results.remove(tp);
                        unique_res.remove(tp).unwrap_or_default();
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }

    fn once_0_b(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;

        let mut obs_seq = ObservationSequence::init();
        let deduplication = options.get_deduplication();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // tp -> ts mapping
        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Record>> = HashMap::with_capacity(8);

        // beta tp, beta ts, upper bound, lower bound, produced
        // tuple -> Vec<(beta_tp : usize, lower_bound_output : usize, upper_bound_output : usize)>
        let mut new_beta : HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>> = HashMap::with_capacity(8);
        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let out = if !deduplication {stream_deduplicated_output} else {stream_not_deduplicated_output};
        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Once", Pipeline, Pipeline, move |capability, _info| {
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

                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };

                            if lower.is_some() && upper.is_some() {
                                match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                                    Literal(a) => { relevant_tp.insert(a); }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        for i in a..b + 1 { relevant_tp.insert(i); }
                                    }
                                    _ => {}
                                };
                            } else if lower.is_some() {
                                match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                                    Literal(a) => {
                                        for i in 0..a + 1 {
                                            relevant_tp.insert(i);
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        for i in a..b + 1 { relevant_tp.insert(i); }
                                    }
                                    _ => {}
                                };
                            }
                        }

                        for (rec, range) in process_once_time_0_finite(&mut new_beta, &mut obs_seq, interval, relevant_tp) {
                            if !range.is_empty() {
                                let mut vals = Vec::with_capacity(range.len());
                                for x in range {
                                    vals.push(x);
                                }
                                out(vals, rec, &mut results, &mut unique_res);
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
                            let has_tp = unique_beta.contains_key(&tp);
                            let is_contained = if has_tp {
                                unique_beta.entry(tp).or_insert_with(|| HashSet::new()).contains(&tuple)
                            } else { false };

                            if !is_contained {
                                unique_beta.entry(tp).or_insert_with(|| HashSet::new()).insert(tuple.clone());
                                // beta part, subscribe beta
                                // finite interval
                                let vals = process_once_data_finite(tuple.clone(), tp, interval, &mut new_beta, &mut obs_seq);
                                if !vals.is_empty() {
                                    out(vals, tuple, &mut results, &mut unique_res);
                                }
                            }
                        };

                        if level == 2 || level == 3 {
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

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }

                        // no clean up if infinite
                        if let Some(frontier_ts) = tp_to_ts.get(tp) {
                            // compute highest tp
                            let highest_ts = *frontier_ts;
                            new_beta.retain(|k, _v| {
                                // the output is the problem
                                if let Some(beta_ts) = tp_to_ts.get(k) {
                                    let beta_high = beta_ts + interval.get_raw_end();
                                    !(highest_ts > beta_high)
                                } else {
                                    true
                                }
                            });
                        }

                        results.remove(tp);
                        unique_res.remove(tp).unwrap_or_default();
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }

    fn once_a_inf(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // tp -> ts mapping
        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Record>> = HashMap::with_capacity(8);

        // beta tp, beta ts, upper bound, lower bound, produced
        // tuple -> Vec<(beta_tp : usize, lower_bound_output : usize, upper_bound_output : usize)>
        let mut new_beta : HashMap<Vec<Constant>, (usize, usize, usize, bool)> = HashMap::with_capacity(8);

        //let mut received = false;
        let mut highest_tp_ts = 0;

        let out = stream_out;
        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Once", Pipeline, Pipeline, move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut notifier = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        // the betas at the tp also need to know about the new ts/tp
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            tp_to_ts.entry(tp).or_insert_with(|| ts);
                            obs_seq.insert(tp, ts);
                            highest_tp_ts = max(highest_tp_ts, tp);
                        }

                        for (rec, range) in process_once_time_infinite(&mut new_beta, &mut obs_seq, interval, highest_tp_ts) {
                            if !range.is_empty() {
                                let mut vals = Vec::with_capacity(range.len());
                                for x in range {
                                    vals.push(x);
                                }
                                out(vals, rec, &mut results);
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
                            if new_beta.contains_key(&tuple) {
                                let tup = new_beta.get(&tuple).unwrap();
                                let initialized = tup.3;
                                let relevant = tup.0 > tp;

                                if initialized && relevant {
                                    if let Some(beta) = new_beta.get_mut(&tuple) {
                                        if let Some((low, vals)) = process_once_data_infinite_addition(tp, beta.1, interval, &mut obs_seq) {
                                            if !vals.is_empty() {
                                                out(vals, tuple, &mut results);
                                            }
                                            beta.1 = low
                                        }
                                        beta.0 = tp;
                                    }
                                } else if relevant {
                                    new_beta.remove(&tuple);
                                    let vals = process_once_data_infinite(tuple.clone(), tp, highest_tp_ts, interval, &mut new_beta, &mut obs_seq);
                                    if !vals.is_empty() {
                                        out(vals, tuple, &mut results);
                                    }
                                }
                            } else {
                                // enter new one
                                let vals = process_once_data_infinite(tuple.clone(), tp, highest_tp_ts, interval,&mut new_beta, &mut obs_seq);
                                if !vals.is_empty() {
                                    out(vals, tuple, &mut results);
                                }
                            }
                        };

                        if level == 2 || level == 3 {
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

                notifier.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }
                        results.remove(tp);
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (attrs.clone(), output_stream, output_time, output_data)
    }


    fn once_zero_inf(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, options: OperatorOptions) -> (Vec<String>, Stream<G, Record>, Stream<G, Record>, Stream<G, Record>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let mut betas : HashMap<Vec<Constant>, (usize, usize)> = HashMap::new();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        let mut max_tp = 0;

        let (output, output_time, output_data) = binary_advanced_loop_frontier(&self, &time_stream, "Once Zero Inf",Pipeline, Pipeline, |capability, _| {
            let mut notificator = FrontierNotificator::new();
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut cap = Some(capability);
            let mut results = HashMap::new();

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for _ in time_vec.drain(..) {
                            if tp >= max_tp {
                                max_tp = tp;
                                for (key, tup) in betas.iter_mut() {
                                    if tup.1.clone() < max_tp {
                                        for v in (tup.1.clone() + 1)..max_tp + 1 {
                                            results.entry(v).or_insert(Vec::new()).push(key.clone());
                                        }
                                        tup.1 = max_tp;
                                    }
                                }
                            }
                        };

                        if level == 1 || level == 3 {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            if tp > max_tp {
                                // produce new output for all existing alphas
                                for (key, tup) in betas.iter_mut() {
                                    if tup.1.clone() < tp {
                                        for v in (tup.1.clone() + 1)..tp + 1 {
                                            results.entry(v).or_insert(Vec::new()).push(key.clone());
                                        }
                                        tup.1 = tp;
                                    }
                                }
                            }

                            max_tp = max(max_tp, tp);
                            if betas.contains_key(&tuple) {
                                if let Some(tup) = betas.get_mut(&tuple) {
                                    if tp < tup.0 {
                                        for v in tp..tup.0 {
                                            results.entry(v).or_insert(Vec::new()).push(tuple.clone());
                                        }
                                        tup.0 = tp;
                                    }
                                }
                            } else {
                                // add new beta
                                betas.insert(tuple.clone(), (tp, max_tp));
                                for v in tp..max_tp + 1 {
                                    results.entry(v).or_insert(Vec::new()).push(tuple.clone());
                                }
                            }
                        }

                        if level == 2 || level == 3 {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                // notify
                notificator.for_each(&[time_input.frontier(), data_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }
                        results.remove(&tp);
                    }
                });

                if [data_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });
        (attrs.clone(), output, output_time, output_data)
    }

    fn neg_since(self, visitor: &mut usize, rhs_stream: Stream<G, Record>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, Record>) {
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
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Record>> = HashMap::with_capacity(8);
        let mode = true;

        let mut unique_beta : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);
        let mut unique_res : HashMap<usize, HashSet<Vec<Constant>>> = HashMap::with_capacity(8);

        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Negative Since",Pipeline, Pipeline, Pipeline, move |_, _| {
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
                    if let TimePoint(tp) = time.time().clone() {
                        // given the alphas and betas, eliminate betas and or output values
                        out(anti_temporal_since(tp, &mut alphas, &mut time_table, interval), &mut results, &mut unique_res);

                        // send results
                        results.iter_mut().for_each(|(tp_tmp, data)| {
                            output.session(&time.delayed(&TimePoint(*tp_tmp))).give_iterator(data.drain(..));
                        });

                        results.remove(&tp);
                        unique_beta.remove(&tp);
                        unique_res.remove(&tp);
                    }
                });
            }
        });

        (rhs_attrs.clone(), output_stream)
    }
}

pub fn mem_since(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    let mut is_left_infinite = false;
    let mut a = 0;
    let mut is_right_infinite = false;
    let mut b = 0;

    //println!("B: {beta_ts}  A: {alpha_ts}");

    match time_interval.get_start() {
        None => is_left_infinite = true,
        Some(x) => a = x,
    }

    match time_interval.get_end() {
        None => is_right_infinite = true,
        Some(x) => b = x,
    }

    if !is_right_infinite && !is_left_infinite {
        // [a, b] interval
        return beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
    }

    if is_right_infinite && !(a > alpha_ts) {
        // [a, inf) interval
        return beta_ts <= alpha_ts - a
    }

    return false
}

fn prev_successor(tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Record> {
    let mut result : Vec<Record> = Vec::new();
    if tp > 0 {
        if !tp_to_ts.contains_key(&tp) {
            if let Some(stashed_tuples) = stash.get_mut(&(tp-1)) {
                let previous = *tp_to_ts.get(&(tp-1)).unwrap_or(&0);
                for tup in stashed_tuples.drain(..) {
                    if mem_since(previous, current, time_interval) {
                        result.push(tup)
                    }
                }
            }
        }
    }
    result
}

fn prev_empty_stash(stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Record)> {
    let mut result = Vec::new();
    stash.iter_mut().for_each(|(k_tp, v_tuple)| {
        let exists = tp_to_ts.contains_key(k_tp);
        let next_exists = tp_to_ts.contains_key(&(k_tp+1));

        v_tuple.retain(|tup| {
            if exists && next_exists {
                let current= *tp_to_ts.get(k_tp).unwrap_or(&0);
                let next = *tp_to_ts.get(&(k_tp+1)).unwrap_or(&0);
                if mem_since(current, next, time_interval) {
                    result.push((*k_tp+1, tup.clone()));
                }
                false
            } else {
                true
            }
        });
    });

    result
}

fn prev_predecessor(tuple : Vec<Constant>, tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Record> {
    let mut result : Vec<Record> = Vec::new();
    if tp_to_ts.contains_key(&(tp+1)) {
        let next = *tp_to_ts.get(&(tp+1)).unwrap_or(&0);
        if mem_since(current, next, time_interval) {
            result.push(tuple)
        }
    } else {
        stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple);
    }
    result
}

fn process_once_time_infinite(betas : &mut HashMap<Vec<Constant>, (usize, usize, usize, bool)>, obs_seq : &mut ObservationSequence, interval: TimeInterval, highest_tp: usize) -> HashMap<Vec<Constant>, HashSet<usize>> {
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for (rec, val) in betas.iter_mut() {
        let beta_tp = val.0;
        match obs_seq.associated_interval_tp(beta_tp) {
            Literal(beta_ts) => {
                //println!("Literal case");
                let lower_bound_ts = beta_ts + interval.get_raw_start();
                match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                    Literal(a) => {
                        //println!("  Literal low {a} highest {}", highest_tp);
                        let x = process_interval(val, a, highest_tp);
                        if !x.is_empty() {
                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                            for n in x {
                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                            }
                        }
                    }
                    InfinityIntervalsReturn::Interval(low, b) => {
                        //println!("  Interval");
                        let high = if highest_tp > b { highest_tp } else { b };
                        let x = process_interval(val, low, high);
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
            // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
            InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
                //println!("Interval case");
                let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                // compute potential intersection
                match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                    Literal(low) => {
                        //println!("  Literal");
                        let x = process_interval(val, low, highest_tp);
                        if !x.is_empty() {
                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                            for n in x {
                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                            }
                        }
                    }
                    InfinityIntervalsReturn::Interval(low, b) => {
                        //println!("  Interval");
                        let high = if highest_tp > b { highest_tp } else { b };
                        let x = process_interval(val, low, high);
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
            _ => {}
        }
    }
    //println!("");
    return res
}
fn process_once_data_infinite(tuple: Vec<Constant>, tp: usize, highest_tp_ts: usize, interval: TimeInterval, betas: &mut HashMap<Vec<Constant>, (usize, usize, usize, bool)>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("Beta infinite in @{}  {:?}", tp, tuple);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("Literal Case");
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            //println!("Lower bound {}", lower_bound_ts);
            match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                Literal(low) => {
                    let vals : Vec<usize> = (low..highest_tp_ts+1).collect();
                    //println!("  Literal tp@{}  a{}", low, highest_tp_ts);
                    //println!("  {:?}", (tp, low, highest_tp_ts, true));
                    betas.insert(tuple, (tp, low, highest_tp_ts, true));
                    vals
                }
                InfinityIntervalsReturn::Interval(low, b) => {
                    let up = if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up+1).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    betas.insert(tuple, (tp, low, up, true));
                    vals
                }
                InfinityIntervalsReturn::Empty => {
                    betas.insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
            //println!("Interval Case");
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            // compute potential intersection
            match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                Literal(low) => {
                    //println!("  Literal tp@{}  a{}", tp, a);
                    let vals : Vec<usize> = (low..highest_tp_ts+1).collect();
                    //println!("  Literal tp@{}  low {} up {}", tp, low, highest_tp_ts);
                    betas.insert(tuple, (tp, low, highest_tp_ts, true));
                    vals
                }
                InfinityIntervalsReturn::Interval(low, b) => {
                    //println!("  Interval tp@{}  a{} b{}", tp, a, b);
                    let up= if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up+1).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    betas.insert(tuple, (tp, low, up, true));
                    vals
                }
                _ => {
                    //println!("  Empty");
                    betas.insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        _ => {
            betas.insert(tuple, (tp, 0, 0, false));
            vec![]
        }
    };
}

fn process_once_data_infinite_addition(tp: usize, highest_tp_ts: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) ->  Option<(usize, Vec<usize>)> {
    //println!("Beta infinite in @{}  {:?}", tp, tuple);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("Literal Case");
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            //println!("Lower bound {}", lower_bound_ts);
            match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                Literal(low) => {
                    let vals : Vec<usize> = (low..highest_tp_ts).collect();
                    //println!("  Literal tp@{}  a{}", low, highest_tp_ts);
                    //println!("  {:?}", (tp, low, highest_tp_ts, true));
                    Some((low, vals))
                }
                InfinityIntervalsReturn::Interval(low, b) => {
                    let up = if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    Some((low, vals))
                }
                InfinityIntervalsReturn::Empty => {
                    None
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
            //println!("Interval Case");
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            // compute potential intersection
            match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                Literal(low) => {
                    //println!("  Literal tp@{}  a{}", tp, a);
                    let vals : Vec<usize> = (low..highest_tp_ts).collect();
                    //println!("  Literal tp@{}  low {} up {}", tp, low, highest_tp_ts);
                    Some((low, vals))
                }
                InfinityIntervalsReturn::Interval(low, b) => {
                    //println!("  Interval tp@{}  a{} b{}", tp, a, b);
                    let up= if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    Some((low, vals))
                }
                _ => {
                    None
                }
            }
        }
        _ => {
            None
        }
    };
}


fn process_once_time_a_finite(betas : &mut HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    //println!("     relevant tps {:?}", relevant_tps);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (rec, val) in beta.iter_mut() {
                let beta_tp = val.0;
                //println!("     rec {:?}\n     Obs {:?}", rec.clone(), obs_seq.observations);
                //println!("{beta_tp}  relevant {relevant_tp}");
                match obs_seq.associated_interval_tp(beta_tp) {
                    Literal(beta_ts) => {
                        //println!("          Literal case {:?}", rec);
                        let lower_bound_ts = beta_ts + interval.get_raw_start();
                        let upper_bound_ts = beta_ts + interval.get_raw_end();

                        //println!("              low {} upper {}", lower_bound_ts, upper_bound_ts);
                        match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                            Literal(b) => {
                                //println!("         Literal");
                                if interval.get_raw_start() == 0 {
                                    //println!("            Literal case {} {}", beta_tp, b);
                                    let x = process_interval(val, beta_tp, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                } else {
                                    let x = process_literal(val, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                            }
                            InfinityIntervalsReturn::Interval(a, b) => {
                                let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                let x = process_interval(val, low, b);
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
                    InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                        //println!("          Interval case {:?}", rec);
                        let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                        let fst_upper_bound_ts = low_ts + interval.get_raw_end();

                        match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                            Literal(b) => {
                                //println!("              Literal case {} {}", beta_tp, b);
                                if interval.get_raw_start() == 0 {
                                    let x = process_interval(val, beta_tp, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                } else {
                                    //println!("              process Literal");
                                    let x = process_literal(val, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                            }
                            InfinityIntervalsReturn::Interval(a, b) => {
                                //println!("              Interval @{}  {} {}\n", beta_tp, a, b);
                                let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                let x = process_interval(val, low, b);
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
                    _ => {}
                }
            }
        }
    }
    res
}

fn process_once_time_0_finite(betas : &mut HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    //println!("     relevant tps {:?}", relevant_tps);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (rec, val) in beta.iter_mut() {
                let beta_tp = val.0;
                //println!("     rec {:?}\n     Obs {:?}", rec.clone(), obs_seq.observations);
                //println!("{beta_tp}  relevant {relevant_tp}");
                match obs_seq.associated_interval_tp(beta_tp) {
                    Literal(beta_ts) => {
                        //println!("          Literal case {:?}", rec);
                        let lower_bound_ts = beta_ts + interval.get_raw_start();
                        let upper_bound_ts = beta_ts + interval.get_raw_end();

                        //println!("              low {} upper {}", lower_bound_ts, upper_bound_ts);
                        match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                            Literal(b) => {
                                //println!("         Literal");
                                if interval.get_raw_start() == 0 {
                                    //println!("            Literal case {} {}", beta_tp, b);
                                    let x = process_interval(val, beta_tp, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                } else {
                                    let x = process_literal(val, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                            }
                            InfinityIntervalsReturn::Interval(a, b) => {
                                let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                let x = process_interval(val, low, b);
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
                    InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                        //println!("          Interval case {:?}", rec);
                        let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                        let fst_upper_bound_ts = low_ts + interval.get_raw_end();

                        match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                            Literal(b) => {
                                //println!("              Literal case {} {}", beta_tp, b);
                                if interval.get_raw_start() == 0 {
                                    let x = process_interval(val, beta_tp, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                } else {
                                    //println!("              process Literal");
                                    let x = process_literal(val, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                            }
                            InfinityIntervalsReturn::Interval(a, b) => {
                                //println!("              Interval @{}  {} {}\n", beta_tp, a, b);
                                let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                let x = process_interval(val, low, b);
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
                    _ => {}
                }
            }
        }
    }
    res
}


fn process_once_data_finite(tuple: Vec<Constant>, tp: usize, interval: TimeInterval, betas: &mut HashMap<usize, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Finite");
    //println!("      Rec {:?}     OBS: {:?}", tuple.clone(), obs_seq.observations);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case {:?}", tuple);
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();

            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => {
                    //println!("              Literal @{}  b{}\n", tp, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, b, b, true));
                        vec![b]
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        let vals : Vec<usize> = (a..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, a, b, true));
                        vals
                    }
                }
                _ => {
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
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            //println!("          Interval case {} {} {:?}", low_ts, up_ts, tuple);
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right


            //println!("{:?}", obs_seq.observations);
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => {
                    //println!("              Literal @{}  {} a{} b{}\n", tp, b, snd_lower_bound_ts, fst_upper_bound_ts);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, b, b, true));
                        vec![b]
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        let vals : Vec<usize> = (a..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new()).insert(tuple, (tp, a, b, true));
                        vals
                    }
                }
                _ => {
                    // println!("              Interval Empty @{}\n", tp);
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

// todo reconsider alpha frontier as most important
fn anti_temporal_since(frontier_tp : usize, alphas : &mut HashMap<Vec<Constant>, (PartialSequence, HashMap<usize, Vec<Vec<Constant>>>)>, tp_to_ts : &mut HashMap<usize, usize>, interval : TimeInterval) -> Vec<(usize, Vec<Constant>)> {
    let mut res = Vec::new();
    let frontier_ts = *tp_to_ts.entry(frontier_tp).or_default();

    let mut keys = Vec::with_capacity(alphas.len());
    for key in alphas.keys() {
        keys.push(key.clone());
    }

    for key in keys {
        let (alpha_ds, tmp) = alphas.entry(key).or_default();
        for (sub, values) in tmp.iter_mut() {
            if *sub < frontier_tp {
                values.retain(|tup| {
                    // need to consider that frontier tp is above bound
                    if !contains(alpha_ds.satisfactions.clone(), frontier_tp) {
                        let beta_ts = *tp_to_ts.entry(sub.clone()).or_default();
                        let outdated = if !interval.is_infinite() { false } else { beta_ts + interval.get_raw_end() > frontier_ts };
                        if outdated {
                            false
                        } else {
                            if mem_since(beta_ts, frontier_ts, interval) {
                                res.push((frontier_tp, tup.clone()));
                            }
                            true
                        }
                    } else {
                        false
                    }
                });
            }
        }
        tmp.retain(|_,v| {!v.is_empty()});
    }

    return res
}