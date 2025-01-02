use std::cmp::{max, min};
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use itertools::Itertools;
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
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_sequences::future::overlap_free_sequence::{init_overlap_free_future, OverlapFreeSequencesFuture};
use crate::operators::data_structures::partial_sequence::{contains, PartialSequence, SatisfactionDs};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::{binary_advanced_loop_frontier, ternary_frontier, ternary_frontier_flow_control};
use crate::operators::temporal_shared_functions::{build_range, deduplicated_output, not_deduplicated_output, process_alpha, process_beta, store_alpha, stream_out_range};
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
        println!("Until finite {:?}", interval);

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Future);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let index = self.scope().index();

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_future_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let out = stream_out_range;
        let (output_stream, alpha_feedback, beta_feedback, time_feedback) = ternary_frontier_flow_control(self, rhs_stream, time_stream, "Until finite", Pipeline, Pipeline, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in time_vec.drain(..) {
                            obs_seq.insert(tp, ts);
                            relevant_range_opt = relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (_, alpha) in alphas.iter_mut() {
                                for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone(), tp) {
                                    if !vals.is_empty() {
                                        dprintln(format!("@{:?} Ind {index} Time: {:?}  B {:?}\n Time Vals: {:?}\n\n", tp, tup, interval.get_raw_end(), vals));
                                        out(vals, tup, &mut results);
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
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            // new process alpha
                            if alphas.contains_key(&tuple) {
                                // attempt update
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            dprintln(format!("@{tp} Ind {index} Alpha B {:?}\n Alpha Vals {:?}\n\n", interval.get_raw_end(), vals));
                                            out(vals, tup, &mut results); }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_future(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() {
                                        out(vals, tup, &mut results);
                                    }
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
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    dprintln(format!("@{tp} Ind {index} Beta: {:?}  B {:?}\n Out {:?}\n\n", res.0, interval.get_raw_end(), res.1));
                                    out(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_future(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                dprintln(format!("\n\n@{tp} Ind {index} Beta: {:?}  B {:?}\n Out {:?}", res.0, interval.get_raw_end(), res.1));
                                out(res.1, res.0, &mut results);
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
                                //println!("Cut_off {:?}", cut_off);
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(a));
                                        }

                                        alphas.retain(|_, beta| {
                                            beta.clean_up(a, &mut obs_seq, None)
                                        });

                                        //println!("@{:?} frontier  a {:?}", tp, a);
                                        //println!("  before {:?}", obs_seq.observations);
                                        obs_seq.clean_up(a);
                                        //println!("  after  {:?}", obs_seq.observations);

                                        /*println!("@{:?} frontier  a {:?}", tp, a);
                                        if a > 0 {
                                            //println!("  before {:?}", obs_seq.observations);
                                            //obs_seq.clean_up(a);//a-1);
                                            //println!("  after  {:?}", obs_seq.observations);
                                        }*/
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
        println!("Until infinite {:?}", interval);

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init(Future);
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let index = self.scope().index();

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_future_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let out = stream_out_range;
        let (output_stream, alpha_feedback, beta_feedback, time_feedback) = ternary_frontier_flow_control(self, rhs_stream, time_stream, "Until finite", Pipeline, Pipeline, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in time_vec.drain(..) {
                            obs_seq.insert(tp, ts);
                            relevant_range_opt = relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
                        }

                        if interval.get_raw_start() != 0 {
                            if let Some(relevant_range) = relevant_range_opt {
                                for (_, alpha) in alphas.iter_mut() {
                                    for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone(), tp) {
                                        if !vals.is_empty() {
                                            dprintln(format!("@{:?} Ind {index} Time: {:?}  B {:?}\n Time Vals: {:?}\n\n", tp, tup, interval.get_raw_end(), vals));
                                            out(vals, tup, &mut results);
                                        }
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
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            // new process alpha
                            if alphas.contains_key(&tuple) {
                                // attempt update
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            dprintln(format!("@{tp} Ind {index} Alpha B {:?}\n Alpha Vals {:?}\n\n", interval.get_raw_end(), vals));
                                            out(vals, tup, &mut results); }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_future(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() { out(vals, tup, &mut results); }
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
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    dprintln(format!("@{tp} Ind {index} Beta: {:?}  B {:?}\n Out {:?}\n\n", res.0, interval.get_raw_end(), res.1));
                                    out(res.1, res.0, &mut results);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_future(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                dprintln(format!("\n\n@{tp} Ind {index} Beta: {:?}  B {:?}\n Out {:?}", res.0, interval.get_raw_end(), res.1));
                                out(res.1, res.0, &mut results);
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
                                //println!("Cut_off {:?}", cut_off);
                                match obs_seq.associated_interval_ts_exact(cut_off, cut_off) {
                                    Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                                        let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                                        let mut no_gap = false;
                                        alphas.iter_mut().for_each(|(_, pseq)| {
                                            if let Some(gap) = pseq.get_pseq().clone().has_gap(*tp) {
                                                gaps.push(gap)
                                            } else { no_gap = true }
                                        });

                                        //println!("Gaps {:?}\n  {:?}", gaps, no_gap);
                                        let max_gap = if !no_gap && !gaps.is_empty() { gaps.iter().max() } else { None };
                                        if let Some(max_gaps) = max_gap {
                                            if let Some(cap) = cap.as_mut() {
                                                //println!("Update to cap {:?}", min_gaps);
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
        let mut obs_seq = ObservationSequence::init(Future);
        let level = options.get_future_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = HashMap::with_capacity(8);

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };
        let out = stream_out_range;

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
                            relevant_range_opt = once_relevant_range(ts + interval.get_raw_start(), ts + interval.get_raw_end(), &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (beta, beta_sats) in betas.iter_mut() {
                                //dprintln(format!("\n\n@{tp}  Time {:?}  B {:?}", beta, interval.get_raw_end()));
                                let res = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                if !res.is_empty() {
                                    //dprintln(format!("Time {:?}", res));
                                    out(res, beta.clone(), &mut results);
                                }
                            }
                        }

                        if level == Simple || level == Advanced {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } //else { output.session(&time).give(vec![]); }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            //dprintln(format!("\n\n@{tp}  Beta {:?}  B {:?}", tuple, interval.get_raw_end()));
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
                                //dprintln(format!("Beta {:?}", vals));
                                out(vals, tuple, &mut results);
                            }
                        };

                        if level == Simple || level == Advanced {
                            //println!("Feedback");
                            data_feedback.session(&time).give(vec![]);
                        }
                    } //else { output.session(&time).give(vec![]); }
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
        let out = stream_out_range;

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
                            if interval.get_raw_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                //dprintln(format!("\n\n@{tp}  Time {:?}  B {:?}", tuple, interval.get_raw_start()));
                                let res = beta.update(interval, &mut obs_seq, 0..0);
                                //dprintln(format!("Time {:?}", res));
                                out(res, tuple.clone(), &mut results);
                            }
                        }

                        if level == Simple || level == Advanced {
                            time_feedback.session(&time).give(vec![]);
                        }
                    } //else { output.session(&time).give(vec![]); }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            //dprintln(format!("\n\n@{tp}  Beta {:?}  B {:?}", tuple, interval.get_raw_start()));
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
                            //dprintln(format!("Beta {:?}", res));
                            out(res, tuple, &mut results);
                        };

                        if level == Simple || level == Advanced {
                            data_feedback.session(&time).give(vec![]);
                        }
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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
                    } //else { output.session(&time).give(vec![]); }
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

fn relevant_range_0_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => { Some(a..a+1) }
        InfinityIntervalsReturn::Interval(a, b) => { Some(a..b+1) }
        _ => { None }
    }
}

fn relevant_range_a_b(lower: usize, upper: usize, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper) {
        Literal(a) => { Some(build_range(a..a + 1, tp)) }
        InfinityIntervalsReturn::Interval(a, b) => { Some(build_range(a..b + 1, tp)) }
        _ => { Some(tp..tp) }
    }
}

