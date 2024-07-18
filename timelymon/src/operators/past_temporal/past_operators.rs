use std::cmp::max;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Antichain;
use crate::types::{OperatorOptions, Valuation, TDataTime};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{init_overlap_free_partial_past, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::{init_overlap_free_past, OverlapFreeSequencesPast};
use crate::operators::data_structures::partial_sequence::{contains, PartialSequence, SatisfactionDs};
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys_values};
use crate::operators::operator_templates::{binary_advanced_loop_frontier, ternary_frontier};
use crate::operators::temporal_shared_functions::{deduplicated_output, not_deduplicated_output, process_alpha, process_beta, store_alpha, stream_out_range};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;

pub trait PastOperators<G: Scope<Timestamp = TDataTime>> {
    fn since(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Valuation>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn since_finite(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Valuation>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Valuation>);//, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>);

    fn since_infinite(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Valuation>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Valuation>);//, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>);

    fn prev(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval : TimeInterval
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn prev_zero_inf(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
    ) -> (Vec<String>, Stream<G, Valuation>);

    fn once_finite(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>);

    fn once_infinite(
        &self,
        visitor: &mut usize,
        time_stream: &Stream<G, usize>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions
    ) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>);

    fn neg_since(
        self,
        visitor: &mut usize,
        rhs_stream: Stream<G, Valuation>,
        time_stream: Stream<G, usize>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        deduplication: bool,
    ) -> (Vec<String>, Stream<G, Valuation>);
}

impl<G: Scope<Timestamp = TDataTime>> PastOperators<G> for Stream<G, Valuation> {
    fn since(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool,) -> (Vec<String>, Stream<G, Valuation>) {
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
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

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

    fn since_finite(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>) {//}, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        println!("Since finite ");

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_past_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let out = stream_out_range;
        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Since", Pipeline, Pipeline, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output| {//, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in time_vec.drain(..) {
                            //println!("@{tp} Time {ts}");
                            obs_seq.insert(tp, ts);
                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (_, alpha) in alphas.iter_mut() {
                                for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone()) {
                                    if !vals.is_empty() {
                                        out(vals, tup, &mut results);
                                    }
                                }
                            }
                        }

                        if level == 1 || level == 3 {
                            //time_output.session(&time).give(vec![]);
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
                            //println!("@{tp} Alpha: {:?}", tuple);
                            // new process alpha
                            if alphas.contains_key(&tuple) {
                                // attempt update
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            out(vals, tup, &mut results);
                                        }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_past(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() {
                                        out(vals, tup, &mut results);
                                    }
                                }
                                alphas.insert(tuple, Box::new(pseq));
                            }
                        };

                        if level == 2 || level == 3 {
                            //alpha_output.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            //println!("@{tp} Beta: {:?}", tuple);
                            // new process beta
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            let mut result = None;
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    result = Some(res);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_past(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                result = Some(res);
                                alphas.insert(key_assignments, Box::new(pseq));
                            }

                            if let Some(res) = result {
                                out(res.1, res.0, &mut results);
                            }
                        };

                        if level == 2 || level == 3 {
                            //beta_output.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });


                if let Some(capas) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        let new_cap = &capas.delayed(&TimePoint(tp_tmp));
                        output.session(new_cap).give_iterator(data.drain(..));
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        alphas.retain(|_, alpha| {
                            !alpha.clean_up(tp, &mut obs_seq)
                        });

                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream)//, alpha_feedback, beta_feedback, time_feedback)
    }

    fn since_infinite(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>) {
        // update visitor
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        println!("Since infinite");

        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let level = options.get_past_flow_control_level();
        let relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };

        let out = stream_out_range;
        let output_stream = ternary_frontier(self, rhs_stream, time_stream, "Since", Pipeline, Pipeline, Pipeline, move |capability, _| {
            //let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut notificator = FrontierNotificator::new();
            let mut cap = Some(capability);

            move |time_input, lhs_input,  rhs_input, output| {//, alpha_output, beta_output, time_output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(_tp) = time.time().clone() {
                        /*notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        for ts in time_vec.drain(..) {
                            //println!("@{tp} Time {ts}");
                            obs_seq.insert(tp, ts);
                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (_, alpha) in alphas.iter_mut() {
                                for (tup, vals) in alpha.insert_time(&mut obs_seq, relevant_range.clone()) {
                                    if !vals.is_empty() {
                                        out(vals, tup, &mut results);
                                    }
                                }
                            }
                        }

                        if level == 1 || level == 3 {
                            //time_output.session(&time).give(vec![]);
                        }*/
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        for tuple in lhs_vec.drain(..) {
                            //println!("\n@{tp} Alpha: {:?}", tuple);
                            // new process alpha
                            if alphas.contains_key(&tuple) {
                                // attempt update
                                if let Some(pseq) = alphas.get_mut(&tuple) {
                                    for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            out(vals, tup, &mut results);
                                        }
                                    }
                                }
                            } else {
                                // create ds entry and done
                                let mut pseq = init_overlap_free_partial_past(interval);
                                for (tup, vals) in pseq.insert_alpha(tp, &mut obs_seq) {
                                    if !vals.is_empty() {
                                        out(vals, tup, &mut results);
                                    }
                                }
                                alphas.insert(tuple, Box::new(pseq));
                            }
                        };

                        if level == 2 || level == 3 {
                            //alpha_output.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });


                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            //println!("\n@{tp} Beta: {:?}", tuple);
                            // new process beta
                            let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());
                            let mut result = None;
                            if alphas.contains_key(&key_assignments) {
                                if let Some(pseq) = alphas.get_mut(&key_assignments) {
                                    let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                    result = Some(res);
                                }
                            } else {
                                let mut pseq = init_overlap_free_partial_past(interval);
                                let res = pseq.insert_beta(tuple, tp, &mut obs_seq);
                                result = Some(res);
                                alphas.insert(key_assignments, Box::new(pseq));
                            }

                            if let Some(res) = result {
                                out(res.1, res.0, &mut results);
                            }
                        };

                        if level == 2 || level == 3 {
                            //beta_output.session(&time).give(vec![]);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });


                if let Some(capas) = cap.as_mut() {
                    results.drain().for_each(|(tp_tmp, mut data)| {
                        let new_cap = &capas.delayed(&TimePoint(tp_tmp));
                        output.session(new_cap).give_iterator(data.drain(..));
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        alphas.retain(|_, alpha| {
                            !alpha.clean_up(tp, &mut obs_seq)
                        });

                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(tp));
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (rhs_attrs.clone(), output_stream)
    }

    fn prev(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Valuation>) {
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

    fn prev_zero_inf(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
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

    fn once_finite(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        println!("ONCE finite\n   [{:?},{:?})", interval.get_raw_start(), interval.get_raw_end());

        let once_relevant_range = if interval.get_raw_start() == 0 { relevant_range_0_b } else { relevant_range_a_b };
        let out = stream_out_range;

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
                        let mut relevant_range_opt : Option<Range<usize>> = None;
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            obs_seq.insert(tp, ts);

                            let a = interval.get_raw_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if b > ts { None } else { Some(ts - b) };
                            relevant_range_opt = once_relevant_range(lower, upper, &mut obs_seq, tp);
                        }

                        if let Some(relevant_range) = relevant_range_opt {
                            for (beta, beta_sats) in betas.iter_mut() {
                                //println!("\n@{index} Update {:?}", beta);
                                let res = beta_sats.update(interval, &mut obs_seq, relevant_range.clone());
                                //println!("  Res {:?}", res);
                                if !res.is_empty() {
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
                            /*let is = tuple.clone() == vec![Int(1), Int(1)];
                            if is {
                                println!("\n@{index} Insert {:?}", tuple);
                            }*/
                            let vals = if betas.contains_key(&tuple) {
                                if let Some(beta_sats) = betas.get_mut(&tuple) {
                                    beta_sats.insert(tp, interval, &mut obs_seq)
                                } else {
                                    vec![]
                                }
                            } else {
                                let mut beta_sats = init_overlap_free_past(interval);
                                let res = beta_sats.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), Box::new(beta_sats));
                                res
                            };

                            if !vals.is_empty() {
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
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(*tp));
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

    fn once_infinite(&self, visitor: &mut usize, time_stream: &Stream<G, usize>, attrs: &Vec<String>, interval: TimeInterval, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>) {
        *visitor = visitor.clone() + 1;
        // get the common subset and the location of the key variables in the rhs
        // data structures
        let mut obs_seq = ObservationSequence::init();
        let level = options.get_past_flow_control_level();
        let top_chain = Antichain::from_elem(Top);
        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> = HashMap::with_capacity(8);
        println!("ONCE infinite\n   [{:?},*)", interval.get_raw_start());

        let out = stream_out_range;
        let (output_stream, output_time, output_data) = binary_advanced_loop_frontier(self, time_stream, "Once", Pipeline, Pipeline, move |capability, _info| {
            let mut data_vec = Vec::new();
            let mut time_vec = Vec::new();
            let mut notifier = FrontierNotificator::new();
            let mut cap = Some(capability);

            let mut highest_tp = 0;

            move |time_input, data_input, output, time_feedback, data_feedback| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        //println!("----------------------- {:?}", tp);
                        highest_tp = max(highest_tp, tp);
                        notifier.notify_at(time.delayed(&TimePoint(tp)));
                        // the betas at the tp also need to know about the new ts/tp
                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            if interval.get_raw_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }
                        }

                        for (tuple, beta) in betas.iter_mut() {
                            if beta.relevant(tp) {
                                //println!("\nUpdate {:?}", tuple);
                                beta.set_max_tp(highest_tp);
                                //println!("  Update max");
                                let res = beta.update(interval, &mut obs_seq, 0..0);
                                //println!("  Res {:?}", res);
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
                        highest_tp = max(highest_tp, tp);
                        data.swap(&mut data_vec);
                        for tuple in data_vec.drain(..) {
                            //println!("\nInsert {:?}", tuple);
                            let res = if betas.contains_key(&tuple) {
                                if let Some(beta) = betas.get_mut(&tuple) {
                                    beta.set_max_tp(highest_tp);
                                    beta.insert(tp, interval, &mut obs_seq)
                                } else {
                                    vec![]
                                }
                            } else {
                                let mut beta = init_overlap_free_past(interval);
                                beta.set_max_tp(highest_tp);
                                let x = beta.insert(tp, interval, &mut obs_seq);
                                betas.insert(tuple.clone(), Box::new(beta));
                                x
                            };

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
                        if let Some(cap) = cap.as_mut() {
                           cap.downgrade(&TimePoint(*tp));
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

    fn neg_since(self, visitor: &mut usize, rhs_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, deduplication: bool) -> (Vec<String>, Stream<G, Valuation>) {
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
        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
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

fn relevant_range_a_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, tp: usize) -> Option<Range<usize>> {
    //println!("Lower {:?}    Upper {:?}", lower, upper);
    let mut range = Some(tp..tp);
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(a..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            }
            _ => {}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => {
                range = Some(build_range(0..a+1, tp))
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                range = Some(build_range(a..b+1, tp))
            }
            _ => {}
        }
    };

    range
}

fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
    if tp < range.end {
        tp..range.end
    } else if tp > range.end {
        range.start..tp+1
    } else {
        range
    }
}

pub fn relevant_range_0_b(lower: Option<usize>, upper: Option<usize>, obs_seq: &mut ObservationSequence, _tp: usize) -> Option<Range<usize>> {
    if lower.is_some() && upper.is_some() {
        match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
            Literal(a) => {
                Some(a..a+1)
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                Some(a..b+1)
            }
            _ => {None}
        }
    } else if lower.is_some() {
        match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
            Literal(a) => {
                Some(0..a+1)
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                Some(a..b+1)
            }
            _ => {None}
        }
    } else {
        None
    }
}


pub fn mem_since(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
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
        // [a, b] interval
        return beta_ts + a <= alpha_ts && alpha_ts <= beta_ts + b
    }

    if is_right_infinite && !(a > alpha_ts) {
        // [a, inf) interval
        return beta_ts <= alpha_ts - a
    }

    return false
}

fn prev_successor(tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Valuation> {
    let mut result : Vec<Valuation> = Vec::new();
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

fn prev_empty_stash(stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<(usize, Valuation)> {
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

fn prev_predecessor(tuple : Vec<Constant>, tp : usize, current : usize, stash: &mut HashMap<usize, Vec<Vec<Constant>>>, tp_to_ts: &mut HashMap<usize, usize>, time_interval: TimeInterval) -> Vec<Valuation> {
    let mut result : Vec<Valuation> = Vec::new();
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