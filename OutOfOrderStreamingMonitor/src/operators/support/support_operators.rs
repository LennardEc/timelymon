use std::collections::HashMap;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Exchange, Operator};
use timely::dataflow::operators::generic::operator::empty;
use crate::constants::calculate_hash;
use crate::operators::non_temporal_shared_functions::{find_common_bound_variables, split_keys_ref};
use crate::types::{OperatorOptions, TDataTime, flatten_transmission_ranges, TransmissionType, DistributeSide, DistributeOperator, TransmissionRange, DistributeOperatorType};
use crate::types::TDataTime::TimePoint;
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::operators::Map;
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::operators::aggregation::aggregation::get_group_by_indices;
use crate::operators::operator_templates::general_operators_template::binary_sink;
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TransmissionRange::{Multiple, Single};

pub trait SupportOperators<G: Scope<Timestamp = TDataTime>> {
    fn distribute(&self, side: DistributeSide, operator: DistributeOperator, operation_type: DistributeOperatorType, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> MonitorStream<G>;
    fn distribute_agg(&self, side: DistributeSide, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, group_by: &Vec<String>) -> MonitorStream<G>;
    fn partition_hashing(&self,  bucket_size: usize) -> MonitorStream<G>;
    fn sink_costume(&self, time_stream: Stream<G, usize>, options: OperatorOptions) -> MonitorStream<G>;
}

impl<G: Scope<Timestamp = TDataTime>> SupportOperators<G> for MonitorStream<G> {
    // // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(&self, side: DistributeSide, operator: DistributeOperator, operation_type: DistributeOperatorType, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> MonitorStream<G> {
        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side == DistributeSide::LHS {
            if lhs_key_indices.is_empty() && operator == DistributeOperator::Relational { (0..lhs_attrs.len()).collect::<Vec<usize>>() } else { lhs_key_indices }
        } else {
            if rhs_key_indices.is_empty() { (0..rhs_attrs.len()).collect::<Vec<usize>>() } else { rhs_key_indices }
        };

        let rational_rhs = side == DistributeSide::RHS && operation_type == DistributeOperatorType::AntiJoin;
        let temporal_lhs = side == DistributeSide::LHS && DistributeOperator::Temporal == operator;
        let output = self
            .flat_map(move |data| {
                let mut results = HashMap::new();
                for (tuple, ranges) in data.into_iter() {
                    let range = if tuple.is_empty() && (temporal_lhs || rational_rhs) { 0..peers } else {
                        let hash = calculate_hash(&split_keys_ref(&tuple, &key_indices));
                        let index = hash % peers;
                        index..index + 1
                    };

                    for ind in range {
                        results.entry(ind as usize).or_insert_with(|| Vec::new()).push((tuple.clone(), ranges.clone()));
                    }
                }
                results
            })
            .exchange(|ix| ix.0 as u64)
            .map(|i| i.1);

        output
    }

    fn distribute_agg(&self, side: DistributeSide, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, group_by: &Vec<String>) -> MonitorStream<G> {
        let peers = self.scope().peers() as u64;

        let group_by_indices = if side == LHS { get_group_by_indices(&lhs_attrs, &group_by) } else { get_group_by_indices(&rhs_attrs, &group_by) };
        let is_rhs = side == RHS;

        let output = self
            .flat_map(move |data| {
                let mut results = HashMap::new();
                for (tuple, ranges) in data.into_iter() {
                    let range = if tuple.is_empty() && is_rhs { 0..peers } else {
                        let hash = calculate_hash(&split_keys_ref(&tuple, &group_by_indices));
                        let index = hash % peers;
                        index..index + 1
                    };

                    for ind in range {
                        results.entry(ind as usize).or_insert_with(|| Vec::new()).push((tuple.clone(), ranges.clone()));
                    }
                }
                results
            })
            .exchange(|ix| ix.0 as u64)
            .map(|i| i.1);

        output
    }


    fn partition_hashing(&self, bucket_size: usize) -> MonitorStream<G> {
        let peers = self.scope().peers() as u64;
        let adj_bucket_size = bucket_size+1;

        let output = self.flat_map(move |data| {
            let mut results: Vec<(usize, TransmissionType)> = Vec::with_capacity(peers as usize);
            for ind in 0..peers { results.insert(ind as usize, (ind as usize, vec![])); }

            for (tuple, ranges) in data.iter() {
                let ranges = split_ranges_into_global_segments(ranges.clone(), adj_bucket_size, peers as usize);
                for (index, range) in ranges.iter() {
                    results.push((*index, vec![(tuple.clone(), range.clone())]));
                }
            }
            results.retain(|(_,y)| { !y.is_empty() });
            results
        }).exchange(|ix| ix.0 as u64)
            .map(|i| i.1);
        output
    }

    fn sink_costume(&self, time_stream: Stream<G, usize>, options: OperatorOptions) -> MonitorStream<G> {
        let out_stream = match options.get_output_mode() {
            0 => {//write to file at the end
                self.unary(Pipeline, "Propagate", |_,_| {
                    move |input, output| {
                        input.for_each(|time, data| {
                            output.session(&time).give_iterator(data.drain(..))
                        });
                    }
                })
            },
            1 => {//print to stdin
                let mut stash: Vec<(usize, Vec<Constant>)> = Vec::with_capacity(8);
                let mut tp_to_ts = HashMap::with_capacity(8);
                binary_sink(self, &time_stream, Pipeline, Pipeline, "Stdout",move |_| move |time_input, data_input| {
                        time_input.for_each(|t, data| {
                            if let TimePoint(tp) = t.time() {
                                for rec in data.drain(..) { tp_to_ts.entry(*tp).or_insert(rec); }

                                if !stash.is_empty() {
                                    let mut tmp_res = "".to_string();
                                    stash.retain(|(tp, arg)| {
                                        if let Some(ts) = tp_to_ts.get(tp) {
                                            tmp_res += &*format!("@{ts} (time point {}): {}\n", tp, format_record(arg.clone()));
                                            false } else { true }
                                    });

                                    if "".to_string() != tmp_res {
                                        print!("{}", remove_last_two_if_matching(&*tmp_res, "\n"));
                                    }
                                }
                            }
                        });

                        data_input.for_each(|time, data| {
                            if let TimePoint(_tp) = time.time() {
                                let mut tmp_res = "".to_string();
                                for transmission_type in data.drain(..) {
                                    for (val, sats) in transmission_type {
                                        let value = format_record(val.clone());
                                        for tp in flatten_transmission_ranges(sats) {
                                            if let Some(ts) = tp_to_ts.get(&tp) {
                                                tmp_res += &*format!("@{ts} (time point {}): {}\n", tp, value);
                                            } else {
                                                stash.push((tp, val.clone()))
                                            }
                                        }
                                    }
                                }

                                if "".to_string() != tmp_res {
                                    print!("{}", remove_last_two_if_matching(&*tmp_res, "\n"));
                                }
                            }
                        });
                });
                empty(&self.scope())
            },
            2 => {
                let mut stash: Vec<(usize, Vec<Constant>)> = Vec::with_capacity(8);
                let mut tp_to_ts = HashMap::with_capacity(8);

                let mut res = "".to_string();
                let mut counter = 0usize;
                let batch_size = options.get_output_batch();
                binary_sink(self, &time_stream, Pipeline, Pipeline, "Batched Stdout",move |_| move |time_input, data_input| {
                    time_input.for_each(|t, data| {
                        if let TimePoint(tp) = t.time() {
                            for rec in data.drain(..) { tp_to_ts.entry(*tp).or_insert(rec); }
                            if !stash.is_empty() {
                                stash.retain(|(tp, arg)| {
                                    if let Some(ts) = tp_to_ts.get(tp) {
                                        res += &*format!("@{ts} (time point {}): {}\n", tp, format_record(arg.clone()));
                                        counter += 1;
                                        false } else { true }
                                });
                            }
                        }
                    });

                    data_input.for_each(|time, data| {
                        if let TimePoint(_tp) = time.time() {
                            for transmission_type in data.drain(..) {
                                for (val, sats) in transmission_type {
                                    let value = format_record(val.clone());
                                    for tp in flatten_transmission_ranges(sats) {
                                        if let Some(ts) = tp_to_ts.get(&tp) {
                                            res += &*format!("@{ts} (time point {}): {}\n", tp, value);
                                            counter += 1;
                                        } else {
                                            stash.push((tp, val.clone()))
                                        }
                                    }
                                }
                            }
                        }
                    });

                    if counter >= batch_size {
                        print!("{}", remove_last_two_if_matching(&*res, "\n"));
                        res = "".to_string();
                        counter = 0;
                    }
                });
                empty(&self.scope())
            }
            _ => {
                //disregard output
                empty(&self.scope())
            }
        };

        out_stream
    }
}

fn format_record(rec: Vec<Constant>) -> String {
    let res = if rec.is_empty() {
        "()".to_string()
    } else if rec.len() == 1 {
        format!("({})", rec[0])
    } else if rec.len() == 2 {
        format!("({},{})", rec[0], rec[1])
    } else {
        let mut res = "(".to_string();
        for arg in rec {
            res += &*format!("{},", arg).to_string()
        }
        res.pop();
        res = res + &*")".to_string();
        res
    };

    return res
}

fn split_ranges_into_global_segments(ranges: Vec<TransmissionRange>, y: usize, peers: usize) -> Vec<(usize, Vec<TransmissionRange>)> {
    let mut buckets = vec![Vec::new(); peers];
    let segment_length = y; // Inclusive range length

    for range in ranges {
        let mut current_start = range.start();

        // Split the range into segments aligned with global segments
        let end = range.end();
        while current_start <= end {
            // Find the start of the global segment that contains `current_start`
            let global_segment_start = (current_start / segment_length) * segment_length;
            let global_segment_end = global_segment_start + y;

            // Calculate the end of the current segment
            let current_end = global_segment_end.min(end);

            let bucket_index = (global_segment_start / segment_length) % peers;

            // Add the segment to the appropriate bucket
            let new_range = if current_start == current_end { Single(current_start) } else { Multiple(current_start, current_end) };
            buckets[bucket_index].push(new_range);

            // Move to the next segment
            current_start = current_end + 1;
        }
    }

    let mut final_res = Vec::new();
    for (index, bucket) in buckets.iter_mut().enumerate() {
        if !bucket.is_empty() {
            final_res.push((index, bucket.clone()))
        }
    }

    final_res
}

fn remove_last_two_if_matching(s: &str, pattern: &str) -> String {
    // Check if the string has at least two characters
    if s.len() >= 2 {
        // Get the last two characters
        let last_two = &s[s.len() - 2..];
        // Check if the last two characters match the pattern
        if last_two == pattern { return s[..s.len() - 2].to_string(); }
    }

    // Return the original string if the pattern doesn't match or the string is too short
    s.to_string()
}