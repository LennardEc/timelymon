use std::collections::HashMap;
use timely::container::CapacityContainerBuilder;
use timely::dataflow::{Scope, Stream, StreamCore};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::{Exchange, Operator};
use timely::dataflow::operators::generic::OutputHandleCore;
use crate::constants::calculate_hash;
use crate::operators::non_temporal_shared_functions::{find_common_bound_variables, split_keys_ref};
use crate::types::{OperatorOptions, Valuation, TDataTime, flatten_transmission_ranges, TransmissionType, DistributeSide, DistributeOperator, TransmissionRange};
use crate::types::TDataTime::TimePoint;
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::operators::Map;
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::types::TransmissionRange::{Multiple, Single};

pub trait SupportOperators<G: Scope<Timestamp = TDataTime>> {
    fn distribute(&self, visitor: &mut usize, side: DistributeSide, operator: DistributeOperator, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> MonitorStream<G>;
    fn partition_hashing(&self, visitor: &mut usize, bucket_size: usize) -> MonitorStream<G>;
    fn exhaust(&self, visitor: &mut usize, time_stream: Stream<G, usize>, options: OperatorOptions) -> Stream<G, Valuation>;
}

impl<G: Scope<Timestamp = TDataTime>> SupportOperators<G> for MonitorStream<G> {
    // // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(&self, visitor: &mut usize, side: DistributeSide, operator: DistributeOperator, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> MonitorStream<G> {
        *visitor = visitor.clone() + 1;
        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side == DistributeSide::LHS {
            if lhs_key_indices.is_empty() && operator == DistributeOperator::Relational {
                let mut tmp = Vec::with_capacity(lhs_attrs.len());
                for i in 0..lhs_attrs.len() {
                    tmp.push(i);
                }
                tmp
            } else {
                lhs_key_indices
            }
        } else {
            if rhs_key_indices.is_empty() {
                let mut tmp = Vec::with_capacity(rhs_attrs.len());
                for i in 0..rhs_attrs.len() {
                    tmp.push(i);
                }
                tmp
            } else {
                rhs_key_indices
            }
        };

        // todo reduce cloning
        let output = self
            .flat_map(move |data| {
                let mut results: Vec<(usize, TransmissionType)> = Vec::with_capacity(peers as usize);
                for ind in 0..peers { results.insert(ind as usize, (ind as usize, vec![])); }
                for (tuple, ranges) in data.iter() {
                    let range = if !tuple.is_empty() || (side != DistributeSide::LHS && DistributeOperator::Temporal == operator) {
                        let hash = calculate_hash(&split_keys_ref(tuple, &key_indices));
                        let index = hash % peers;
                        index..index + 1
                    } else { 0..peers };
                    for ind in range { results[ind as usize].1.push((tuple.clone(), ranges.clone())); }
                }
                //results.retain(|(_,y)| { !y.is_empty() });
                results
            })
            .exchange(|ix| ix.0 as u64)
            .map(|i| i.1);

        output
    }

    fn partition_hashing(&self, visitor: &mut usize, bucket_size: usize) -> MonitorStream<G> {
        *visitor = visitor.clone() + 1;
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

    fn exhaust(&self, visitor: &mut usize, time_stream: Stream<G, usize>, options: OperatorOptions) -> Stream<G, Valuation> {
        *visitor = visitor.clone() + 1;

        let out_stream = match options.get_output_mode() {
            0 => {//write to file at the end
                self.unary(Pipeline, "Exhaust", |_,_| {
                    move |input, output| {
                        input.for_each(|time, data| {
                            for transmission_type in data.drain(..) {
                                for (val, sats) in transmission_type {
                                    for tp in flatten_transmission_ranges(sats) {
                                        output.session(&time.delayed(&TimePoint(tp))).give(val.clone())
                                    }
                                }
                            }
                        });
                    }
                })
            },
            1 => {//print to stdin
                let mut stash : Vec<(usize, Vec<Constant>)> = Vec::with_capacity(8);
                let mut tp_to_ts = HashMap::with_capacity(8);
                let x : StreamCore<G, Vec<Valuation>> = self.binary(&time_stream, Pipeline, Pipeline, "Stdout", move |_,_| move |data_input, time_input, _output: &mut OutputHandleCore<TDataTime, CapacityContainerBuilder<Vec<Valuation>>, Tee<TDataTime, Vec<Valuation>>> | {
                    time_input.for_each(|t, data| {
                        if let TimePoint(tp) = t.time() {
                            for rec in data.drain(..) {
                                tp_to_ts.entry(*tp).or_insert(rec);
                            }

                            if !stash.is_empty() {
                                stash.retain(|(tp, arg)| {
                                    if let Some(ts) = tp_to_ts.get(tp) {
                                        println!("@{ts} (time point {}): {}", tp, format_record(arg.clone()));
                                        false
                                    } else {
                                        true
                                    }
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
                                            println!("@{ts} (time point {}): {}", time.time(), value);
                                        } else {
                                            stash.push((tp, val.clone()))
                                        }
                                    }
                                }
                            }
                        }
                    });
                });

                x
            },
            2 => { // continues file write
                //let batch_size = options.get_output_batch();
                let mut stash : HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
                let mut out_stash : String = "".to_string();
                let mut counter = 0;
                let mut tp_to_ts = HashMap::with_capacity(8);
                let x : StreamCore<G, Vec<Valuation>> = self.binary(&time_stream, Pipeline, Pipeline, "Stdout", move |_,_| move |data_input, time_input, _output: &mut OutputHandleCore<TDataTime, CapacityContainerBuilder<Vec<Valuation>>, Tee<TDataTime, Vec<Valuation>>>| {
                    time_input.for_each(|t, data| {
                        if let TimePoint(tp) = t.time() {
                            for rec in data.drain(..) {
                                tp_to_ts.entry(*tp).or_insert(rec);
                            }
                        } else {
                            stash.retain(|tp, args| {
                                if let Some(ts) = tp_to_ts.get(tp) {
                                    for arg in args.into_iter() {
                                        out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, format_record(arg.clone())));
                                    }
                                    false
                                } else {
                                    true
                                }
                            });

                            println!("{}", out_stash);
                            out_stash = "".to_string();
                        }
                    });

                    data_input.for_each(|time, data| {
                        if let TimePoint(_) = time.time() {
                            for transmission_data in data.drain(..) {
                                for (tuple, sats) in transmission_data {
                                    let value = format_record(tuple.clone());
                                    for tp in flatten_transmission_ranges(sats) {
                                        if let Some(ts) = tp_to_ts.get(&tp) {
                                            counter += 1;
                                            out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, value));
                                        } else {
                                            stash.entry(tp).or_insert_with(|| Vec::new()).push(tuple.clone())
                                        }

                                        if counter >= 10000 {
                                            println!("{}", out_stash);
                                            counter = 0;
                                            out_stash = "".to_string();
                                        }
                                    }
                                }
                            }
                        } else {
                            stash.retain(|tp, args| {
                                if let Some(ts) = tp_to_ts.get(tp) {
                                    for arg in args.into_iter() {
                                        out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, format_record(arg.clone())));
                                    }
                                    false
                                } else {
                                    true
                                }
                            });

                            println!("{}", out_stash);
                            out_stash = "".to_string();
                        }
                    });
                });
                x
            }
            _ => {
                //disregard output
                let x = self.unary(Pipeline, "drop all", |_,_| {
                    move |input, output| {
                        input.for_each(|time,_| {
                            if false { output.session(&time).give(vec![]) }
                        });
                    }
                });
                x
            }
        };

        out_stream
    }
}

fn format_record(rec: Vec<Constant>) -> String {
    let res = if rec.is_empty() {
        let res = "()".to_string();
        res
    } else if rec.len() == 1 {
        let mut res = "(".to_string();
        res += &*format!("{:?}", rec[0]).to_string();
        res = res + &*")".to_string();
        res
    } else if rec.len() == 2 {
        let mut res = "(".to_string();
        res += &*format!("{:?},", rec[0]).to_string();
        res += &*format!("{:?}", rec[1]).to_string();
        res = res + &*")".to_string();
        res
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
            let new_range = if current_start == current_end { Single(current_start) } else { Multiple((current_start, current_end)) };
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