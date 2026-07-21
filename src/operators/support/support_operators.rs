use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::operator::empty;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::Exchange;
use timely::progress::Timestamp;

use crate::operators::aggregation::aggregation::get_group_by_indices;
use crate::operators::non_temporal_shared_functions::{
    find_common_bound_variables, split_keys_ref,
};
use crate::operators::operator_templates::general_operators_template::{unary_sink, unary_with_notify};
use timely::progress::operate::FrontierInterest;

use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TransmissionRange::{Multiple, Single};
use crate::types::{
    DistributeOperator, DistributeOperatorType, DistributeSide, OperatorOptions, TDataTime,
    TransmissionRange,
};

pub trait SupportOperators<'scope, T: Timestamp> {
    fn distribute(
        self,
        side: DistributeSide,
        operator: DistributeOperator,
        operation_type: DistributeOperatorType,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> MonitorStream<'scope, T>;
    fn distribute_agg(
        self,
        side: DistributeSide,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        group_by: &Vec<String>,
    ) -> MonitorStream<'scope, T>;
    fn partition_hashing(self, bucket_size: usize) -> MonitorStream<'scope, T>;
    fn sink_costume(self, options: OperatorOptions) -> MonitorStream<'scope, T>;
}

impl<'scope> SupportOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    // // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(
        self,
        side: DistributeSide,
        operator: DistributeOperator,
        operation_type: DistributeOperatorType,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> MonitorStream<'scope, TDataTime> {
        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side == LHS {
            if lhs_key_indices.is_empty() && operator == DistributeOperator::Relational {
                (0..lhs_attrs.len()).collect::<Vec<usize>>()
            } else {
                lhs_key_indices
            }
        } else {
            if rhs_key_indices.is_empty() {
                (0..rhs_attrs.len()).collect::<Vec<usize>>()
            } else {
                rhs_key_indices
            }
        };

        let rational_rhs = side == RHS && operation_type == DistributeOperatorType::AntiJoin;
        let temporal_lhs = side == LHS && DistributeOperator::Temporal == operator;
        let output = self
            .flat_map(move |(tuple, ranges)| {
                let range = if tuple.is_empty() && (temporal_lhs || rational_rhs) {
                    0..peers
                } else {
                    let hash = calculate_hash(&split_keys_ref(&tuple, &key_indices));
                    let index = hash % peers;
                    index..index + 1
                };

                let length = (range.end - range.start) as usize;
                if length <= 1 {
                    // single destination: move instead of cloning
                    vec![(range.start, (tuple, ranges))]
                } else {
                    let mut res = Vec::with_capacity(length);
                    for i in range.start..range.end - 1 {
                        res.push((i, (tuple.clone(), ranges.clone())));
                    }
                    res.push((range.end - 1, (tuple, ranges)));
                    res
                }
            })
            .exchange(|ix| ix.0)
            .map(|i| i.1);

        output
    }

    fn distribute_agg(
        self,
        side: DistributeSide,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        group_by: &Vec<String>,
    ) -> MonitorStream<'scope, TDataTime> {
        let peers = self.scope().peers() as u64;

        let side_attrs = if side == LHS { lhs_attrs } else { rhs_attrs };
        let group_by_indices = get_group_by_indices(side_attrs, &group_by);
        let is_rhs = side == RHS;

        // Can this side project EVERY group-by variable? Monitorability gives
        // fv(lhs) subset-of fv(rhs) and group_by subset-of fv(rhs), so the RHS
        // always can; the LHS may not (e.g. group by x in
        // `z <- SUM y; x ((EXISTS w. B(w,y)) SINCE [2,6] A(x,y))`, whose LHS
        // has only y).
        //
        // get_group_by_indices SILENTLY SKIPS variables it cannot find, so a
        // partial projection used to hash to a TRUNCATED key: every tuple of
        // this side went to one worker while the other side spread by group
        // value, the two never met, and the operator emitted NOTHING at
        // peers > 1 -- silent, total verdict loss with no panic and no diff
        // signal under single-worker testing.
        //
        // A tuple that lacks a group-by variable can legitimately join
        // partners in MANY groups at once, so no single destination is
        // correct: it must reach every worker. Broadcasting stays sound
        // because the OTHER side is still routed by group value, so each
        // group lives on exactly one worker and every verdict is still
        // produced exactly once.
        let projection_is_total = group_by.iter().all(|g| side_attrs.contains(g));

        let output = self
            .flat_map(move |(tuple, ranges)| {
                let range = if (tuple.is_empty() && is_rhs) || !projection_is_total {
                    0..peers
                } else {
                    let hash = calculate_hash(&split_keys_ref(&tuple, &group_by_indices));
                    let index = hash % peers;
                    index..index + 1
                };

                let length = (range.end - range.start) as usize;
                if length <= 1 {
                    // single destination: move instead of cloning
                    vec![(range.start, (tuple, ranges))]
                } else {
                    let mut res = Vec::with_capacity(length);
                    for i in range.start..range.end - 1 {
                        res.push((i, (tuple.clone(), ranges.clone())));
                    }
                    res.push((range.end - 1, (tuple, ranges)));
                    res
                }
            })
            .exchange(|ix| ix.0 as u64)
            .map(|i| i.1);

        output
    }

    fn partition_hashing(self, bucket_size: usize) -> MonitorStream<'scope, TDataTime> {
        let peers = self.scope().peers() as u64;
        let adj_bucket_size = bucket_size + 1;

        let output = self
            .flat_map(move |(tuple, ranges)| {
                let mut results = Vec::new();
                for (index, range) in split_ranges_into_global_segments(
                    ranges.clone(),
                    adj_bucket_size,
                    peers as usize,
                )
                .iter()
                {
                    results.push((*index, (tuple.clone(), range.clone())));
                }
                results
            })
            .exchange(|ix| ix.0 as u64)
            .map(|i| i.1);
        output
    }

    fn sink_costume(self, options: OperatorOptions) -> MonitorStream<'scope, TDataTime> {
        let out_stream = match options.get_output_mode() {
            0 => unary_with_notify(
                self,
                Pipeline,
                "Propagate",
                FrontierInterest::Never,
                |_, _| {
                    move |(input, _frontier), output| {
                        input.for_each(|time, data| {
                            output.session(&time).give_iterator(data.drain(..))
                        });
                    }
                },
            ),
            1 => {
                unary_sink(self.clone(), Pipeline, "Stdout", move |_| {
                    move |(data_input, _data_frontier)| {
                        data_input.for_each_time(|_time, data| {
                            let mut tmp_res = Vec::with_capacity(4);
                            for (val, sats) in data.flat_map(|d| d.drain(..)) {
                                let value = format_record(val.clone());
                                for sat in sats {
                                    tmp_res.push(format!(
                                        "{value}: Time point(s) {}",
                                        sat.stringify()
                                    ));
                                }
                            }

                            if !tmp_res.is_empty() {
                                println!("{}", tmp_res.join("\n"));
                            }
                        });
                    }
                });
                empty(self.scope())
            }
            2 => {
                let batch_size = options.get_output_batch();
                let mut res = Vec::with_capacity(batch_size);

                unary_sink(self.clone(), Pipeline, "Stdout Batch", move |_| {
                    move |(data_input, _data_frontier)| {
                        data_input.for_each_time(|_time, data| {
                            for (val, sats) in data.flat_map(|d| d.drain(..)) {
                                let value = format_record(val.clone());
                                for sat in sats {
                                    res.push(format!("{value}: Time point(s) {}", sat.stringify()));
                                }
                            }

                            if res.len() >= batch_size {
                                println!("{}", res.join("\n"));
                                res.clear();
                            }
                        });
                    }
                });
                empty(self.scope())
            }
            _ => empty(self.scope()),
        };

        out_stream
    }
}

pub fn format_record(rec: Vec<Constant>) -> String {
    let str_arg = rec
        .into_iter()
        .map(|arg| arg.to_string())
        .collect::<Vec<String>>()
        .join(",");
    format!("({})", str_arg)
}

pub fn format_record_ref(rec: &Vec<Constant>) -> String {
    let str_arg = rec
        .into_iter()
        .map(|arg| arg.to_string())
        .collect::<Vec<String>>()
        .join(",");
    format!("({})", str_arg)
}

fn split_ranges_into_global_segments(
    ranges: Vec<TransmissionRange>,
    segment_length: usize,
    peers: usize,
) -> Vec<(usize, Vec<TransmissionRange>)> {
    let mut buckets = vec![Vec::new(); peers];
    for range in ranges {
        let mut current_start = range.start();

        let end = range.end();
        while current_start <= end {
            let global_segment_start = (current_start / segment_length) * segment_length;
            let global_segment_end = global_segment_start + segment_length;

            let current_end = (global_segment_end - 1).min(end);
            let bucket_index = (global_segment_start / segment_length) % peers;
            let new_range = if current_start == current_end {
                Single(current_start)
            } else {
                Multiple(current_start, current_end)
            };
            buckets[bucket_index].push(new_range);

            current_start = current_end + 1;
        }
    }

    buckets
        .into_iter()
        .enumerate()
        .filter(|(_, val)| !val.is_empty())
        .collect()
}
