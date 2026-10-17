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
use crate::operators::relational::relational_operators::settled_set_of;
use crate::types::Intervals;
use timely::progress::operate::FrontierInterest;

use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TransmissionRange::{Multiple, Single};
use crate::types::{
    DistributeOperator, DistributeOperatorType, DistributeSide, OperatorOptions, TDataTime,
    TransmissionRange, TransmissionType,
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
        let adj_bucket_size = time_segment_length(bucket_size);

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
                    // Advancement state: every settled range already announced,
                    // and the highest real time-point (to cap the settled tail).
                    // Both derived from the OUTPUT FRONTIER -- pure time-points,
                    // no obs_seq, no time stream.
                    let mut announced: Vec<(usize, usize)> = Vec::new();
                    let mut max_tp: usize = 0;
                    move |(data_input, data_frontier)| {
                        let mut tmp_res = Vec::with_capacity(4);
                        data_input.for_each_time(|_time, data| {
                            for (val, sats) in data.flat_map(|d| d.drain(..)) {
                                let value = format_record(val.clone());
                                for sat in sats {
                                    max_tp = max_tp.max(sat.end());
                                    tmp_res.push(format!(
                                        "{value}: Time point(s) {}",
                                        sat.stringify()
                                    ));
                                }
                            }
                        });
                        progress_lines(
                            data_frontier.frontier(),
                            &mut announced,
                            &mut max_tp,
                            &mut tmp_res,
                        );
                        if !tmp_res.is_empty() {
                            println!("{}", tmp_res.join("\n"));
                        }
                    }
                });
                empty(self.scope())
            }
            2 => {
                let batch_size = options.get_output_batch();
                let mut res = Vec::with_capacity(batch_size);
                let mut announced: Vec<(usize, usize)> = Vec::new();
                let mut max_tp: usize = 0;

                unary_sink(self.clone(), Pipeline, "Stdout Batch", move |_| {
                    move |(data_input, data_frontier)| {
                        data_input.for_each_time(|_time, data| {
                            for (val, sats) in data.flat_map(|d| d.drain(..)) {
                                let value = format_record(val.clone());
                                for sat in sats {
                                    max_tp = max_tp.max(sat.end());
                                    res.push(format!("{value}: Time point(s) {}", sat.stringify()));
                                }
                            }
                        });
                        progress_lines(
                            data_frontier.frontier(),
                            &mut announced,
                            &mut max_tp,
                            &mut res,
                        );
                        if res.len() >= batch_size {
                            println!("{}", res.join("\n"));
                            res.clear();
                        }
                    }
                });
                empty(self.scope())
            }
            _ => empty(self.scope()),
        };

        out_stream
    }
}

/// Emit the OUTPUT frontier's newly-settled ranges as `SETTLED: Time point(s)
/// lo-hi`, appended to `out`. The frontier is pure time-points, so the settled
/// set (its complement via `settled_set_of`) needs nothing else -- no obs_seq,
/// no time stream. `max_tp` is refreshed from the frontier's own bounds so the
/// unbounded `Interval(_, MAX)` that `settled_set_of` returns for a tail-less
/// frontier (i.e. at end of stream) is capped at the last real time-point.
fn progress_lines(
    frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
    announced: &mut Vec<(usize, usize)>,
    max_tp: &mut usize,
    out: &mut Vec<String>,
) {
    let settled = settled_set_of(frontier);
    for (lo, hi) in newly_settled_ranges(&settled, announced, max_tp) {
        out.push(if lo == hi {
            format!("SETTLED: Time point(s) {lo}")
        } else {
            format!("SETTLED: Time point(s) {lo}-{hi}")
        });
    }
}

/// Current settled set (from `settled_set_of`, in time-points) minus everything
/// already announced, capped at `max_tp`. Monotone: the announced union only
/// grows, so nothing is emitted twice.
fn newly_settled_ranges(
    settled: &[Intervals],
    announced: &mut Vec<(usize, usize)>,
    max_tp: &mut usize,
) -> Vec<(usize, usize)> {
    // A BOUNDED settled piece is a real time-point; its top raises the
    // high-water mark that later caps the unbounded end-of-stream tail. The
    // open-tail lo is NOT used -- it is the first LIVE (future) point, not a
    // settled one, and using it announced a spurious point one past the data.
    for iv in settled {
        match iv {
            Intervals::Literal(k) => *max_tp = (*max_tp).max(*k),
            Intervals::Interval(_, b) if *b != usize::MAX => *max_tp = (*max_tp).max(*b),
            _ => {}
        }
    }
    let cap = *max_tp;
    let cur: Vec<(usize, usize)> = settled
        .iter()
        .filter_map(|iv| match iv {
            Intervals::Literal(k) => Some((*k, *k)),
            // Cap ONLY the unbounded tail (the `Interval(_, MAX)` that
            // `settled_set_of` returns when the frontier drains at EOS);
            // a real bounded region keeps its own top.
            Intervals::Interval(a, b) => {
                Some((*a, if *b == usize::MAX { cap } else { *b }))
            }
        })
        .filter(|(lo, hi)| lo <= hi)
        .collect();
    let cur = merge_ranges(cur);
    let new = subtract_ranges(&cur, announced);
    *announced = merge_ranges(announced.iter().chain(cur.iter()).copied().collect());
    new
}

fn merge_ranges(mut v: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    v.sort_unstable();
    let mut out: Vec<(usize, usize)> = Vec::with_capacity(v.len());
    for (a, b) in v {
        match out.last_mut() {
            Some((_, mb)) if a <= mb.saturating_add(1) => *mb = (*mb).max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

/// `cur \ prev`, both sorted disjoint.
fn subtract_ranges(cur: &[(usize, usize)], prev: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for &(mut lo, hi) in cur {
        for &(plo, phi) in prev {
            if phi < lo || plo > hi {
                continue;
            }
            if plo > lo {
                out.push((lo, plo - 1));
            }
            lo = phi.saturating_add(1);
            if lo > hi {
                break;
            }
        }
        if lo <= hi {
            out.push((lo, hi));
        }
    }
    out
}

/// Sends every record to every worker, once each (the last copy is moved, not cloned).
pub(crate) fn route_broadcast_all<'scope>(
    stream: MonitorStream<'scope, TDataTime>,
    peers: usize,
) -> MonitorStream<'scope, TDataTime> {
    stream
        .flat_map(move |record: TransmissionType| {
            (0..peers as u64).zip(std::iter::repeat_n(record, peers))
        })
        .exchange(|routed| routed.0)
        .map(|routed| routed.1)
}

pub fn format_record(rec: Vec<Constant>) -> String {
    format_record_ref(&rec)
}

/// `(c1,c2,...)`, each constant in its Display spelling: the valuation text
/// of a `-m 1` verdict line (and of verify's canonical verdicts).
pub fn format_record_ref(rec: &[Constant]) -> String {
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
            let bucket_index = time_segment_owner(global_segment_start, segment_length, peers);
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

/// Width of one global time-point segment of `partition_hashing` for the given
/// bucket size. Routing and every consumer that must agree with the routing
/// (see `owned_ranges`) take the width from here, never from the bucket size.
pub(crate) fn time_segment_length(bucket_size: usize) -> usize {
    bucket_size + 1
}

/// The worker `partition_hashing` routes time-point `tp` to: segments of
/// `segment_length` time-points are dealt out round-robin over the workers.
pub(crate) fn time_segment_owner(tp: usize, segment_length: usize, peers: usize) -> usize {
    (tp / segment_length) % peers
}

/// The parts of `ranges` that `partition_hashing` routes to worker `index`,
/// split at the same segment boundaries.
pub(crate) fn owned_ranges(
    ranges: Vec<TransmissionRange>,
    segment_length: usize,
    peers: usize,
    index: usize,
) -> Vec<TransmissionRange> {
    split_ranges_into_global_segments(ranges, segment_length, peers)
        .into_iter()
        .find(|(owner, _)| *owner == index)
        .map(|(_, owned)| owned)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::{owned_ranges, time_segment_length, time_segment_owner};
    use crate::types::flatten_transmission_ranges;
    use crate::types::TransmissionRange::{Multiple, Single};

    #[test]
    fn owned_ranges_partition_every_time_point() {
        let segment_length = time_segment_length(25);
        let ranges = vec![Single(3), Multiple(20, 60), Single(77), Multiple(100, 190)];
        let mut expected = flatten_transmission_ranges(ranges.clone());
        expected.sort();
        for peers in [1usize, 2, 3, 4, 6] {
            let mut union: Vec<usize> = Vec::new();
            for index in 0..peers {
                let owned = flatten_transmission_ranges(owned_ranges(
                    ranges.clone(),
                    segment_length,
                    peers,
                    index,
                ));
                for tp in &owned {
                    assert_eq!(time_segment_owner(*tp, segment_length, peers), index);
                }
                union.extend(owned);
            }
            union.sort();
            assert_eq!(union, expected, "peers = {}", peers);
        }
    }

    #[test]
    fn a_single_worker_owns_everything() {
        let ranges = vec![Multiple(0, 200), Single(500)];
        let owned = owned_ranges(ranges.clone(), time_segment_length(25), 1, 0);
        assert_eq!(
            flatten_transmission_ranges(owned),
            flatten_transmission_ranges(ranges)
        );
    }
}
