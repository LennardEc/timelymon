use crate::core::projection::{Broadcast, KeyRouter, OutOfRange, Projection};
use crate::core::run::{Run, RunSet};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::operator::empty;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::Exchange;
use timely::progress::Timestamp;

use crate::operators::aggregation::aggregation::get_group_by_indices;
use crate::operators::non_temporal_shared_functions::find_common_bound_variables;
use crate::operators::operator_templates::general_operators_template::{unary_sink, unary_with_notify};
use crate::progress::settled::{SettledDelta, SettledView};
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
        // The empty tuple of a temporal operator's left operand or of an
        // anti-join's right operand goes to every worker; every other tuple to
        // the one the hash of its key picks.
        let side_arity = if side == LHS { lhs_attrs.len() } else { rhs_attrs.len() };
        let router = KeyRouter::new(
            Projection::new(key_indices, side_arity, OutOfRange::Skip),
            Broadcast::of_operand(temporal_lhs, rational_rhs),
        );
        let output = self
            .flat_map(move |(tuple, ranges)| router.route(&tuple).fan_out(peers, (tuple, ranges)))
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
        // The empty tuple of the right operand goes to every worker too; every
        // other tuple of a side that projects every group-by variable to the
        // one the hash of its group picks.
        let router = KeyRouter::new(
            Projection::new(group_by_indices, side_attrs.len(), OutOfRange::Skip),
            Broadcast::of_aggregation_side(is_rhs, projection_is_total),
        );

        let output = self
            .flat_map(move |(tuple, ranges)| router.route(&tuple).fan_out(peers, (tuple, ranges)))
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
            mode @ (1 | 2) => {
                // `-m 1` prints the lines of every activation, `-m 2` waits
                // until `-b` lines have gathered. Once the input frontier is
                // empty no further line comes, so both print what they hold.
                let batch_size = if mode == 1 { 1 } else { options.get_output_batch() };
                // Worker 0 alone announces SETTLED lines, from its own
                // frontier. A verdict's stamp covers its time point, so no
                // time point leaves the frontier while a verdict for it is on
                // its way to any worker's sink, and a sink prints a verdict in
                // the activation that takes it: under `-m 1` every worker
                // prints its verdicts before worker 0 announces their time
                // points. A batch of `-m 2` holds its lines past that
                // activation, so `-m 2` gathers every verdict on worker 0,
                // whose batches then hold verdicts and SETTLED lines in the
                // order they came.
                let announces = self.scope().index() == 0;
                let printed = if mode == 2 { self.clone().exchange(|_| 0) } else { self.clone() };
                let highest_named = options.highest_named();
                unary_sink(printed, Pipeline, "Stdout", move |_| {
                    // Advancement state: every settled range already announced,
                    // and the highest real time-point (to cap the settled tail).
                    // Both derived from the OUTPUT FRONTIER -- pure time-points,
                    // no obs_seq, no time stream -- and from the highest time
                    // point the input named, which the source hands over when
                    // the input ends.
                    let mut announced = SettledDelta::new();
                    let mut max_tp: usize = 0;
                    // The output frontier and its settled set, read once per
                    // activation.
                    let mut view = SettledView::new();
                    let mut settled: Vec<Intervals> = Vec::new();
                    // The lines not printed yet.
                    let mut lines: Vec<String> = Vec::new();
                    move |(data_input, data_frontier)| {
                        data_input.for_each_time(|_time, data| {
                            for (val, sats) in data.flat_map(|d| d.drain(..)) {
                                let value = format_record_ref(&val);
                                for sat in sats {
                                    lines.push(format!(
                                        "{value}: Time point(s) {}",
                                        sat.stringify()
                                    ));
                                }
                            }
                        });
                        if announces {
                            if let Some(top) = highest_named.get() {
                                max_tp = max_tp.max(top);
                            }
                            progress_lines(
                                data_frontier.frontier(),
                                &mut view,
                                &mut settled,
                                &mut announced,
                                &mut max_tp,
                                &mut lines,
                            );
                        }
                        let ended = data_frontier.frontier().is_empty();
                        if !lines.is_empty() && (lines.len() >= batch_size || ended) {
                            println!("{}", lines.join("\n"));
                            lines.clear();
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
/// set (its complement, which `view` rereads and spells into `settled`) needs
/// nothing else -- no obs_seq, no time stream. `max_tp` is refreshed from the
/// frontier's own bounds so the unbounded `Interval(_, MAX)` that the view
/// spells for a tail-less frontier (i.e. at end of stream) is capped at the
/// last real time-point: the highest the input named, which the caller raises
/// `max_tp` to once the input has ended, or a bounded settled piece's top.
fn progress_lines(
    frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
    view: &mut SettledView,
    settled: &mut Vec<Intervals>,
    announced: &mut SettledDelta,
    max_tp: &mut usize,
    out: &mut Vec<String>,
) {
    view.reread([frontier]);
    view.intervals_into(settled);
    newly_settled_ranges(settled, announced, max_tp, |Run { lo, hi }| {
        out.push(if lo == hi {
            format!("SETTLED: Time point(s) {lo}")
        } else {
            format!("SETTLED: Time point(s) {lo}-{hi}")
        });
    });
}

/// Current settled set (`SettledView::intervals_into`, in time-points) minus
/// everything already announced, capped at `max_tp`, handed to `emit` in
/// ascending order.
/// Monotone: the announced union only grows, so nothing is emitted twice.
/// `usize::MAX` is no time point (the input refuses it), so it is never
/// announced, though the complement of a frontier at `usize::MAX - 1` holds
/// it.
fn newly_settled_ranges(
    settled: &[Intervals],
    announced: &mut SettledDelta,
    max_tp: &mut usize,
    mut emit: impl FnMut(Run),
) {
    // A BOUNDED settled piece is a real time-point; its top raises the
    // high-water mark that later caps the unbounded end-of-stream tail. The
    // open-tail lo is NOT used -- it is the first LIVE (future) point, not a
    // settled one, and using it announced a spurious point one past the data.
    for iv in settled {
        match iv {
            Intervals::Literal(k) if *k != usize::MAX => *max_tp = (*max_tp).max(*k),
            Intervals::Interval(_, b) if *b != usize::MAX => *max_tp = (*max_tp).max(*b),
            _ => {}
        }
    }
    let cap = *max_tp;
    let mut cur = RunSet::new();
    cur.extend_sorted(
        settled
            .iter()
            .filter_map(|iv| match iv {
                Intervals::Literal(k) if *k == usize::MAX => None,
                Intervals::Literal(k) => Some((*k, *k)),
                // Cap ONLY the unbounded tail (the `Interval(_, MAX)` that
                // the view spells when the frontier drains at EOS); a bounded
                // settled stretch keeps its own top.
                Intervals::Interval(a, b) => {
                    Some((*a, if *b == usize::MAX { cap } else { *b }))
                }
            })
            .filter(|(lo, hi)| lo <= hi)
            .map(|(lo, hi)| Run::new(lo, hi)),
    );
    let new = announced.take(&cur);
    new.as_slice().iter().copied().for_each(&mut emit);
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

/// The announcer's set arithmetic that `RunSet` replaced, frozen byte for
/// byte at 670034b9 as the oracle of `settled_announcer` (its subtraction is
/// `core::legacy::subtract_ranges`).
#[cfg(test)]
mod legacy {
    use crate::core::legacy::subtract_ranges;
    use crate::types::Intervals;

    /// Current settled set (from `settled_set_of`, in time-points) minus everything
    /// already announced, capped at `max_tp`. Monotone: the announced union only
    /// grows, so nothing is emitted twice.
    pub(super) fn newly_settled_ranges(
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
}

/// The SETTLED announcer on `SettledDelta` against the frozen one: the same
/// runs in the same order and the same announced set and high-water mark
/// after every activation.
#[cfg(test)]
mod settled_announcer {
    use super::{legacy, newly_settled_ranges};
    use crate::progress::settled::SettledDelta;
    use crate::operators::relational::relational_operators::settled_set_of;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::tools::seed::DerivedSeed;
    use crate::types::Intervals;
    use crate::types::TDataTime::{self, TimePoint};
    use rand::RngExt;
    use timely::progress::Antichain;

    const MAX: usize = usize::MAX;

    /// The frozen announcer and the new one, fed the same activations.
    struct Both {
        legacy_announced: Vec<(usize, usize)>,
        legacy_max_tp: usize,
        announced: SettledDelta,
        max_tp: usize,
    }

    impl Both {
        fn new() -> Both {
            Both { legacy_announced: Vec::new(), legacy_max_tp: 0, announced: SettledDelta::new(), max_tp: 0 }
        }

        /// One sink activation: `payload_end` raises `max_tp` (as a
        /// verdict's end did in the frozen sink, and as the highest time
        /// point the input named does now), then the frontier is announced.
        fn activate(&mut self, payload_end: Option<usize>, settled: &[Intervals], context: &dyn std::fmt::Debug) {
            if let Some(end) = payload_end {
                self.legacy_max_tp = self.legacy_max_tp.max(end);
                self.max_tp = self.max_tp.max(end);
            }
            let expected = legacy::newly_settled_ranges(settled, &mut self.legacy_announced, &mut self.legacy_max_tp);
            let mut got = Vec::new();
            newly_settled_ranges(settled, &mut self.announced, &mut self.max_tp, |r| got.push((r.lo, r.hi)));
            assert_eq!(got, expected, "announced runs, {context:?}");
            let announced: Vec<(usize, usize)> = self.announced.released().as_slice().iter().map(|r| (r.lo, r.hi)).collect();
            assert_eq!(announced, self.legacy_announced, "announced set, {context:?}");
            assert_eq!(self.max_tp, self.legacy_max_tp, "max_tp, {context:?}");
        }
    }

    fn settled_of(elements: &[TDataTime]) -> Vec<Intervals> {
        let mut frontier = Antichain::new();
        for e in elements {
            frontier.insert(e.clone());
        }
        settled_set_of(frontier.borrow())
    }

    /// A live set `points ∪ [tail, ∞)`: its points below the tail and the tail.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Live {
        points: u8,
        tail: Option<usize>,
    }

    impl Live {
        fn contains(self, tp: usize) -> bool {
            (tp < 7 && self.points & (1 << tp) != 0) || self.tail.is_some_and(|t| tp >= t)
        }

        fn includes(self, other: Live) -> bool {
            (0..7).all(|tp| !other.contains(tp) || self.contains(tp))
                && match (self.tail, other.tail) {
                    (_, None) => true,
                    (Some(a), Some(b)) => a <= b,
                    (None, Some(_)) => false,
                }
        }

        /// The live set's antichain: its points as `TimePoint`s, the tail open.
        fn frontier(self) -> Vec<TDataTime> {
            let points = (0..7).filter(|&tp| self.points & (1 << tp) != 0).map(TimePoint);
            points.chain(self.tail.map(TDataTime::open)).collect()
        }
    }

    /// Every live set `S ∪ [t, ∞)` with `S ⊆ {0..6}` below `t` and
    /// `t ∈ {none, 0..7}`, each once.
    fn live_sets() -> Vec<Live> {
        let mut sets = Vec::new();
        for tail in std::iter::once(None).chain((0..=7).map(Some)) {
            for points in 0u8..128 {
                let below = tail.map_or(points, |t| points & ((1u16 << t.min(7)) - 1) as u8);
                let live = Live { points: below, tail };
                if !sets.contains(&live) {
                    sets.push(live);
                }
            }
        }
        sets
    }

    /// Two activations over every pair of live sets with the second inside
    /// the first (frontiers only shrink the live set), the first carrying a
    /// payload ending at none or 0..=10.
    #[test]
    fn every_two_step_advance_matches_the_frozen_announcer() {
        let sets = live_sets();
        let settled: Vec<Vec<Intervals>> = sets.iter().map(|l| settled_of(&l.frontier())).collect();
        let mut pairs = 0usize;
        for (i, first) in sets.iter().enumerate() {
            for (j, second) in sets.iter().enumerate().filter(|(_, s)| first.includes(**s)) {
                for payload_end in std::iter::once(None).chain((0..=10).map(Some)) {
                    let mut both = Both::new();
                    let context = (first, second, payload_end);
                    both.activate(payload_end, &settled[i], &context);
                    both.activate(None, &settled[j], &context);
                    pairs += 1;
                }
            }
        }
        assert!(pairs > 100_000, "{pairs} scenarios");
    }

    /// 100,000 seeded chains of four activations, the live sets arbitrary
    /// (not only shrinking), {Top} and the drained frontier among them, each
    /// with a payload ending at none or 0..=12.
    #[test]
    fn seeded_chains_match_the_frozen_announcer() {
        let seeds = test_seeds!();
        let mut rng = DerivedSeed::new(seeds.base()).label(seeds.test()).rng();
        let mut frontiers: Vec<Vec<TDataTime>> = live_sets().into_iter().map(Live::frontier).collect();
        frontiers.push(vec![TDataTime::Top]);
        frontiers.push(Vec::new());
        frontiers.push(vec![TDataTime::Interval(2, 4), TDataTime::open(6)]);
        frontiers.push(vec![TDataTime::Interval(1, 3), TDataTime::Top]);
        let settled: Vec<Vec<Intervals>> = frontiers.iter().map(|f| settled_of(f)).collect();
        for chain in 0..100_000 {
            let mut both = Both::new();
            let mut steps = Vec::new();
            for _ in 0..4 {
                let k = rng.random_range(0..settled.len());
                let payload_end = match rng.random_range(0..14usize) {
                    13 => None,
                    end => Some(end),
                };
                steps.push((k, payload_end));
                both.activate(payload_end, &settled[k], &(chain, &steps));
            }
        }
    }

    /// Time points at the top of the domain: `usize::MAX`, which the
    /// complement of a frontier at `usize::MAX - 1` holds, is no time point
    /// and is never announced, however many activations settle it, and
    /// `usize::MAX - 1` is announced once, when it settles. The frozen
    /// announcer announced `usize::MAX` on each of them (its subtraction
    /// saturated there), so it is no oracle here; below the top the two
    /// agree (the tests above).
    #[test]
    fn the_top_of_the_domain_is_never_announced() {
        let near_top = settled_of(&[TimePoint(MAX - 1)]);
        assert_eq!(near_top, vec![Intervals::Interval(0, MAX - 2), Intervals::Literal(MAX)]);
        let drained = settled_of(&[]);
        let (mut announced, mut max_tp) = (SettledDelta::new(), 0);
        let steps: [(Option<usize>, &Vec<Intervals>, &[(usize, usize)]); 6] = [
            (None, &near_top, &[(0, MAX - 2)]),
            (None, &near_top, &[]),
            (Some(MAX - 1), &drained, &[(MAX - 1, MAX - 1)]),
            (None, &drained, &[]),
            (Some(MAX - 1), &near_top, &[]),
            (None, &drained, &[]),
        ];
        for (step, (payload_end, settled, want)) in steps.into_iter().enumerate() {
            if let Some(end) = payload_end {
                max_tp = max_tp.max(end);
            }
            let mut got = Vec::new();
            newly_settled_ranges(settled, &mut announced, &mut max_tp, |r| got.push((r.lo, r.hi)));
            assert_eq!(got, want, "step {step}: {settled:?}");
        }
    }
}
