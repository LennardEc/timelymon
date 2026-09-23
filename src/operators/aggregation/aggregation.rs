use crate::building_blocks::fast_hash::FastMap as HashMap;

use timely::dataflow::{operators::Operator};
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::Timestamp;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::NoGroupAggregationSeqs;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::operators::support::support_operators::{
    owned_ranges, time_segment_length, SupportOperators,
};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::{TDataTime, TransmissionRange, Valuation};

/// Bucket size of the time-segment partitioning of the ungrouped aggregation,
/// see `aggregation_special`.
const TIME_SEGMENT_BUCKET: usize = 25;

pub trait AggregationOperators<'scope, T: Timestamp> {
    fn aggregation(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, T>;
    fn aggregation_special(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        term_type: Constant,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> AggregationOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn aggregation(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term).unwrap();

        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> =
            HashMap::from_iter([(vec![], GroupAggregationSeqs::init(agg_f))]);

        let mut new_attrs = split_keys(attrs, &group_by_indices).0;
        new_attrs.insert(0, var);

        let output = self.binary_notify(
            time_stream,
            Pipeline,
            Pipeline,
            "Aggregation",
            None,
            move |input, time_input, output, notificator| {
                time_input.for_each(|time, _| {
                    notificator.notify_at(time.delayed(&time.time(), 0));
                });

                input.for_each(|time, data| {
                    for (tuple, range) in data.drain(..) {
                        let group_key = reorder_agg_attributes(&tuple, &group_by_indices);
                        let cst = tuple[term_index].clone();
                        aggreg
                            .entry(group_key)
                            .or_insert(GroupAggregationSeqs::init(agg_f))
                            .range_insert(cst, range);
                    }
                    notificator.notify_at(time.delayed(&time.time(), 0));
                });

                // The settled PREFIX, which is not what the notifications say.
                //
                // Release EACH settled time-point at its OWN capability. A
                // FrontierNotificator delivers a notification exactly when the
                // frontier passes that time, so every delivered `tp` is settled
                // -- INCLUDING an island above a still-live gap. The old code
                // took the highest delivered notification, clamped it to the
                // scalar frontier FLOOR, and released a prefix up to there,
                // which dropped every settled island above a straggler (a bare
                // aggregation withheld all its verdicts above a gap, forever).
                //
                // The clamp existed to stop a prefix release from sweeping in a
                // live intermediate time-point (the interval order makes
                // distinct tps incomparable, so a notification at 5 can arrive
                // while 3 is live). Releasing per delivered tp with
                // `release_range(tp, tp)` removes that hazard at the source: it
                // touches only the one settled point, never a range, so a live
                // tp is never swept. This keeps the per-TIME-POINT semantics --
                // unlike routing through `ONCE [0,0]`, which is a TIMESTAMP
                // window and over-counts on ts ties.
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> =
                            HashMap::default();
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release_range(tp, tp, tup.clone(), &mut res)
                        });
                        if !res.is_empty() {
                            let mut send_result = res
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output.session(&cap).give_container(&mut send_result);
                        }
                    }
                }
            },
        );
        (new_attrs, output)
    }

    fn aggregation_special(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        default: Constant,
    ) -> MonitorReturn<'scope, TDataTime> {
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg = NoGroupAggregationSeqs::init(default, agg_f.clone());

        // An ungrouped aggregate at time-point i depends only on the
        // satisfactions at i, so the operator partitions on TIME rather than
        // pinning everything to one worker: `partition_hashing` deals global
        // time-point segments out round-robin, and the owner of a segment
        // receives every contribution to it and computes its aggregates whole.
        // No partial results and no combine step, for every function, MED
        // included. The time stream must be the broadcast one: every worker
        // needs a notification at every time-point, or a segment without
        // contributions would never release its default values.
        let peers = self.scope().peers();
        let index = self.scope().index();
        let segment_length = time_segment_length(TIME_SEGMENT_BUCKET);
        // A single worker owns every segment: skip the routing stage and the
        // ownership filter, which would only cost a per-tuple allocation.
        let input = if peers > 1 {
            self.partition_hashing(TIME_SEGMENT_BUCKET)
        } else {
            self
        };

        let output = input.binary_notify(
            time_stream,
            Pipeline,
            Pipeline,
            "Aggregation Special",
            None,
            move |input, time_input, output, notificator| {
                time_input.for_each(|time, _| {
                    notificator.notify_at(time.delayed(&time.time(), 0));
                });

                input.for_each(|time, data| {
                    for (tuple, range) in data.drain(..) {
                        aggreg.insert(tuple[term_index].clone(), range);
                    }
                    notificator.notify_at(time.delayed(&time.time(), 0));
                });

                // Release EACH settled time-point at its OWN capability, the same
                // rule the grouped twin uses.
                //
                // A notification at `tp` fires when nothing in the frontier is
                // `<= TimePoint(tp)`, and under the interval order that is a claim
                // about `tp` ALONE: distinct time-points are incomparable, so a
                // frontier of `{TimePoint(3), TimePoint(7)}` delivers a
                // notification at 5 while 3 is still live. Every delivered `tp` is
                // therefore settled, ISLANDS INCLUDED.
                //
                // The previous code took the highest delivered notification and
                // clamped it to the scalar frontier floor, then prefix-released.
                // Three faults compounded: `highest_tp` was per-activation, the
                // `next()` loop CONSUMED every delivered notification, and the
                // clamp collapsed to `None` whenever the floor sat at 0
                // (`0usize.checked_sub(1)` is `None`), so the consumed
                // notifications were destroyed and nothing was released -- with no
                // EOS branch behind it, permanently. Measured on the streamed
                // straggler fixture: 1 verdict line against 73 in dense mode.
                //
                // `release_range(tp, tp)` touches only the one settled point, never
                // a range, so a live intermediate tp is never swept -- which is the
                // hazard the clamp existed to prevent.
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
                        aggreg.release_range(tp, tp, &mut res);
                        // Every worker is notified at every time-point, since the
                        // time stream is broadcast, and releases it to evict its
                        // state; but contributions only ever reach a time-point's
                        // owner. Emit only the owned part, or every other worker
                        // would report its default beside the owner's value.
                        let mut send_result = res
                            .drain()
                            .filter_map(|(val, ranges)| {
                                if peers == 1 {
                                    return Some((val, ranges));
                                }
                                let owned = owned_ranges(ranges, segment_length, peers, index);
                                (!owned.is_empty()).then_some((val, owned))
                            })
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if !send_result.is_empty() {
                            output.session(&cap).give_container(&mut send_result);
                        }
                    }
                }
            },
        );
        (vec![var], output)
    }
}

pub(crate) fn get_group_by_indices(attrs: &Vec<String>, group_by: &Vec<String>) -> Vec<usize> {
    let mut indices = vec![];
    for g in group_by {
        for (i, a) in attrs.iter().enumerate() {
            if *g == *a {
                indices.push(i);
            }
        }
    }
    indices
}

pub(crate) fn get_term_index(attrs: &Vec<String>, term: String) -> Option<usize> {
    attrs.iter().position(|x| *x == term)
}

pub(crate) fn reorder_agg_attributes(tuple: &Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    indices.iter().map(|i| tuple[*i].clone()).collect()
}
