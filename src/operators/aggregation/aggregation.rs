use crate::building_blocks::fast_hash::FastMap as HashMap;

use timely::dataflow::{operators::Operator};
use timely::dataflow::channels::pact::{Exchange, Pipeline};
use timely::progress::Timestamp;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::NoGroupAggregationSeqs;
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::FrontierScalar;
use crate::types::{TDataTime, TransmissionRange, Valuation};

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
                // A notification at `tp` fires when nothing in the frontier is
                // `<= TimePoint(tp)`, and under the interval order that is a claim
                // about `tp` ALONE: distinct time-points are incomparable, so a
                // frontier of `{TimePoint(3), TimePoint(7)}` delivers a
                // notification at 5 while 3 is still live. Releasing up to the
                // highest delivered notification would aggregate over time-points
                // whose data has not arrived. Everything strictly below the
                // frontier floor is settled, so clamp to that.
                let settled_below = [
                    notificator.frontier(0).floor_tp(),
                    notificator.frontier(1).floor_tp(),
                ]
                .into_iter()
                .flatten()
                .min();

                let mut min_cap = None;
                let mut highest_tp = None;
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        highest_tp = max_tp(highest_tp, tp);
                    }
                    if min_cap.is_none() {
                        min_cap = Some(cap);
                    }
                }
                if let Some(floor) = settled_below {
                    // the floor itself is still live, so the last settled tp is floor-1
                    highest_tp = match (highest_tp, floor.checked_sub(1)) {
                        (Some(h), Some(f)) => Some(h.min(f)),
                        _ => None,
                    };
                }

                if let Some(cap) = min_cap {
                    if let Some(tp) = highest_tp {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut res)
                        });
                        let mut send_result = res
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&cap).give_container(&mut send_result);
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

        let exchange = Exchange::new(|_| 0u64);
        let exchange1 = Exchange::new(|_| 0u64);

        let output = self.binary_notify(
            time_stream,
            exchange,
            exchange1,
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

                // The settled PREFIX, which is not what the notifications say.
                //
                // A notification at `tp` fires when nothing in the frontier is
                // `<= TimePoint(tp)`, and under the interval order that is a claim
                // about `tp` ALONE: distinct time-points are incomparable, so a
                // frontier of `{TimePoint(3), TimePoint(7)}` delivers a
                // notification at 5 while 3 is still live. Releasing up to the
                // highest delivered notification would aggregate over time-points
                // whose data has not arrived. Everything strictly below the
                // frontier floor is settled, so clamp to that.
                let settled_below = [
                    notificator.frontier(0).floor_tp(),
                    notificator.frontier(1).floor_tp(),
                ]
                .into_iter()
                .flatten()
                .min();

                let mut min_cap = None;
                let mut highest_tp = None;
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        highest_tp = max_tp(highest_tp, tp);
                    }
                    if min_cap.is_none() {
                        min_cap = Some(cap);
                    }
                }
                if let Some(floor) = settled_below {
                    // the floor itself is still live, so the last settled tp is floor-1
                    highest_tp = match (highest_tp, floor.checked_sub(1)) {
                        (Some(h), Some(f)) => Some(h.min(f)),
                        _ => None,
                    };
                }

                if let Some(cap) = min_cap {
                    if let Some(tp) = highest_tp {
                        let mut res: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::default();
                        aggreg.release(tp, &mut res);
                        let mut send_result = res
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        output.session(&cap).give_container(&mut send_result);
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
