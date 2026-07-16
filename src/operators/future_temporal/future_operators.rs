use std::cmp::{max};
use std::collections::{HashMap};
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::{Antichain, Timestamp};
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{TemporalStateCleanerGeneral, TemporalStateCleanerSpecial};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index, reorder_agg_attributes};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::types::{OperatorOptions, Valuation, TDataTime, flatten_transmission_ranges, TransmissionRange, get_last};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::init_overlap_free_future_neg_until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys, split_keys_values};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::future_temporal::future_shared_functionalities::{eventually_relevant_range_0_b, eventually_relevant_range_a_b, eventually_relevant_range_a_inf, safe_cut_off};
use crate::operators::temporal_shared_functions::{ranges_to_result};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;

pub trait FutureOperators<'scope, T: Timestamp> {
    fn until_finite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn until_infinite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn until_agg(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, T>;

    fn next(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_finite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_infinite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_agg(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, T>;

    fn neg_until(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> FutureOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn until_finite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(capability);

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) = relevant_range(
                                ts + interval.get_start(),
                                ts + interval.get_raw_end(),
                                &mut obs_seq,
                                tp,
                            ) {
                                alphas.iter_mut().for_each(|(tuple, alpha)| {
                                    let range = state_cleaner.get_mut(&tuple);
                                    alpha
                                        .insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                            range,
                                        )
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            ranges_to_result(tup, vals, &mut results);
                                        });
                                });
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                        };
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().as_option(),
                                rhs_frontier.frontier().as_option(),
                                time_frontier.frontier().as_option(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let TimePoint(tp) = time.time() {
                                // Resolve the notified TIMEPOINT's TIMESTAMP and derive
                                // the tp-domain release bound with safe_cut_off (the same
                                // domain-correct chain the GC uses): the first timepoint
                                // whose ts == ts(tp) - b, clamped to the frontier. No
                                // future input (all at ts >= ts(tp)) can produce a verdict
                                // below it, and every verdict at or above it stays
                                // emittable at or above the bound. Guard forward-only:
                                // notification drain order is not contractually monotone,
                                // and skipping a downgrade is always safe.
                                if !interval.is_infinite() {
                                    if let Some(bound) =
                                        safe_cut_off(*tp, interval.get_raw_end(), &mut obs_seq)
                                    {
                                        if let Some(cap) = cap.as_mut() {
                                            if let TimePoint(cap_tp) = cap.time() {
                                                if *cap_tp < bound {
                                                    cap.downgrade(&TimePoint(bound));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                    );

                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        if cap.is_some() {
                            // End of stream: convert still-parked betas against the
                            // final observation sequence and emit, mirroring
                            // until_agg's release_all flush.
                            for (tuple, alpha) in alphas.iter_mut() {
                                let range = state_cleaner.get_mut(tuple);
                                alpha
                                    .flush_parked(&mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                            if !results.is_empty() {
                                let lowest_tp = results
                                    .iter()
                                    .map(|(_, vec)| vec[0].start())
                                    .min()
                                    .unwrap();
                                let mut send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                if let Some(capas) = cap.as_mut() {
                                    output
                                        .session(&capas.delayed(&TimePoint(lowest_tp)))
                                        .give_container(&mut send_result);
                                }
                            }
                        }
                        cap = None;
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn until_infinite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(capability);

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if interval.get_start() != 0 {
                                if let Some(relevant_range) = eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                ) {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        let range = state_cleaner.get_mut(&tuple);
                                        alpha
                                            .insert_time(
                                                &mut obs_seq,
                                                relevant_range.clone(),
                                                tp,
                                                range,
                                            )
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                ranges_to_result(tup, vals, &mut results);
                                            });
                                    });
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().as_option(),
                                rhs_frontier.frontier().as_option(),
                                time_frontier.frontier().as_option(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let TimePoint(tp) = time.time() {
                                if let Literal(current_ts) =
                                    obs_seq.associated_interval_ts_exact(*tp, *tp, Future)
                                {
                                    let upper_bound = interval.get_start();
                                    if upper_bound <= current_ts {
                                        let cut_off = current_ts - upper_bound;
                                        match obs_seq
                                            .associated_interval_ts_exact(cut_off, cut_off, Future)
                                        {
                                            Literal(_)
                                            | InfinityIntervalsReturn::Interval(_, _) => {
                                                let mut gaps: Vec<usize> =
                                                    Vec::with_capacity(alphas.len());
                                                let mut no_gap = false;
                                                alphas.iter_mut().for_each(|(_, pseq)| {
                                                    if let Some(gap) = pseq.has_gap(*tp) {
                                                        gaps.push(gap)
                                                    } else {
                                                        no_gap = true
                                                    }
                                                });

                                                // A key with a smaller gap can still produce
                                                // verdicts above it, so only the minimum gap
                                                // is safe. With no keyed state at all, nothing
                                                // below the notified tp can be satisfied
                                                // anymore. A later key can report a lower gap,
                                                // so never move the capability backwards.
                                                let min_gap = if no_gap {
                                                    None
                                                } else {
                                                    gaps.iter().min().copied().or(Some(*tp))
                                                };
                                                if let Some(min_gap) = min_gap {
                                                    if let Some(cap) = cap.as_mut() {
                                                        if let TimePoint(cap_tp) = cap.time() {
                                                            if *cap_tp < min_gap {
                                                                cap.downgrade(&TimePoint(min_gap));
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                            _ => {}
                                        };
                                    }
                                }
                            }
                        },
                    );

                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        if cap.is_some() {
                            // End of stream: the observation sequence is final, so a
                            // parked beta that is resolvable now will never be
                            // revisited by an alpha- or time-input unpark — convert
                            // and emit before dropping the capability (until_agg
                            // does the same via release_all; neg_until flushes
                            // through its per-invocation compute_beta).
                            for (tuple, alpha) in alphas.iter_mut() {
                                let range = state_cleaner.get_mut(tuple);
                                alpha
                                    .flush_parked(&mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                            if !results.is_empty() {
                                let lowest_tp = results
                                    .iter()
                                    .map(|(_, vec)| vec[0].start())
                                    .min()
                                    .unwrap();
                                let mut send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                if let Some(capas) = cap.as_mut() {
                                    output
                                        .session(&capas.delayed(&TimePoint(lowest_tp)))
                                        .give_container(&mut send_result);
                                }
                            }
                        }
                        cap = None;
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn until_agg(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::new();

        let mut highest_tp = 0usize;

        let top_chain = Antichain::from_elem(Top);
        let relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(capability);
                // Highest position released by the [a,∞) gap-based release; a later key can
                // report a numerically lower gap, so the bound must never move backwards.
                let mut agg_released_until: Option<usize> = None;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            highest_tp = max(highest_tp, tp);

                            let relevant_range_opt = if interval.is_infinite() {
                                eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                )
                            } else {
                                relevant_range(
                                    ts + interval.get_start(),
                                    ts + interval.get_raw_end(),
                                    &mut obs_seq,
                                    tp,
                                )
                            };
                            if let Some(relevant_range) = relevant_range_opt {
                                alphas.iter_mut().for_each(|(tuple, alpha)| {
                                    let range = state_cleaner.get_mut(&tuple);
                                    alpha
                                        .insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                            range,
                                        )
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            if !vals.is_empty() {
                                                let val_key =
                                                    reorder_agg_attributes(&tup, &group_by_indices);
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(val_key)
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                        });
                                });
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        if !vals.is_empty() {
                                            let val_key =
                                                reorder_agg_attributes(&tup, &group_by_indices);
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(val_key)
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                    });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    let vals =
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range);
                                    if !vals.is_empty() {
                                        let val_key =
                                            reorder_agg_attributes(&tuple, &group_by_indices);
                                        let cst = tuple[term_index].clone();
                                        aggreg
                                            .entry(val_key)
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(cst, vals);
                                    }
                                });
                            }
                        }
                    });

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().as_option(),
                        lhs_frontier.frontier().as_option(),
                        rhs_frontier.frontier().as_option(),
                    ]) {
                        if interval.is_infinite() {
                            // [a,∞): a position is final once every key's alpha sequence has a
                            // confirmed gap above it — alpha continuity to any future beta is
                            // broken, so no new contribution can reach it. A key that has not
                            // appeared below the frontier can never reach back either.
                            let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                            let mut no_gap = false;
                            alphas.iter_mut().for_each(|(_, pseq)| {
                                if let Some(gap) = pseq.has_gap(tp) {
                                    gaps.push(gap)
                                } else {
                                    no_gap = true
                                }
                            });

                            let bound_opt = if no_gap {
                                None
                            } else {
                                gaps.iter().min().copied().or(Some(tp))
                            };

                            if let Some(bound) = bound_opt {
                                let advance = match agg_released_until {
                                    None => true,
                                    Some(prev) => bound > prev,
                                };
                                if advance {
                                    agg_released_until = Some(bound);
                                    aggreg.retain(|tup, agg| {
                                        CleanUp::Keep
                                            == agg.release(bound, tup.clone(), &mut results)
                                    });

                                    if let Some(cap) = cap.as_mut() {
                                        if !results.is_empty() {
                                            let lowest_tp = results
                                                .iter()
                                                .map(|(_, vec)| vec[0].start())
                                                .min()
                                                .unwrap();
                                            let mut send_result =
                                                results.drain().collect::<Vec<(
                                                    Valuation,
                                                    Vec<TransmissionRange>,
                                                )>>(
                                                );
                                            output
                                                .session(&cap.delayed(&TimePoint(lowest_tp)))
                                                .give_container(&mut send_result);
                                        }

                                        cap.downgrade(&TimePoint(bound));
                                    }
                                }
                            }
                        } else if let Some(a) =
                            safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                        {
                            // `a` is the first position with ts == ts(tp) - b, resolved
                            // in the correct domain (tp -> ts, then ts -> first tp) by
                            // safe_cut_off and clamped to the frontier: a later beta with
                            // a tied timestamp still reaches its window edge, so release
                            // only strictly below it.
                            if a > 0 {
                                let bound = a - 1;
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release(bound, tup.clone(), &mut results)
                                });

                                if let Some(cap) = cap.as_mut() {
                                    if !results.is_empty() {
                                        let lowest_tp = results
                                            .iter()
                                            .map(|(_, vec)| vec[0].start())
                                            .min()
                                            .unwrap();
                                        let mut send_result =
                                            results.drain().collect::<Vec<(
                                                Valuation,
                                                Vec<TransmissionRange>,
                                            )>>(
                                            );
                                        output
                                            .session(&cap.delayed(&TimePoint(lowest_tp)))
                                            .give_container(&mut send_result);
                                    }
                                }
                            }
                        }
                    }

                    // Runs after the release block: the release bound is computed over
                    // the pre-GC alphas map, pending aggregates live in `aggreg` (which
                    // GC never touches), and the variant clean_up is gap-gated
                    // internally, so it only drains state that can no longer emit
                    // values for any unreleased position.
                    // [a,∞) may run GC again: PartialSequence::clean_up records an
                    // evidence watermark, so when cleanup empties a surviving key's
                    // alpha sequence, has_gap(tp) keeps answering Some(tp) for every
                    // tp at/above the cleanup bound — exactly the index == len answer
                    // of the uncleaned sequence. The gap-based release above queries
                    // at tp = min-frontier - 1, and the GC bound safe_cut_off derives
                    // from the same frontiers in this round (release runs first), so
                    // every later release query is >= the watermark and the release
                    // sees answers identical to the no-GC baseline.
                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().as_option(),
                                rhs_frontier.frontier().as_option(),
                                time_frontier.frontier().as_option(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map
                                        .clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    // Hoisted out of the per-notification closure: aggreg is
                    // not mutated inside the loop, and the scan is O(#groups).
                    let parked_min = aggreg
                        .values()
                        .filter_map(|agg| agg.lowest_pending_tp())
                        .min();
                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let TimePoint(tp) = time.time() {
                                // Domain-correct tp bound via safe_cut_off (see
                                // until_finite); forward-only downgrade.
                                if !interval.is_infinite() {
                                    if let Some(bound) =
                                        safe_cut_off(*tp, interval.get_raw_end(), &mut obs_seq)
                                    {
                                        // Unlike until_finite, verdicts here are not
                                        // emitted where they are computed: they park in
                                        // `aggreg` until a release round drains them at
                                        // their own timepoint, and the release block is
                                        // gated on safe_cut_off resolving at the
                                        // notifier high (Empty when ts(high) - b has no
                                        // carrier => release skipped) while this loop
                                        // resolves per notified tp. Never downgrade past
                                        // the lowest parked aggregate position, or the
                                        // later release / EOS release_all emission
                                        // panics in delayed() (reverse-mode repro on
                                        // agg_ab_small.csv: cap 4 vs parked tp 1).
                                        let bound = match parked_min {
                                            Some(parked_min) => bound.min(parked_min),
                                            None => bound,
                                        };
                                        if let Some(cap) = cap.as_mut() {
                                            if let TimePoint(cap_tp) = cap.time() {
                                                if *cap_tp < bound {
                                                    cap.downgrade(&TimePoint(bound));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        },
                    );

                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (tup, agg) in aggreg.iter_mut() {
                            agg.release_all(tup.clone(), &mut results);
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(&capas.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
                        }

                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn next(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity(8);
        let mut state_cleaner = TemporalStateCleanerSpecial::init(
            options.get_future_temporal_clean_up(),
            options.get_clean_up_step(),
        );

        let top_chain = Antichain::from_elem(Top);

        let output =
            self.binary_frontier(time_stream, Pipeline, Pipeline, "Next", |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut cap = Some(capability);

                move |(data_input, data_frontier), (time_input, time_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            state_cleaner.register_time(time.time().clone());
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            betas.iter_mut().for_each(|(tup, sats)| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(
                                    &mut obs_seq,
                                    (if tp > 0 { tp - 1 } else { 0 })..tp + 1,
                                );
                                let (new_min, new_max, new_n) = sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                if !vals.is_empty() {
                                    ranges_to_result(tup.clone(), vals, &mut results);
                                }
                            });
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(&capas.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            state_cleaner.register_time(time.time().clone());
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_next(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(&capas.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
                        }
                    });

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                        vec![
                            time_frontier.frontier().as_option(),
                            data_frontier.frontier().as_option(),
                        ],
                        interval.get_raw_end(),
                        &mut obs_seq,
                    ) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                        });
                        if tp > 0 {
                            obs_seq.clean_up_tp(tp - 1);
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    notificator.for_each(&[&data_frontier, &time_frontier], |time, _| {
                        if let TimePoint(tp) = time.time() {
                            // Next's verdict horizon is one step regardless of the interval.
                            if *tp > 0 {
                                let cut_off = *tp - 1;
                                if let Some(cap) = cap.as_mut() {
                                    if let TimePoint(tp) = cap.time().clone() {
                                        if tp < cut_off {
                                            cap.downgrade(&TimePoint(cut_off));
                                        }
                                    }
                                }
                                obs_seq.clean_up_tp(cut_off);
                            }
                        }
                    });

                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            });

        (attrs.clone(), output)
    }

    fn eventually_finite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity(8);

        let eventually_relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                let mut notifier: FrontierNotificator<TDataTime> = FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(capability);

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) = eventually_relevant_range(
                                ts + interval.get_start(),
                                ts + interval.get_raw_end(),
                                &mut obs_seq,
                                tp,
                            ) {
                                betas.iter_mut().for_each(|(tup, beta_sats)| {
                                    let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                    let vals =
                                        beta_sats.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        ranges_to_result(tup.clone(), vals, &mut results);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                        vec![
                            time_frontier.frontier().as_option(),
                            data_frontier.frontier().as_option(),
                        ],
                        interval.get_raw_end(),
                        &mut obs_seq,
                    ) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                        });
                        obs_seq.clean_up_tp(tp);
                        state_cleaner.dynamic_adapting();
                    }

                    notifier.for_each(&[&time_frontier, &data_frontier], |time, _| {
                        if let Some(elapsed_tp) = safe_cut_off(
                            time.time().clone().unwrap(),
                            interval.get_raw_end(),
                            &mut obs_seq,
                        ) {
                            if let Some(cap) = cap.as_mut() {
                                cap.downgrade(&TimePoint(elapsed_tp));
                            }
                        }
                    });

                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn eventually_infinite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        _options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity(8);

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually infinite",
            move |capability, _info| {
                let mut notifier: FrontierNotificator<TDataTime> = FrontierNotificator::default();
                let mut cap = Some(capability);

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if interval.get_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }

                            betas.iter_mut().for_each(|(tup, beta)| {
                                let vals = beta.update(&mut obs_seq, 0..0);
                                if !vals.is_empty() {
                                    ranges_to_result(tup.clone(), vals, &mut results);
                                }
                            });
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    // Drain pending notifications; eventually [a,∞) cannot downgrade
                    // its capability mid-stream (a beta at any later timestamp can
                    // still satisfy any earlier position).
                    notifier.for_each(&[&time_frontier, &data_frontier], |_, _| {});

                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn eventually_agg(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::new();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity(8);

        let eventually_relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };
        let truncation_fn = if interval.is_infinite() {
            get_last
        } else {
            flatten_transmission_ranges
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(capability);

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            let relevant_range_opt = if interval.is_infinite() {
                                eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                )
                            } else {
                                eventually_relevant_range(
                                    ts + interval.get_start(),
                                    ts + interval.get_raw_end(),
                                    &mut obs_seq,
                                    tp,
                                )
                            };
                            if let Some(relevant_range) = relevant_range_opt {
                                betas.iter_mut().for_each(|(tup, beta_sats)| {
                                    let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                    let vals =
                                        beta_sats.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        let val_key =
                                            reorder_agg_attributes(tup, &group_by_indices);
                                        let cst = tup[term_index].clone();
                                        aggreg
                                            .entry(val_key)
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(cst, vals);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(_) = time.time().clone() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    let val_key = reorder_agg_attributes(&tuple, &group_by_indices);
                                    let cst = tuple[term_index].clone();
                                    aggreg
                                        .entry(val_key)
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(cst, vals);
                                }
                            }
                        }
                    });

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().as_option(),
                        data_frontier.frontier().as_option(),
                    ]) {
                        if !interval.is_infinite() {
                            if let Some(a) =
                                safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                            {
                                // `a` is the first position with ts == ts(tp) - b, resolved
                                // in the correct domain (tp -> ts, then ts -> first tp) by
                                // safe_cut_off and clamped to the frontier: a later beta
                                // with a tied timestamp still reaches its window edge, so
                                // release only strictly below it. Downgrade forward-only.
                                if a > 0 {
                                    let bound = a - 1;
                                    aggreg.retain(|tup, agg| {
                                        CleanUp::Keep
                                            == agg.release(bound, tup.clone(), &mut results)
                                    });

                                    if let Some(cap) = cap.as_mut() {
                                        if !results.is_empty() {
                                            let lowest_tp = results
                                                .iter()
                                                .map(|(_, vec)| vec[0].start())
                                                .min()
                                                .unwrap();
                                            let mut send_result =
                                                results.drain().collect::<Vec<(
                                                    Valuation,
                                                    Vec<TransmissionRange>,
                                                )>>(
                                                );
                                            output
                                                .session(&cap.delayed(&TimePoint(lowest_tp)))
                                                .give_container(&mut send_result);
                                        }

                                        if let TimePoint(cap_tp) = cap.time() {
                                            if *cap_tp < a {
                                                cap.downgrade(&TimePoint(a));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // GC is gated to finite intervals: for [a,∞) a later beta can
                    // still satisfy any earlier position (eventually_infinite has no
                    // GC and the infinite variants' clean_up is a no-op), and the
                    // observation sequence must be kept in full.
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                            vec![
                                time_frontier.frontier().as_option(),
                                data_frontier.frontier().as_option(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        ) {
                            betas.retain(|_, beta| {
                                CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                            });
                            obs_seq.clean_up_tp(tp);
                            state_cleaner.dynamic_adapting();
                        }
                    }

                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (tup, agg) in aggreg.iter_mut() {
                            agg.release_all(tup.clone(), &mut results);
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(&capas.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
                        }

                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn neg_until(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture>> = HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let top_chain = Antichain::from_elem(Top);

        let mut max_tp: Option<usize> = None;

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Until",
            move |capability, _| {
                let mut cap = Some(capability);
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut clean_up_notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            obs_seq.insert(tp, data.flat_map(|d| d.drain(..)).next().unwrap());
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_neg_until(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .for_each(|tp| {
                                        pseq.insert_alpha(tp, &mut obs_seq);
                                    });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_future_neg_until(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    let lhs_frontier_inner = lhs_frontier.frontier();
                    let frontier_lhs = lhs_frontier_inner.as_option();
                    let max_relevant_tp = if let Some(TimePoint(curr_frontier_tp)) = frontier_lhs {
                        *curr_frontier_tp
                    } else {
                        max_tp.unwrap_or(0) + 1
                    };

                    for (tuple, betas) in alphas.iter_mut() {
                        let min_relevant_tp = betas.min_tp().unwrap_or(0);
                        if !(min_relevant_tp..max_relevant_tp + 1).is_empty() && max_relevant_tp > 0
                        {
                            // `tuple` is the alphas-map key and already projected.
                            let range = state_cleaner.get_mut(tuple);
                            for (tup, vals) in
                                betas.compute_sats(max_relevant_tp, &mut obs_seq, range)
                            {
                                ranges_to_result(tup, vals, &mut results);
                            }
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_past(vec![
                            lhs_frontier.frontier().as_option(),
                            rhs_frontier.frontier().as_option(),
                            time_frontier.frontier().as_option(),
                        ])
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    clean_up_notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            let frontier_tp = time.time().unwrap();
                            if !interval.is_infinite() {
                                // Finite window: resolve ts(frontier_tp) and derive the
                                // tp-domain bound via safe_cut_off (domain-correct chain);
                                // downgrade forward-only, a no-op is always safe.
                                if let Some(bound) = safe_cut_off(
                                    frontier_tp,
                                    interval.get_raw_end(),
                                    &mut obs_seq,
                                ) {
                                    if let Some(cap) = cap.as_mut() {
                                        if let TimePoint(cap_tp) = cap.time() {
                                            if *cap_tp < bound {
                                                cap.downgrade(&TimePoint(bound));
                                            }
                                        }
                                    }
                                }
                            } else if let Literal(current_ts) = obs_seq
                                .associated_interval_ts_exact(frontier_tp, frontier_tp, Future)
                            {
                                let upper_bound = interval.get_start();
                                if upper_bound <= current_ts {
                                    let cut_off = current_ts - upper_bound;
                                    match obs_seq
                                        .associated_interval_ts_exact(cut_off, cut_off, Future)
                                    {
                                        Literal(_) | InfinityIntervalsReturn::Interval(_, _) => {
                                            let mut gaps: Vec<usize> =
                                                Vec::with_capacity(alphas.len());
                                            let mut no_gap = false;
                                            alphas.iter_mut().for_each(|(_, pseq)| {
                                                if let Some(gap) = pseq.has_gap(frontier_tp) {
                                                    gaps.push(gap)
                                                } else {
                                                    no_gap = true
                                                }
                                            });

                                            // Only the minimum gap across keys is safe, and
                                            // a later key can report a lower gap, so never
                                            // move the capability backwards. No fallback for
                                            // an empty key map: with no alpha state at all,
                                            // future betas can still emit at old positions.
                                            let min_gap = if !no_gap && !gaps.is_empty() {
                                                gaps.iter().min()
                                            } else {
                                                None
                                            };
                                            if let Some(min_gap) = min_gap {
                                                if let Some(cap) = cap.as_mut() {
                                                    if let TimePoint(cap_tp) = cap.time() {
                                                        if cap_tp < min_gap {
                                                            cap.downgrade(&TimePoint(*min_gap));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        _ => {}
                                    };
                                }
                            }
                        },
                    );

                    if [&time_frontier, &lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}
