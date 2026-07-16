use std::cmp::max;
use std::collections::HashMap;
use std::ops::Range;

use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::progress_data_structures::minimal_capability_retainer::MinimalCapabilityRetainer;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{
    TemporalStateCleanerGeneral, TemporalStateCleanerSpecial,
};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{
    flatten_transmission_ranges, get_first, get_first_and_last, get_last_elem, OperatorOptions,
    TDataTime, TransmissionRange, Valuation,
};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::{Antichain, Timestamp};

use crate::operators;
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index, reorder_agg_attributes};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{init_overlap_free_partial_since, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::init_overlap_free_partial_neg_since;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys, split_keys_values};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::past_temporal::past_shared_functionalities::{
    once_relevant_range_0_a_inf_special, once_relevant_range_0_b,
    once_relevant_range_0_b_special, once_relevant_range_a_b,
    once_relevant_range_a_b_special, relevant_range_since_a_b
};
use crate::operators::temporal_shared_functions::ranges_to_result;

pub trait PastOperators<'scope, T: Timestamp> {
    fn since_finite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn since_infinite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn since_agg(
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

    fn since_agg_let_past(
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

    fn prev(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn once_finite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn once_infinite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn once_agg(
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

    fn once_agg_let_past(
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

    fn neg_since(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> PastOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn since_finite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let rhs_index_location = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            relevant_range_since_a_b
        };

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let summary = if interval.get_start() == 0 {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };
        let top_chain = Antichain::from_elem(Top);

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since finite",
            summary,
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            // upon a new update give alpha frontier and probe
                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                alphas.iter_mut().for_each(|(tuple, alpha)| {
                                    let range = state_cleaner.get_mut(tuple);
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range)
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
                                .session(
                                    &minimal_beta_cap
                                        .compare_and_get_lower(capas.clone())
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result);
                        } else {
                            output
                                .session(
                                    &minimal_beta_cap
                                        .get_capability()
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result)
                        }
                    }
                    minimal_beta_cap.reset();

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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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

                    notificator.for_each(&[&time_frontier, &lhs_frontier], |time, _| {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(time.time().clone().unwrap()));
                        }
                    });

                    if [&time_frontier, &lhs_frontier]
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

    fn since_infinite(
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
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity(8);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };
        let summary = if interval.get_start() == 0 {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since infinite",
            summary,
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if interval.get_start() != 0 {
                                if let Some(relevant_range) =
                                    relevant_range(lower, upper, &mut obs_seq, tp)
                                {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        let range = state_cleaner.get_mut(tuple);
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range)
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
                                .session(
                                    &minimal_beta_cap
                                        .compare_and_get_lower(capas.clone())
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result);
                        } else {
                            output
                                .session(
                                    &minimal_beta_cap
                                        .get_capability()
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result)
                        }
                    }

                    minimal_beta_cap.reset();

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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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

                    notificator.for_each(&[&time_frontier, &lhs_frontier], |time, _| {
                        if let Some(capas) = cap.as_mut() {
                            capas.downgrade(&TimePoint(time.time().unwrap()));
                        }
                    });

                    if [&time_frontier, &lhs_frontier]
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

    fn since_agg(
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

        let mut obs_seq = ObservationSequence::init();
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity(8);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_start() == 0 && group_by.is_empty() {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 && group_by.is_empty() {
            0usize
        } else {
            1usize
        };
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            summary,
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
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
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            // The end-of-stream flush releases up to the highest
                            // REGISTERED tp (NotificatorWithMemory falls back to 0
                            // otherwise): without this, reverse/OOO tails were lost
                            // -- reverse delivery emitted zero verdicts.
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                alphas.iter_mut().for_each(|(tuple, alpha)| {
                                    let range = state_cleaner.get_mut(tuple);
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
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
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
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            if let Some(capa) = cap.as_mut() {
                                let lowest_tp =
                                    results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                                let mut send_result =
                                    results
                                        .drain()
                                        .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                output
                                    .session(&capa.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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
                            if let Some(capas) = cap.as_mut() {
                                if let TimePoint(tp) = time.time().clone() {
                                    capas.downgrade(&TimePoint(tp));
                                }
                            }
                        },
                    );

                    // The frontier-driven release above needs ALL THREE frontiers
                    // (notifier.highest_tp only fires the EOS flush once every input
                    // has closed); dropping the capability when only time+lhs are
                    // closed silently discards the entire unreleased tail if rhs
                    // closes in a later activation (reverse mode: all verdicts).
                    if [&time_frontier, &lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn since_agg_let_past(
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

        let mut obs_seq = ObservationSequence::init();
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity(8);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::new();

        let top_chain = Antichain::from_elem(Top);
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let summary = if interval.get_start() == 0 {
            TimePoint(0usize)
        } else {
            TimePoint(1usize)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            summary,
            move |capability, _| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            time_notifier.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                alphas.iter_mut().for_each(|(tuple, alpha)| {
                                    let range = state_cleaner.get_mut(tuple);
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
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(reorder_agg_attributes(
                                                        &tup,
                                                        &group_by_indices,
                                                    ))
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
                            time_notifier.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        if !vals.is_empty() {
                                            let cst = tuple[term_index].clone();
                                            aggreg
                                                .entry(reorder_agg_attributes(
                                                    &tup,
                                                    &group_by_indices,
                                                ))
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    let vals =
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range);
                                    if !vals.is_empty() {
                                        let cst = tuple[term_index].clone();
                                        aggreg
                                            .entry(reorder_agg_attributes(
                                                &tuple,
                                                &group_by_indices,
                                            ))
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
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(
                                        &minimal_beta_cap
                                            .compare_and_get_lower(capas.clone())
                                            .delayed(&TimePoint(lowest_tp)),
                                    )
                                    .give_container(&mut send_result);
                            } else {
                                output
                                    .session(
                                        &minimal_beta_cap
                                            .get_capability()
                                            .delayed(&TimePoint(lowest_tp)),
                                    )
                                    .give_container(&mut send_result)
                            }
                        }

                        minimal_beta_cap.reset_if(tp);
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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

                    time_notifier.for_each(&[&time_frontier, &lhs_frontier], |time, _| {
                        if let Some(capas) = cap.as_mut() {
                            if let TimePoint(tp) = time.time().clone() {
                                capas.downgrade(&TimePoint(tp));
                            }
                        }
                    });

                    // Keep the capability until every frontier feeding the
                    // notifier-driven release has closed (see since_agg): the EOS
                    // flush otherwise falls back to minimal_beta_cap, whose retained
                    // capability may be stale or absent after reset_if.
                    if [&time_frontier, &lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn prev(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity(8);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);

        let output = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Prev",
            TimePoint(1),
            |capability, _| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(capability);
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.register_time_point(tp);
                            time_notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            let relevant_range = (if tp > 0 { tp - 1 } else { 0 })..tp + 1;
                            betas.iter_mut().for_each(|(tup, sats)| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(&mut obs_seq, relevant_range.clone());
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
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_prev(interval),
                                    );
                                }

                                let pseq = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = pseq.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| pseq.insert_beta(*tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = pseq.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output
                                .session(&time.delayed(&TimePoint(lowest_tp), 0))
                                .give_container(&mut send_result);
                        }
                    });

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                        time_frontier.frontier().as_option(),
                        data_frontier.frontier().as_option(),
                    ]) {
                        betas.retain(|_, beta| {
                            Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                        });
                        if tp > 0 {
                            obs_seq.clean_up_tp(tp - 1);
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    time_notifier.for_each(&[&time_frontier], |time, _| {
                        if let Some(capa) = cap.as_mut() {
                            capa.downgrade(&TimePoint(time.time().unwrap() + 1));
                        }
                    });

                    if [&time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (attrs.clone(), output)
    }

    fn once_finite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity(8);

        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_start() == 0 {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let once_relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once finite",
            summary,
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.register_time_point(tp);
                            time_notifier.notify_at(time.delayed(&TimePoint(tp), 0));

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if let Some(relevant_range) =
                                once_relevant_range(lower, upper, &mut obs_seq, tp)
                            {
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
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
                                .session(
                                    &minimal_beta_cap
                                        .compare_and_get_lower(capas.clone())
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result);
                        } else {
                            output
                                .session(
                                    &minimal_beta_cap
                                        .get_capability()
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result)
                        }
                    }

                    minimal_beta_cap.reset();

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                        time_frontier.frontier().as_option(),
                        data_frontier.frontier().as_option(),
                    ]) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                        });
                        if let InfinityIntervalsReturn::Literal(frontier_ts) =
                            obs_seq.associated_interval_tp(tp)
                        {
                            if frontier_ts > interval.get_raw_end() {
                                obs_seq.clean_up_ts(frontier_ts - (interval.get_raw_end() + 1));
                            }
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    time_notifier.for_each(&[&time_frontier], |time, _| {
                        if let Some(capa) = cap.as_mut() {
                            if let TimePoint(tp) = time.time().clone() {
                                capa.downgrade(&TimePoint(tp + off_set));
                            }
                        }
                    });

                    if [&time_frontier]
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

    fn once_infinite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        _options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_start() == 0 {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity(8);

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            summary,
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });
                let mut highest_tp = 0;
                move |(time_input, time_frontier), (data_input, _data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.register_time_point(tp);
                            time_notifier.notify_at(time.delayed(&TimePoint(tp), 0));

                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if interval.get_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }

                            betas.iter_mut().for_each(|(tuple, beta)| {
                                let vals = beta.update(&mut obs_seq, tp..tp);
                                if !vals.is_empty() {
                                    ranges_to_result(tuple.clone(), vals, &mut results);
                                }
                            });
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let TimePoint(tp) = time.time().clone() {
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();

                                // unify by removing get_last and first
                                let (insert_tp, _) = get_first_and_last(&sats);

                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let vals = beta.insert_beta(insert_tp, &mut obs_seq);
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
                                .session(
                                    &minimal_beta_cap
                                        .compare_and_get_lower(capas.clone())
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result);
                        } else {
                            output
                                .session(
                                    &minimal_beta_cap
                                        .get_capability()
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result)
                        }
                    }

                    minimal_beta_cap.reset();

                    time_notifier.for_each(&[&time_frontier], |time, _| {
                        if let Some(capa) = cap.as_mut() {
                            if let TimePoint(tp) = time.time().clone() {
                                capa.downgrade(&TimePoint(tp + off_set));
                            }
                        }
                    });

                    if [&time_frontier]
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

    fn once_agg(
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
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity(8);

        let relevant_range_fn = if interval.is_infinite() {
            once_relevant_range_0_a_inf_special
        } else {
            if interval.get_start() == 0 {
                once_relevant_range_0_b_special
            } else {
                once_relevant_range_a_b_special
            }
        };
        let truncation_fn = if interval.is_infinite() {
            get_first
        } else {
            flatten_transmission_ranges
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(capability);
                let mut highest_tp = 0;

                move |(data_input, data_frontier), (time_input, time_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            notifier.register_time_point(tp);
                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) =
                                relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp)
                            {
                                betas.iter_mut().for_each(|(tuple, beta)| {
                                    let (old_min, old_max, old_n) = beta.min_max_len();
                                    let vals = beta.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        aggreg
                                            .entry(reorder_agg_attributes(tuple, &group_by_indices))
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(tuple[term_index].clone(), vals);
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
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();
                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let (old_min, old_max, old_n) = beta.min_max_len();
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    aggreg
                                        .entry(reorder_agg_attributes(&tuple, &group_by_indices))
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(tuple[term_index].clone(), vals);
                                }
                            }
                        }
                    });

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().as_option(),
                        data_frontier.frontier().as_option(),
                    ]) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            if let Some(capa) = cap.as_mut() {
                                let lowest_tp =
                                    results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                                let mut send_result =
                                    results
                                        .drain()
                                        .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                output
                                    .session(&capa.delayed(&TimePoint(lowest_tp)))
                                    .give_container(&mut send_result);
                            }
                        }

                        if let Some(capa) = cap.as_mut() {
                            capa.downgrade(&TimePoint(tp));
                        }
                    }

                    // GC only for finite intervals: an infinite Once must keep its earliest
                    // satisfactions and their obs_seq entries live forever (mirrors
                    // once_infinite, which runs no state cleaner).
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                            time_frontier.frontier().as_option(),
                            data_frontier.frontier().as_option(),
                        ]) {
                            betas.retain(|_, beta| {
                                CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                            });
                            if let InfinityIntervalsReturn::Literal(frontier_ts) =
                                obs_seq.associated_interval_tp(tp)
                            {
                                if frontier_ts > interval.get_raw_end() {
                                    obs_seq.clean_up_ts(frontier_ts - (interval.get_raw_end() + 1));
                                }
                            }
                            state_cleaner.dynamic_adapting();
                        }
                    }

                    if [&time_frontier, &data_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn once_agg_let_past(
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
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity(8);

        let relevant_range_fn = if interval.is_infinite() {
            once_relevant_range_0_a_inf_special
        } else {
            if interval.get_start() == 0 {
                once_relevant_range_0_b_special
            } else {
                once_relevant_range_a_b_special
            }
        };
        let truncation_fn = if interval.is_infinite() {
            get_first
        } else {
            flatten_transmission_ranges
        };
        let summary = if interval.get_start() == 0 {
            TimePoint(0usize)
        } else {
            TimePoint(1usize)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            summary,
            |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });
                let mut highest_tp = 0;

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            time_notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);

                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) =
                                relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp)
                            {
                                betas.iter_mut().for_each(|(tuple, beta)| {
                                    let (old_min, old_max, old_n) = beta.min_max_len();
                                    let vals = beta.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        aggreg
                                            .entry(reorder_agg_attributes(tuple, &group_by_indices))
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(tuple[term_index].clone(), vals);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();
                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let (old_min, old_max, old_n) = beta.min_max_len();
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    aggreg
                                        .entry(reorder_agg_attributes(&tuple, &group_by_indices))
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(tuple[term_index].clone(), vals);
                                }
                            }
                        }
                    });

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().as_option(),
                        data_frontier.frontier().as_option(),
                    ]) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if let Some(capas) = cap.as_mut() {
                                output
                                    .session(
                                        &minimal_beta_cap
                                            .compare_and_get_lower(capas.clone())
                                            .delayed(&TimePoint(lowest_tp)),
                                    )
                                    .give_container(&mut send_result);
                            } else {
                                output
                                    .session(
                                        &minimal_beta_cap
                                            .get_capability()
                                            .delayed(&TimePoint(lowest_tp)),
                                    )
                                    .give_container(&mut send_result)
                            }
                        }

                        minimal_beta_cap.reset_if(tp);
                    }

                    // GC only for finite intervals: an infinite Once must keep its earliest
                    // satisfactions and their obs_seq entries live forever (mirrors
                    // once_infinite, which runs no state cleaner).
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                            time_frontier.frontier().as_option(),
                            data_frontier.frontier().as_option(),
                        ]) {
                            betas.retain(|_, beta| {
                                CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                            });
                            if let InfinityIntervalsReturn::Literal(frontier_ts) =
                                obs_seq.associated_interval_tp(tp)
                            {
                                if frontier_ts > interval.get_raw_end() {
                                    obs_seq.clean_up_ts(frontier_ts - (interval.get_raw_end() + 1));
                                }
                            }
                            state_cleaner.dynamic_adapting();
                        }
                    }

                    time_notifier.for_each(&[&time_frontier], |time, _| {
                        if let Some(capa) = cap.as_mut() {
                            if let TimePoint(tp) = time.time().clone() {
                                capa.downgrade(&TimePoint(tp + off_set));
                            }
                        }
                    });

                    // Match once_agg: the notifier-driven release uses BOTH the time
                    // and data frontiers, so the capability must survive until both
                    // have closed or the EOS flush loses its primary emission path.
                    if [&time_frontier, &data_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn neg_since(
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
        let mut alphas: HashMap<Vec<Constant>, Box<dyn operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast>> = HashMap::with_capacity(8);
        let mut obs_seq: ObservationSequence = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let mut max_tp: Option<usize> = None;

        let top_chain = Antichain::from_elem(Top);
        let summary = if interval.get_start() == 0 {
            TimePoint(0)
        } else {
            TimePoint(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Since",
            summary,
            move |capability, _| {
                let mut clean_up_notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut minimal_beta_cap = MinimalCapabilityRetainer::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(if interval.get_start() == 0 {
                    capability
                } else {
                    capability.delayed(&TimePoint(1))
                });

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let TimePoint(tp) = time.time().clone() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            clean_up_notificator
                                .notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if !(interval.is_infinite() && interval.get_start() == 0) {
                                obs_seq.insert(tp, ts);
                            }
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_neg_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    pseq.insert_alpha(*tp, &mut obs_seq);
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
                            minimal_beta_cap
                                .register_capability(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_neg_since(interval),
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
                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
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

                    // max_relevant_tp is inclusive
                    for (tuple, betas) in alphas.iter_mut() {
                        let min_relevant_tp = betas.min_tp().unwrap_or(0);
                        if !(min_relevant_tp..max_relevant_tp + 1).is_empty() && max_relevant_tp > 0
                        {
                            // `tuple` is the alphas-map key and already projected.
                            let range = state_cleaner.get_mut(tuple);
                            for (tup, vals) in
                                betas.compute_sats(max_relevant_tp, &mut obs_seq, range)
                            {
                                if !vals.is_empty() {
                                    ranges_to_result(tup, vals, &mut results);
                                }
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
                                .session(
                                    &minimal_beta_cap
                                        .compare_and_get_lower(capas.clone())
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result);
                        } else {
                            output
                                .session(
                                    &minimal_beta_cap
                                        .get_capability()
                                        .delayed(&TimePoint(lowest_tp)),
                                )
                                .give_container(&mut send_result)
                        }
                    }
                    minimal_beta_cap.reset();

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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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

                    // Downgrade (and eventually drop) the retained capability only
                    // once the BETA (rhs) frontier has also passed: NegSince defers
                    // beta-driven verdicts to the frontier-driven compute_sats loop,
                    // which can emit for an old tp on an invocation where no input
                    // holds a capability for it. Downgrading on time+lhs alone lets
                    // `cap` race past outstanding betas and the emit path then
                    // panics in `delayed(&TimePoint(lowest_tp))` (observed:
                    // delay/ooo-epoch, 'delay Capability{105} to TimePoint(8)'), or
                    // unwraps an empty MinimalCapabilityRetainer after `cap = None`
                    // on a pure frontier-advance flush. Betas complete at EOS, so
                    // this only delays downgrades, never deadlocks.
                    clean_up_notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let Some(capas) = cap.as_mut() {
                                capas.downgrade(&TimePoint(time.time().clone().unwrap()));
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
