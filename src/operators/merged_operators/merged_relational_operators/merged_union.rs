//! Merged temporal-connective UNION (fused `lhs OR rhs`): each side's verdict
//! ranges are merged through a per-key dedupe stash (SatisfactionSequence);
//! the sides never probe each other's state.
//!
//! Progress story (capability discipline):
//! - ONE retained capability; downgrades bounded by NotificatorWithMemory
//!   over ALL THREE frontiers -> SafeCleanUp (max future reach of the two
//!   sides), applied FORWARD-ONLY.
//! - Infinite FUTURE sides pin the capability until EOS (SafeCleanUp None),
//!   mirroring eventually_infinite; the planner should not route
//!   EVENTUALLY[a,*) sides here.
//! - No operator-level parking: `results` drains before the downgrade each
//!   activation, so no parked-min clamp is needed.
//! - GC: per-side and INDEPENDENT (no cross-probing, unlike the merged
//!   join/anti-join); skipped on the EOS activation so parked state survives
//!   to the flush. KNOWN OPEN ITEM: the dedupe stash itself is never GC'd
//!   (assessment backlog vii).
//! - EOS: a full-range update_time converts still-parked satisfactions on
//!   both sides, routes them through the dedupe stash and emits BEFORE the
//!   capability is dropped and BEFORE any downgrade.
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{
    init_satisfaction_sequence, SatisfactionSequence,
};
use crate::operators::data_structures::types::CleanUp;
use std::cmp::max;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::{Antichain, Timestamp};

use crate::operators::merged_operators::merged_relational_operators::shared_functions::SafeCleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{
    operator_typ_to_state_cleaner, unfold_operator_typ,
};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{
    common_bound_variables, reorder_attributes,
};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};

pub trait MergedUnionOperator<'scope, T: Timestamp> {
    fn merged_union_operator(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

impl<'scope> MergedUnionOperator<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn merged_union_operator(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let rhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).2;
        let mut stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let mut obs_seq = ObservationSequence::init();

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) =
            unfold_operator_typ(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) =
            unfold_operator_typ(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Merged Union",
            move |capability, _| {
                let mut cap = Some(capability);
                let top_chain = Antichain::from_elem(Top);
                let mut notificator = NotificatorWithMemory::init();

                let mut highest_tp = 0usize;
                let mut lhs_state_cleaner =
                    operator_typ_to_state_cleaner(lhs_operator, options.clone());
                let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        lhs_state_cleaner.register_time(time.time().clone());
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());

                        if let TimePoint(tp) = time.time().clone() {
                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            // time update lhs
                            if let Some(relevant_range) =
                                lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp)
                            {
                                lhs_state.iter_mut().for_each(|(key, alpha)| {
                                    let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                    let vals =
                                        alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                    lhs_state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );

                                    if !stash.contains_key(key) {
                                        stash.insert(key.clone(), init_satisfaction_sequence());
                                    }

                                    let res = stash.get_mut(key).unwrap().insert(vals);
                                    transmission_ranges_to_result(key.clone(), res, &mut results);
                                });
                            }

                            // time update rhs
                            if let Some(relevant_range) =
                                rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp)
                            {
                                rhs_state.iter_mut().for_each(|(key, alpha)| {
                                    let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                    let vals =
                                        alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                    rhs_state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );

                                    // Reorder the rhs-native key to canonical (LHS) output
                                    // order, exactly as the rhs DATA path (line ~199) and
                                    // the EOS path do. Without this the same logical tuple
                                    // lands under two stash keys (broken dedup -> duplicate
                                    // verdicts) and its columns are emitted transposed under
                                    // the lhs schema when the two sides order shared
                                    // variables differently.
                                    let key = reorder_attributes(key.clone(), &rhs_key_indices);
                                    if !stash.contains_key(&key) {
                                        stash.insert(key.clone(), init_satisfaction_sequence());
                                    }

                                    let res = stash.get_mut(&key).unwrap().insert(vals);
                                    transmission_ranges_to_result(key.clone(), res, &mut results);
                                });
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            if !lhs_state.contains_key(&key) {
                                lhs_state.insert(key.clone(), lhs_constructor(lhs_interval));
                            }

                            let pseq = lhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();
                            let vals = pseq.insert_into(sats, &mut obs_seq);

                            if !stash.contains_key(&key) {
                                stash.insert(key.clone(), init_satisfaction_sequence());
                            }

                            let res = stash.get_mut(&key).unwrap().insert(vals);
                            transmission_ranges_to_result(key.clone(), res, &mut results);

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            lhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            if !rhs_state.contains_key(&key) {
                                rhs_state.insert(key.clone(), rhs_constructor(rhs_interval));
                            }

                            let pseq = rhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = pseq.get_min_max_len();
                            let vals = pseq.insert_into(sats, &mut obs_seq);

                            let key = reorder_attributes(key, &rhs_key_indices);
                            if !stash.contains_key(&key) {
                                stash.insert(key.clone(), init_satisfaction_sequence());
                            }

                            let res = stash.get_mut(&key).unwrap().insert(vals);
                            transmission_ranges_to_result(key.clone(), res, &mut results);

                            let (new_min, new_max, new_n) = pseq.get_min_max_len();
                            rhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }
                    });

                    let eos = [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow());

                    // Union never cross-probes one side's state with the other side's
                    // emissions (results flow through the dedupe stash only), so the
                    // two sides keep INDEPENDENT GC bounds — unlike the merged join /
                    // anti-join, whose sides must be min-coupled. Skipped on the EOS
                    // activation so still-parked state survives to the flush below.
                    if !eos {
                        if let Some(tp) = lhs_state_cleaner.highest_tp(
                            vec![
                                lhs_frontier.frontier().as_option(),
                                rhs_frontier.frontier().as_option(),
                                time_frontier.frontier().as_option(),
                            ],
                            lhs_interval,
                            &mut obs_seq,
                        ) {
                            lhs_state.retain(|_, seq| {
                                CleanUp::Keep
                                    == seq.cleaning_up(tp, &mut obs_seq, &mut lhs_state_cleaner)
                            });
                        }

                        if let Some(tp) = rhs_state_cleaner.highest_tp(
                            vec![
                                lhs_frontier.frontier().as_option(),
                                rhs_frontier.frontier().as_option(),
                                time_frontier.frontier().as_option(),
                            ],
                            rhs_interval,
                            &mut obs_seq,
                        ) {
                            rhs_state.retain(|_, seq| {
                                CleanUp::Keep
                                    == seq.cleaning_up(tp, &mut obs_seq, &mut rhs_state_cleaner)
                            })
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .map(|(tup, data)| (tup, data))
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if eos {
                        if cap.is_some() {
                            // End of stream: final knowledge — convert still-parked
                            // satisfactions on both sides (full-range update emits only
                            // NEW satisfactions; trait-level analogue of until_finite's
                            // flush_parked) and route them through the dedupe stash.
                            // Runs BEFORE the downgrade below: the notificator's
                            // all-None EOS answer is the highest registered tp and
                            // would strand these emissions below the capability.
                            let full_range = 0..highest_tp + 1;
                            lhs_state.iter_mut().for_each(|(key, alpha)| {
                                let vals = alpha.update_time(&mut obs_seq, full_range.clone());
                                if !vals.is_empty() {
                                    if !stash.contains_key(key) {
                                        stash.insert(key.clone(), init_satisfaction_sequence());
                                    }
                                    let res = stash.get_mut(key).unwrap().insert(vals);
                                    transmission_ranges_to_result(key.clone(), res, &mut results);
                                }
                            });
                            rhs_state.iter_mut().for_each(|(key, alpha)| {
                                let vals = alpha.update_time(&mut obs_seq, full_range.clone());
                                if !vals.is_empty() {
                                    let key = reorder_attributes(key.clone(), &rhs_key_indices);
                                    if !stash.contains_key(&key) {
                                        stash.insert(key.clone(), init_satisfaction_sequence());
                                    }
                                    let res = stash.get_mut(&key).unwrap().insert(vals);
                                    transmission_ranges_to_result(key.clone(), res, &mut results);
                                }
                            });
                            if !results.is_empty() {
                                let lowest_tp = results
                                    .iter()
                                    .map(|(_, vec)| vec[0].start())
                                    .min()
                                    .unwrap();
                                let mut send_result = results
                                    .drain()
                                    .map(|(tup, data)| (tup, data))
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

                    // Forward-only downgrade (same guard as until_finite/until_agg):
                    // safe_cut_off's first-carrier lookup can move backwards under
                    // partially resolved timestamp ties even though the notificator is
                    // monotone; a backwards downgrade panics in timely.
                    if let Some(tp) = notificator.highest_tp(vec![
                        lhs_frontier.frontier().as_option(),
                        rhs_frontier.frontier().as_option(),
                        time_frontier.frontier().as_option(),
                    ]) {
                        if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                            if let Some(capability) = cap.as_mut() {
                                if let TimePoint(cap_tp) = capability.time() {
                                    if *cap_tp < tp {
                                        capability.downgrade(&TimePoint(tp));
                                    }
                                }
                            }
                        }
                    }
                }
            },
        );

        (lhs_attrs.clone(), output_stream)
    }
}
