//! Merged temporal-connective ANTI-JOIN (fused `lhs AND NOT rhs`): alpha state
//! is keyed by the full lhs tuple, beta state by the projected common key;
//! alpha emissions are filtered through the beta side and PARKED against the
//! beta (rhs) frontier, unparking when it advances (new_frontier) and at EOS.
//!
//! Progress story (capability discipline):
//! - ONE retained capability; downgrades bounded by NotificatorWithMemory
//!   over ALL THREE frontiers -> SafeCleanUp (max future reach), applied
//!   FORWARD-ONLY.
//! - Parked alphas always sit at/above the beta frontier (everything below it
//!   is released eagerly at insert/unpark, which precede the downgrade in the
//!   same activation), and every mid-stream bound is <= min-frontier - 1 <
//!   beta frontier, so parked state can never be stranded below the
//!   capability; no parked-min clamp is needed. The EOS flush runs BEFORE the
//!   downgrade block because the notificator's all-None EOS answer is the
//!   highest registered tp.
//! - Infinite FUTURE sides pin the capability until EOS (SafeCleanUp None),
//!   mirroring eventually_infinite; the planner should not route
//!   EVENTUALLY[a,*) sides here.
//! - GC (R9 fix): the cleanup basis includes the TIME frontier (a lagging ts
//!   stream must hold back cleanup), and both sides are cleaned to the MIN of
//!   the per-side safe bounds — the old `lhs_tp >= rhs_tp` gate cleaned
//!   nothing under skew, so e.g. a future-lhs anti-join never GC'd at all.
//! - EOS: the beta side is completed first (full-range update), then
//!   still-parked alpha satisfactions are converted, filtered, unparked and
//!   emitted before the capability drops; GC is skipped on the EOS
//!   activation.
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::NoneElapsed;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::{
    joint_clean_up_cut, SafeCleanUp,
};
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{
    operator_typ_to_state_cleaner, unfold_anti_join_alpha, unfold_anti_join_beta,
    MergedConnectiveAlpha, MergedConnectiveBeta,
};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{
    beta_frontier_to_info, common_bound_variables, new_frontier,
};
use crate::operators::temporal_shared_functions::transmission_ranges_to_result;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use std::cmp::max;
use std::collections::HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::{Antichain, Timestamp};

pub trait MergedAntiJoinOperator<'scope, T: Timestamp> {
    fn merged_anti_join_operator(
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

impl<'scope> MergedAntiJoinOperator<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn merged_anti_join_operator(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let lhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) =
            unfold_anti_join_alpha(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) =
            unfold_anti_join_beta(rhs_operator.clone());

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Merged Anti Join",
            move |capability, _| {
                let mut cap = Some(capability);
                let top_chain = Antichain::from_elem(Top);
                let mut notificator = NotificatorWithMemory::init();

                let mut beta_frontier = NoneElapsed;

                let mut highest_tp = 0usize;
                let mut lhs_state_cleaner =
                    operator_typ_to_state_cleaner(lhs_operator, options.clone());
                let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    let tmp_beta_frontier =
                        beta_frontier_to_info(rhs_frontier.frontier().as_option());
                    time_input.for_each_time(|time, data| {
                        lhs_state_cleaner.register_time(time.time().clone());
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());

                        let tp = time.time().unwrap();
                        highest_tp = max(highest_tp, tp);
                        let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                        obs_seq.insert(tp, ts);

                        if let Some(relevant_range) =
                            lhs_relevant_range(ts, lhs_interval, &mut obs_seq, tp)
                        {
                            for (key, alpha) in lhs_state.iter_mut() {
                                let (old_min, old_max, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time_lhs(
                                    &mut obs_seq,
                                    relevant_range.clone(),
                                    tmp_beta_frontier,
                                );
                                let (new_min, new_max, new_n) = alpha.get_min_max_len();
                                lhs_state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if vals.is_empty() {
                                    continue;
                                }

                                let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                                let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                    beta.anti_join_wrapper(vals)
                                } else {
                                    vals
                                };

                                transmission_ranges_to_result(key.clone(), join_res, &mut results);
                            }
                        }

                        if let Some(relevant_range) =
                            rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp)
                        {
                            for (_, beta) in rhs_state.iter_mut() {
                                let (old_min, old_max, old_n) = beta.get_min_max_len();
                                let _ = beta.update_time_rhs(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = beta.get_min_max_len();
                                rhs_state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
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

                            let alpha = lhs_state.get_mut(&key).unwrap();
                            alpha.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = alpha.get_min_max_len();
                            let vals = alpha.insert_into_lhs(sats, &mut obs_seq, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.get_min_max_len();
                            lhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                            if vals.is_empty() {
                                continue;
                            }

                            let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                            let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                beta.anti_join_wrapper(vals)
                            } else {
                                vals
                            };

                            transmission_ranges_to_result(key.clone(), join_res, &mut results);
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            if !rhs_state.contains_key(&key) {
                                rhs_state.insert(key.clone(), rhs_constructor(rhs_interval));
                            }

                            let beta = rhs_state.get_mut(&key).unwrap();
                            beta.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, old_max, old_n) = beta.get_min_max_len();
                            let _ = beta.insert_beta_rhs(sats, &mut obs_seq);
                            let (new_min, new_max, new_n) = beta.get_min_max_len();
                            rhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }
                    });

                    if new_frontier(&mut beta_frontier, rhs_frontier.frontier().as_option()) {
                        anti_join_result(
                            &mut lhs_state,
                            &mut rhs_state,
                            beta_frontier,
                            &lhs_key_indices,
                            &mut results,
                        );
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

                    let eos = [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow());

                    // GC basis (R9 fix): ALL THREE frontiers, including the time input —
                    // with the ts stream lagging, a lhs/rhs-only basis runs ahead of
                    // timestamp resolution and drops state whose windows are still
                    // unresolved (permanently missing anti-join verdicts). Both sides
                    // are cleaned to the MIN of the two per-side safe bounds
                    // (previously nothing was cleaned while lhs_tp < rhs_tp, so e.g.
                    // any EVENTUALLY-lhs anti-join never GC'd at all: safe_cut_off
                    // keeps the future side's bound permanently below a past/base
                    // co-side's bound). Skipped on the EOS activation so still-parked
                    // state survives to the flush below.
                    if !eos {
                        let lhs_fr = lhs_frontier.frontier();
                        let rhs_fr = rhs_frontier.frontier();
                        let time_fr = time_frontier.frontier();
                        let clean_basis = vec![
                            lhs_fr.as_option(),
                            rhs_fr.as_option(),
                            time_fr.as_option(),
                        ];
                        let lhs_opt = lhs_state_cleaner.highest_tp(
                            clean_basis.clone(),
                            lhs_interval,
                            &mut obs_seq,
                        );
                        let rhs_opt = rhs_state_cleaner.highest_tp(
                            clean_basis,
                            rhs_interval,
                            &mut obs_seq,
                        );
                        if let Some(cut) = joint_clean_up_cut(lhs_opt, rhs_opt) {
                            lhs_state.retain(|_, inner| {
                                CleanUp::Keep
                                    == inner.clean_up_to_lhs(
                                        cut,
                                        &mut obs_seq,
                                        &mut lhs_state_cleaner,
                                    )
                            });
                            rhs_state.retain(|_, inner| {
                                CleanUp::Keep
                                    == inner.clean_up_to_rhs(
                                        cut,
                                        &mut obs_seq,
                                        &mut rhs_state_cleaner,
                                    )
                            });
                        }
                    }

                    if eos {
                        if cap.is_some() {
                            // End of stream: the observation sequence is final. Complete
                            // the beta side first so the alpha filter sees every beta,
                            // then convert still-parked alpha satisfactions (mirrors
                            // until_finite's flush_parked EOS block) and run the
                            // frontier-based unpark backstop. This block runs BEFORE the
                            // capability downgrade below: the notificator's all-None EOS
                            // answer is the highest registered tp, and a downgrade to it
                            // would make these emissions panic in delayed().
                            let full_range = 0..highest_tp + 1;
                            for (_, beta) in rhs_state.iter_mut() {
                                let _ =
                                    beta.update_time_rhs(&mut obs_seq, full_range.clone());
                            }
                            for (key, alpha) in lhs_state.iter_mut() {
                                let vals = alpha.update_time_lhs(
                                    &mut obs_seq,
                                    full_range.clone(),
                                    beta_frontier,
                                );
                                if vals.is_empty() {
                                    continue;
                                }
                                let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                                let join_res =
                                    if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                        beta.anti_join_wrapper(vals)
                                    } else {
                                        vals
                                    };
                                transmission_ranges_to_result(key.clone(), join_res, &mut results);
                            }
                            anti_join_result(
                                &mut lhs_state,
                                &mut rhs_state,
                                beta_frontier,
                                &lhs_key_indices,
                                &mut results,
                            );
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

                    // Forward-only downgrade: under partially resolved timestamp ties
                    // the first-carrier lookup inside safe_cut_off can move backwards
                    // between activations even though the notificator's frontier is
                    // monotone; downgrading backwards panics in timely. Skipping a
                    // downgrade is always safe (same guard as until_finite/until_agg).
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

fn anti_join_result(
    lhs_state: &mut MergedConnectiveAlpha,
    rhs_state: &mut MergedConnectiveBeta,
    beta_frontier: BetaFrontierInfo,
    keys_indices: &Vec<usize>,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    for (alpha_key, anti_sats_alpha) in lhs_state.iter_mut() {
        let vals = anti_sats_alpha.unpark_stashed_lhs(beta_frontier);
        if vals.is_empty() {
            continue;
        }

        let beta_key = split_keys(alpha_key.clone(), keys_indices).0;
        let join_res = if let Some(anti_sats_beta) = rhs_state.get_mut(&beta_key) {
            anti_sats_beta.anti_join_wrapper(vals)
        } else {
            vals
        };

        if join_res.is_empty() {
            continue;
        }
        transmission_ranges_to_result(alpha_key.clone(), join_res, results);
    }
}
