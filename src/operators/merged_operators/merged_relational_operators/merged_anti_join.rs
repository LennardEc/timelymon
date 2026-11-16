//! Merged temporal-connective ANTI-JOIN (fused `lhs AND NOT rhs`): alpha state
//! is keyed by the full lhs tuple, beta state by the projected common key;
//! alpha emissions are filtered through the beta side and PARKED against the
//! rhs FINALITY frontier (see beta_finality_frontier), unparking as it
//! advances and at EOS.
//!
//! Progress story (capability discipline):
//! - ONE retained capability; downgrades bounded by NotificatorWithMemory
//!   over ALL THREE frontiers -> SafeCleanUp (max future reach), applied
//!   FORWARD-ONLY.
//! - Parked alphas always sit at/above the rhs FINALITY frontier (Bug 7 fix:
//!   the parking bound is the rhs side's decidability bound, not its raw tp
//!   frontier; for a future rhs, absence at tp i is decidable only once both
//!   the rhs and ts inputs have passed the whole window [ts(i)+a, ts(i)+b],
//!   via safe_cut_off, while past/base rhs sides keep the raw frontier).
//!   Everything below the bound is released at insert/unpark, which precede
//!   the downgrade in the same activation, and the capability bound (max
//!   future reach over BOTH sides) is always <= the rhs finality bound, so
//!   parked state can never be stranded below the capability; no parked-min
//!   clamp is needed. The EOS flush runs BEFORE the downgrade block because
//!   the notificator's all-None EOS answer is the highest registered tp.
//! - Infinite FUTURE sides pin the capability until EOS (SafeCleanUp None),
//!   mirroring eventually_infinite; the planner should not route
//!   EVENTUALLY[a,*) sides here.
//! - GC (R9 fix): the cleanup basis includes the TIME frontier (a lagging ts
//!   stream must hold back cleanup), and both sides are cleaned to the MIN of
//!   the per-side safe bounds — the old `lhs_tp >= rhs_tp` gate cleaned
//!   nothing under skew, so e.g. a future-lhs anti-join never GC'd at all.
//!   The bound is each side's frontier-derived one (StateCleaner::safe_bound),
//!   and an advance of the cut visits only the due keys (rel_due): every key
//!   is filed under its earliest stored point, as in the merged join. The
//!   adaptive trigger this replaces never fired: its range statistics took
//!   every new key for a change to one range, so both stores kept every key
//!   they ever saw, and each timestamp's sweep walked all of them.
//! - EOS: the beta side is completed first (full-range update), then
//!   still-parked alpha satisfactions are converted, filtered, unparked and
//!   emitted before the capability drops; GC is skipped on the EOS
//!   activation.
use crate::types::FrontierScalar;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::progress::frontiers::{Frontiers, InputSet};
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
    AllElapsed, ElapsedUpTo, NoneElapsed,
};
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::{
    advanced_cut, joint_clean_up_cut, kept_window, stored_sooner, SafeCleanUp, SideDue,
};
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{
    operator_typ_to_state_cleaner, unfold_anti_join_alpha, unfold_anti_join_beta,
    MergedConnectiveAlpha, MergedConnectiveBeta,
};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::{
    beta_frontier_to_info, common_bound_variables,
};
use crate::progress::output::OutputStage;
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{get_last_elem, OperatorOptions, TDataTime};
use std::cmp::max;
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
        let (_, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut obs_seq = ObservationSequence::init();
        let mut results = OutputStage::with_capacity(8);

        let (mut lhs_state, lhs_interval, lhs_constructor, lhs_relevant_range) =
            unfold_anti_join_alpha(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, rhs_constructor, rhs_relevant_range) =
            unfold_anti_join_beta(rhs_operator.clone());

        // Bug 7: a FUTURE rhs certifies absence at tp i only at window
        // closure, not at its raw tp frontier (see beta_finality_frontier).
        let rhs_is_future = matches!(&rhs_operator, OperatorTyp::FutureOp(_));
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
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();

                let mut beta_frontier = NoneElapsed;

                let mut highest_tp = 0usize;
                let mut lhs_state_cleaner =
                    operator_typ_to_state_cleaner(lhs_operator, options.clone());
                let mut rhs_state_cleaner = operator_typ_to_state_cleaner(rhs_operator, options);
                let cleans = !lhs_interval.is_infinite() && !rhs_interval.is_infinite();
                let mut lhs_due = SideDue::new(cleans);
                let mut rhs_due = SideDue::new(cleans);
                let mut last_cut: Option<usize> = None;
                let mut due_view = SettledView::new();

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // Parking bound for this activation's inserts: the
                    // PERSISTED rhs finality frontier (last activation's
                    // bound; monotone). Anything parked against this stale
                    // bound is unparked further down in the SAME activation,
                    // after the finality frontier is recomputed, and before
                    // the flush, so emitted batches are unchanged.
                    let tmp_beta_frontier = beta_frontier;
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
                                let (old_min, _, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time_lhs(
                                    &mut obs_seq,
                                    relevant_range.clone(),
                                    tmp_beta_frontier,
                                );
                                let (new_min, _, new_n) = alpha.get_min_max_len();
                                if stored_sooner(old_min, old_n, new_min, new_n) {
                                    lhs_due.touch(key, new_min);
                                }

                                if vals.is_empty() {
                                    continue;
                                }

                                let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                                let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                    beta.anti_join_wrapper(vals)
                                } else {
                                    vals
                                };

                                results.push_transmission(key.clone(), join_res);
                            }
                        }

                        if let Some(relevant_range) =
                            rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp)
                        {
                            for (key, beta) in rhs_state.iter_mut() {
                                let (old_min, _, old_n) = beta.get_min_max_len();
                                let _ = beta.update_time_rhs(&mut obs_seq, relevant_range.clone());
                                let (new_min, _, new_n) = beta.get_min_max_len();
                                if stored_sooner(old_min, old_n, new_min, new_n) {
                                    rhs_due.touch(key, new_min);
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !lhs_state.contains_key(&key);
                            if new_key {
                                lhs_state.insert(key.clone(), lhs_constructor(lhs_interval));
                            }

                            let alpha = lhs_state.get_mut(&key).unwrap();
                            alpha.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = alpha.get_min_max_len();
                            let vals = alpha.insert_into_lhs(sats, &mut obs_seq, tmp_beta_frontier);
                            let (new_min, _, new_n) = alpha.get_min_max_len();
                            if new_key {
                                lhs_due.file(|| key.clone(), (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                lhs_due.touch(&key, new_min);
                            }

                            if vals.is_empty() {
                                continue;
                            }

                            let beta_key = split_keys(key.clone(), &lhs_key_indices).0;
                            let join_res = if let Some(beta) = rhs_state.get_mut(&beta_key) {
                                beta.anti_join_wrapper(vals)
                            } else {
                                vals
                            };

                            results.push_transmission(key.clone(), join_res);
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            // Key the rhs stash by the shared variables in canonical
                            // (LHS) order, matching the alpha-side lookup key
                            // split_keys(key,&lhs_key_indices). The rhs tuple arrives in
                            // rhs-native order, so without this projection a swapped-order
                            // NOT side (e.g. B(x1,x0)) is stashed under a key the alpha
                            // lookup never forms and the negation silently misses.
                            let beta_key = split_keys(key.clone(), &rhs_key_indices).0;
                            let new_key = !rhs_state.contains_key(&beta_key);
                            if new_key {
                                rhs_state.insert(beta_key.clone(), rhs_constructor(rhs_interval));
                            }

                            let beta = rhs_state.get_mut(&beta_key).unwrap();
                            beta.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = beta.get_min_max_len();
                            let _ = beta.insert_beta_rhs(sats, &mut obs_seq);
                            let (new_min, _, new_n) = beta.get_min_max_len();
                            if new_key {
                                rhs_due.file(|| beta_key, (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                rhs_due.touch(&beta_key, new_min);
                            }
                        }
                    });

                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    let eos = [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow());

                    // Bug 7 fix: advance the parking frontier to the rhs
                    // side's DECIDABILITY bound, not its raw tp frontier.
                    // For a future rhs (EVENTUALLY[a,b]) absence at tp i is
                    // final only once BOTH the rhs and ts inputs have passed
                    // the whole window [ts(i)+a, ts(i)+b]; the raw frontier
                    // passing i merely says A@<=i arrived while the witness
                    // A@j (j > i) may still be in flight, so unparking there
                    // claimed absence even in-order. Past/base rhs sides keep
                    // the raw-frontier bound (their windows lie in the past).
                    // The unpark runs UNCONDITIONALLY: inserts above parked
                    // against the previous activation's bound and must be
                    // released under the fresh one even when the raw frontier
                    // did not move. Skipped at EOS: the flush below completes
                    // the beta side FIRST and then unparks with full
                    // knowledge (the old frontier-triggered unpark fired at
                    // the EOS activation against a possibly incomplete beta
                    // side).
                    if !eos {
                        beta_frontier = advance_beta_frontier(
                            beta_frontier,
                            beta_finality_frontier(
                                rhs_is_future,
                                rhs_interval,
                                rhs_frontier.frontier().scalar(),
                                time_frontier.frontier().scalar(),
                                highest_tp,
                                &mut obs_seq,
                            ),
                        );
                        anti_join_result(
                            &mut lhs_state,
                            &mut rhs_state,
                            &mut lhs_due,
                            beta_frontier,
                            &lhs_key_indices,
                            &mut results,
                        );
                    }

                    if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(|lowest_tp| capas.delayed(&TimePoint(lowest_tp)), |emit_cap, part| {
                            output.session(emit_cap).give_container(part)
                        });
                    } else {
                        results.clear();
                    }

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
                        let lhs_opt = lhs_state_cleaner.safe_bound(&all, lhs_interval, &mut obs_seq);
                        let rhs_opt = rhs_state_cleaner.safe_bound(&all, rhs_interval, &mut obs_seq);
                        // Parked-alpha safety: the beta side must keep
                        // coverage for every tp that can still be parked
                        // (anything above the finality frontier), so the
                        // joint cut is capped strictly below the parking
                        // floor; with nothing certified final yet nothing
                        // may be dropped. For past/base rhs sides the cap
                        // is a no-op (the joint cut is already at most
                        // min-frontier - 1, below the raw rhs frontier).
                        let parked_safe_cut = joint_clean_up_cut(lhs_opt, rhs_opt)
                            .and_then(|cut| match beta_frontier {
                                AllElapsed => Some(cut),
                                // merged operators are not yet set-aware (ledger
                                // section A); they never construct this variant
                                BetaFrontierInfo::Elapsed(_) => Some(cut),
                                ElapsedUpTo(k) => Some(cut.min(k)),
                                NoneElapsed => None,
                            });
                        // Only the keys due at the cut are visited, with the
                        // sides' clean-up rules; a key goes when its rule lets it.
                        if let Some(cut) = advanced_cut(&mut last_cut, parked_safe_cut) {
                            due_view.set_scalar(cut + 1);
                            lhs_due.clean(&due_view, &mut lhs_state, |alpha, _| {
                                let before = alpha.get_min_max_len().2;
                                let verdict =
                                    alpha.clean_up_to_lhs(cut, &mut obs_seq, &mut lhs_state_cleaner);
                                let (first, _, after) = alpha.get_min_max_len();
                                (verdict, after < before, Some(kept_window((after > 0).then_some(first), cut)))
                            });
                            rhs_due.clean(&due_view, &mut rhs_state, |beta, _| {
                                let before = beta.get_min_max_len().2;
                                let verdict =
                                    beta.clean_up_to_rhs(cut, &mut obs_seq, &mut rhs_state_cleaner);
                                let (first, _, after) = beta.get_min_max_len();
                                (verdict, after < before, Some(kept_window((after > 0).then_some(first), cut)))
                            });
                        }
                    }

                    if eos {
                        if cap.is_some() {
                            // Final knowledge: every parked alpha is decidable
                            // now, since no further witness can ever arrive.
                            beta_frontier = AllElapsed;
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
                                results.push_transmission(key.clone(), join_res);
                            }
                            anti_join_result(
                                &mut lhs_state,
                                &mut rhs_state,
                                &mut lhs_due,
                                beta_frontier,
                                &lhs_key_indices,
                                &mut results,
                            );
                            if let Some(capas) = cap.as_mut() {
                                results.flush_scalar(|lowest_tp| capas.delayed(&TimePoint(lowest_tp)), |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            } else {
                                results.clear();
                            }
                        }
                        cap = None;
                    }

                    // Forward-only downgrade: under partially resolved timestamp ties
                    // the first-carrier lookup inside safe_cut_off can move backwards
                    // between activations even though the notificator's frontier is
                    // monotone; downgrading backwards panics in timely. Skipping a
                    // downgrade is always safe (same guard as until_finite/until_agg).
                    if let Some(tp) = notificator.highest_tp(all.prefix(TopRule::Block)) {
                        if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                            // Parked-floor clamp (Bug 8): every future unpark
                            // emits at a tp strictly above the current finality
                            // frontier, but SafeCleanUp's bound is computed
                            // from this worker's (sharded, possibly lagging)
                            // obs_seq and can outrun it. A cap past the floor
                            // makes a later unpark panic in delayed(), and the
                            // dead worker wedges the remaining workers into a
                            // permanent hang. Clamp the target to the floor;
                            // held-back progress is released at the EOS flush.
                            let tp = match beta_frontier {
                                AllElapsed => Some(tp),
                                // see above: not yet set-aware
                                BetaFrontierInfo::Elapsed(_) => Some(tp),
                                ElapsedUpTo(k) => Some(tp.min(k + 1)),
                                NoneElapsed => None,
                            };
                            if let (Some(tp), Some(capability)) = (tp, cap.as_mut()) {
                                crate::types::advance_held_tp(capability, tp);
                            }
                        }
                    }
                }
            },
        );

        (lhs_attrs.clone(), output_stream)
    }
}

/// Unparks the alphas the beta frontier has passed and filters them through
/// the beta side. A key whose released alphas now are its earliest stored ones
/// has its due window lowered.
fn anti_join_result(
    lhs_state: &mut MergedConnectiveAlpha,
    rhs_state: &mut MergedConnectiveBeta,
    lhs_due: &mut SideDue,
    beta_frontier: BetaFrontierInfo,
    keys_indices: &Vec<usize>,
    results: &mut OutputStage,
) {
    for (alpha_key, anti_sats_alpha) in lhs_state.iter_mut() {
        let (old_min, _, old_n) = anti_sats_alpha.get_min_max_len();
        let vals = anti_sats_alpha.unpark_stashed_lhs(beta_frontier);
        let (new_min, _, new_n) = anti_sats_alpha.get_min_max_len();
        if stored_sooner(old_min, old_n, new_min, new_n) {
            lhs_due.touch(alpha_key, new_min);
        }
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
        results.push_transmission(alpha_key.clone(), join_res);
    }
}

/// Monotone join of parking frontiers: the persisted bound never retreats,
/// even when the finality computation is transiently conservative (e.g. the
/// frontier timepoint's timestamp is not yet resolved under partial ties).
fn advance_beta_frontier<'a>(prev: BetaFrontierInfo<'a>, new: BetaFrontierInfo<'a>) -> BetaFrontierInfo<'a> {
    match (prev, new) {
        (AllElapsed, _) | (_, AllElapsed) => AllElapsed,
        // not yet set-aware (ledger section A): keep the newer of the two
        (BetaFrontierInfo::Elapsed(_), other) => other,
        (_, BetaFrontierInfo::Elapsed(s)) => BetaFrontierInfo::Elapsed(s),
        (ElapsedUpTo(a), ElapsedUpTo(b)) => ElapsedUpTo(max(a, b)),
        (ElapsedUpTo(a), NoneElapsed) => ElapsedUpTo(a),
        (NoneElapsed, other) => other,
    }
}

/// Decidability (finality) frontier of the rhs side: the parking bound for
/// the anti-join's alpha emissions.
///
/// PAST/BASE rhs: absence at tp i is decidable once the raw rhs tp frontier
/// passes i (the rhs window lies at or below i), so this is the plain
/// frontier mapping, byte-identical to the pre-fix behavior for ONCE legs.
///
/// FUTURE rhs (EVENTUALLY[a,b], finite): absence at tp i is decidable only
/// once no witness with ts in [ts(i)+a, ts(i)+b] can still arrive, i.e. both
/// the rhs input and the ts input have passed a timepoint whose timestamp
/// exceeds ts(i)+b. In the unfused pipeline this is exactly the standalone
/// EVENTUALLY operator's output frontier (its capability is held back by
/// safe_cut_off); the fused operator fed the RAW rhs input frontier into the
/// same parking machinery, claiming absence at i while the witness A@j
/// (j > i, in the window) was still in flight: Bug 7's in-order spurious
/// verdicts. Mid-stream this is never AllElapsed for future sides; the tail
/// windows are closed only by EOS knowledge (handled by the EOS flush).
fn beta_finality_frontier(
    rhs_is_future: bool,
    rhs_interval: TimeInterval,
    rhs_frontier: Option<TDataTime>,
    time_frontier: Option<TDataTime>,
    highest_tp: usize,
    obs_seq: &mut ObservationSequence,
) -> BetaFrontierInfo<'static> {
    if !rhs_is_future {
        return beta_frontier_to_info(rhs_frontier);
    }
    if rhs_interval.is_infinite() {
        // Not routable by the planner; absence would be EOS-only.
        return NoneElapsed;
    }
    // Timepoints strictly below this are fully delivered on both inputs; a
    // closed input (None / Top) contributes all registered timepoints.
    fn delivered_below(frontier: Option<TDataTime>, highest_tp: usize) -> usize {
        match frontier {
            Some(TimePoint(tp)) => tp,
            Some(crate::types::TDataTime::Interval(lo, _)) => lo,
            None | Some(Top) => highest_tp + 1,
        }
    }
    let delivered = delivered_below(rhs_frontier, highest_tp)
        .min(delivered_below(time_frontier, highest_tp));
    if delivered == 0 {
        return NoneElapsed;
    }
    // First timepoint whose window can still admit a witness at or after the
    // frontier timestamp; everything strictly below it is final.
    match safe_cut_off(delivered - 1, rhs_interval.get_raw_end(), obs_seq) {
        None | Some(0) => NoneElapsed,
        Some(cut) => ElapsedUpTo(cut - 1),
    }
}

#[cfg(test)]
mod merged_anti_join_finality_tests {
    use super::*;
    use crate::timeunits::TS;

    fn obs_identity(n: usize) -> ObservationSequence {
        let mut o = ObservationSequence::init();
        for i in 0..=n {
            o.insert(i, i);
        }
        o
    }

    // Bug 7 core: with rhs = EVENTUALLY[1,7] and both inputs delivered up to
    // tp 10 (identity timestamps), only tps whose whole window [ts+1, ts+7]
    // lies below the frontier timestamp are final: safe_cut_off(9, 7) = 2,
    // so the parking bound is ElapsedUpTo(1). The raw rhs frontier would
    // have (wrongly) certified ElapsedUpTo(9): absence claims at tps whose
    // witness may still arrive.
    #[test]
    fn future_rhs_finality_waits_for_window_closure() {
        let mut o = obs_identity(20);
        let f = beta_finality_frontier(
            true,
            TimeInterval::new(1, TS::FINITE(7)),
            Some(TimePoint(10)),
            Some(TimePoint(10)),
            20,
            &mut o,
        );
        assert!(matches!(f, ElapsedUpTo(1)), "got {:?}", f);
    }

    // Past/base rhs sides keep the raw-frontier bound (pre-fix behavior),
    // independent of the ts frontier.
    #[test]
    fn past_rhs_finality_is_the_raw_frontier() {
        let mut o = obs_identity(20);
        let f = beta_finality_frontier(
            false,
            TimeInterval::new(1, TS::FINITE(7)),
            Some(TimePoint(10)),
            Some(TimePoint(3)),
            20,
            &mut o,
        );
        assert!(matches!(f, ElapsedUpTo(9)), "got {:?}", f);
    }

    // A future rhs whose input closed early is still NOT AllElapsed
    // mid-stream: tail windows are only closed by EOS knowledge; the ts
    // frontier bounds the computation instead.
    #[test]
    fn closed_future_rhs_is_bounded_by_the_ts_frontier() {
        let mut o = obs_identity(20);
        let f = beta_finality_frontier(
            true,
            TimeInterval::new(1, TS::FINITE(7)),
            None,
            Some(TimePoint(10)),
            20,
            &mut o,
        );
        assert!(matches!(f, ElapsedUpTo(1)), "got {:?}", f);
    }

    // Unresolved frontier timestamp: defer (conservative), never guess.
    #[test]
    fn unresolved_frontier_ts_defers() {
        let mut o = obs_identity(5);
        let f = beta_finality_frontier(
            true,
            TimeInterval::new(1, TS::FINITE(7)),
            Some(TimePoint(10)),
            Some(TimePoint(10)),
            5,
            &mut o,
        );
        assert!(matches!(f, NoneElapsed), "got {:?}", f);
    }

    // The persisted parking bound never retreats, even when the finality
    // computation is transiently conservative.
    #[test]
    fn parking_frontier_is_monotone() {
        assert!(matches!(
            advance_beta_frontier(ElapsedUpTo(5), NoneElapsed),
            ElapsedUpTo(5)
        ));
        assert!(matches!(
            advance_beta_frontier(ElapsedUpTo(5), ElapsedUpTo(3)),
            ElapsedUpTo(5)
        ));
        assert!(matches!(
            advance_beta_frontier(NoneElapsed, ElapsedUpTo(3)),
            ElapsedUpTo(3)
        ));
        assert!(matches!(
            advance_beta_frontier(ElapsedUpTo(5), AllElapsed),
            AllElapsed
        ));
    }
}
