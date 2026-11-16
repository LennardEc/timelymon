//! Merged temporal-connective JOIN (fused `lhs AND rhs` where each side is a
//! plain subformula, ONCE, or EVENTUALLY): both sides' satisfaction sets are
//! held as compact interval sequences and probed in place; nothing is
//! re-exchanged between the fused operators.
//!
//! Progress story (capability discipline):
//! - ONE retained capability per operator. Every downgrade bound comes from
//!   NotificatorWithMemory over ALL THREE input frontiers (time + both data
//!   inputs), pulled back through SafeCleanUp (safe_cut_off with the MAX
//!   future reach of the two sides), and is applied FORWARD-ONLY.
//! - Infinite FUTURE sides admit no mid-stream bound (a later beta can
//!   satisfy any earlier position; a fresh key emits from tp 0): SafeCleanUp
//!   returns None and the capability stays pinned until EOS, mirroring
//!   eventually_infinite. The planner should not route EVENTUALLY[a,*) sides
//!   here (ONCE[0,*) is fine: its bound is the plain frontier).
//! - The operator itself parks nothing: `results` is fully drained before the
//!   downgrade in the same activation and the shared sequences emit eagerly
//!   when ts knowledge completes, so no parked-min clamp is needed (contrast
//!   the temporal aggregations' `AggregationTable::lowest_pending`).
//! - GC: the two sides are MIN-COUPLED (joint_clean_up_cut) because each
//!   side's stored intervals are probed by the OTHER side's emissions; a side
//!   with no safe bound (infinite future) vetoes GC of both, like
//!   eventually_infinite which runs without GC. The cut is each side's
//!   frontier-derived bound (StateCleaner::safe_bound), and an advance of it
//!   visits only the due keys (rel_due): every key is filed under its earliest
//!   stored point. The adaptive trigger this replaces never fired here: its
//!   range statistics took every new key for a change to one range.
//! - EOS: a full-range update_time converts still-parked satisfactions on
//!   both sides, cross-probes and emits BEFORE the capability is dropped and
//!   BEFORE any downgrade (the notificator's all-None EOS answer is the
//!   highest registered tp); GC is skipped on the EOS activation so parked
//!   state survives to the flush.
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::progress::frontiers::{Frontiers, InputSet};
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::{
    advanced_cut, joint_clean_up_cut, kept_window, stored_sooner, SafeCleanUp, SideDue,
};
use crate::operators::merged_operators::types::{StateCleaner, TemporalSatisfactionSequence};
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::relational::rel_due::Visit;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_functions::{
    is_lazy_once_0inf_join_side, join_constructor_connective, operator_typ_to_state_cleaner,
    unfold_operator_typ, unfold_operator_typ_nested, MergedConnectiveNestedStash,
    MergedConnectiveStash,
};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::operators::relational::relational_operators::{
    common_bound_variables, join_matching_tuples, JoinWithSide,
};
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::output::OutputStage;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use std::cmp::max;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::{Antichain, Timestamp};

pub trait MergedJoinOperator<'scope, T: Timestamp> {
    fn merged_join_operator(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn merged_join_operator_eq_attrs(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

impl<'scope> MergedJoinOperator<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn merged_join_operator(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let (new_attrs, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut obs_seq = ObservationSequence::init();
        let mut results = OutputStage::with_capacity(8);

        let (mut lhs_state, lhs_interval, _, lhs_relevant_range) =
            unfold_operator_typ_nested(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, _, rhs_relevant_range) =
            unfold_operator_typ_nested(rhs_operator.clone());
        // Fused time-sweep fix: a ONCE[0,*) side has NO timestamp constraint
        // (coverage = [lowest_beta, inf)), so it needs neither the
        // per-time-message state sweep (O(#keys) per tp — the Nokia
        // 'select AND ONCE[0,*) insert' superlinear regression) nor a stored
        // coverage-highest: it gets the lazy probe/emission impl and its
        // sweep is gated off below. All other classes keep the eager impls
        // and their sweeps (bounded windows genuinely repair OOO timestamps).
        // Constructor routing and sweep gate use the SAME predicate.
        let lhs_constructor = join_constructor_connective(lhs_operator.clone(), &rhs_operator);
        let rhs_constructor = join_constructor_connective(rhs_operator.clone(), &lhs_operator);
        let lhs_sweeps = !is_lazy_once_0inf_join_side(&lhs_operator, &rhs_operator);
        let rhs_sweeps = !is_lazy_once_0inf_join_side(&rhs_operator, &lhs_operator);

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());
        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Merged Join",
            move |capability, _| {
                let mut cap = Some(capability);
                let top_chain = Antichain::from_elem(Top);
                let mut notificator = NotificatorWithMemory::init();
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();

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
                                .filter(|_| lhs_sweeps)
                        {
                            lhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let (old_min, _, old_n) = alpha.get_min_max_len();
                                    let vals =
                                        alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    let (new_min, _, new_n) = alpha.get_min_max_len();
                                    if stored_sooner(old_min, old_n, new_min, new_n) {
                                        lhs_due.touch(key, new_min);
                                    }

                                    join_with_ohs(
                                        key,
                                        non_key,
                                        vals,
                                        lhs_key_indices.clone(),
                                        Lhs,
                                        &mut rhs_state,
                                    )
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        results.push_transmission(tup, val);
                                    });
                                });
                            });
                        }

                        if let Some(relevant_range) =
                            rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp)
                                .filter(|_| rhs_sweeps)
                        {
                            rhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let (old_min, _, old_n) = alpha.get_min_max_len();
                                    let vals =
                                        alpha.update_time(&mut obs_seq, relevant_range.clone());
                                    let (new_min, _, new_n) = alpha.get_min_max_len();
                                    if stored_sooner(old_min, old_n, new_min, new_n) {
                                        rhs_due.touch(key, new_min);
                                    }

                                    join_with_ohs(
                                        key,
                                        non_key,
                                        vals,
                                        lhs_key_indices.clone(),
                                        Rhs,
                                        &mut lhs_state,
                                    )
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        results.push_transmission(tup, val);
                                    });
                                });
                            });
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                            let new_key = !lhs_state.contains_key(&key);
                            if new_key {
                                lhs_state.insert(
                                    key.clone(),
                                    HashMap::from_iter([(
                                        non_key.clone(),
                                        lhs_constructor(lhs_interval),
                                    )]),
                                );
                            } else {
                                let inner = lhs_state.get_mut(&key).unwrap();
                                if !inner.contains_key(&non_key) {
                                    inner.insert(non_key.clone(), lhs_constructor(lhs_interval));
                                }
                            }

                            let pseq = lhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = pseq.get_min_max_len();

                            let vals = pseq.insert_into(sats, &mut obs_seq);
                            join_with_ohs(
                                &key,
                                &non_key,
                                vals,
                                lhs_key_indices.clone(),
                                Lhs,
                                &mut rhs_state,
                            )
                            .into_iter()
                            .for_each(|(tup, val)| {
                                results.push_transmission(tup, val);
                            });

                            let (new_min, _, new_n) = pseq.get_min_max_len();
                            if new_key {
                                lhs_due.file(|| key, (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                lhs_due.touch(&key, new_min);
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                            let new_key = !rhs_state.contains_key(&key);
                            if new_key {
                                rhs_state.insert(
                                    key.clone(),
                                    HashMap::from_iter([(
                                        non_key.clone(),
                                        rhs_constructor(rhs_interval),
                                    )]),
                                );
                            } else {
                                let inner = rhs_state.get_mut(&key).unwrap();
                                if !inner.contains_key(&non_key) {
                                    inner.insert(non_key.clone(), rhs_constructor(rhs_interval));
                                }
                            }

                            let pseq = rhs_state.get_mut(&key).unwrap().get_mut(&non_key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = pseq.get_min_max_len();

                            let vals = pseq.insert_into(sats, &mut obs_seq);
                            join_with_ohs(
                                &key,
                                &non_key,
                                vals,
                                lhs_key_indices.clone(),
                                Rhs,
                                &mut lhs_state,
                            )
                            .into_iter()
                            .for_each(|(tup, val)| {
                                results.push_transmission(tup, val);
                            });

                            let (new_min, _, new_n) = pseq.get_min_max_len();
                            if new_key {
                                rhs_due.file(|| key, (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                rhs_due.touch(&key, new_min);
                            }
                        }
                    });

                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    let eos = [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow());

                    // Coupled GC: each side's stored satisfaction intervals are probed
                    // by the OPPOSITE side's emissions (join_with_ohs), whose floor is
                    // set by the co-side's future reach, not this side's own interval.
                    // Clean both sides to the MIN of the two per-side safe bounds,
                    // visiting only the keys due at it (see the module doc); if
                    // either side has no safe bound (infinite future side: any later
                    // beta can still satisfy any earlier position), clean neither —
                    // eventually_infinite runs without GC for the same reason. Skipped
                    // on the EOS activation so still-parked state survives to the
                    // flush below.
                    if !eos {
                        let lhs_opt = lhs_state_cleaner.safe_bound(&all, lhs_interval, &mut obs_seq);
                        let rhs_opt = rhs_state_cleaner.safe_bound(&all, rhs_interval, &mut obs_seq);
                        if let Some(cut) =
                            advanced_cut(&mut last_cut, joint_clean_up_cut(lhs_opt, rhs_opt))
                        {
                            due_view.set_scalar(cut + 1);
                            lhs_due.clean_with(&due_view, |key, _| {
                                visit_nested_key(
                                    &mut lhs_state,
                                    key,
                                    cut,
                                    &mut obs_seq,
                                    &mut lhs_state_cleaner,
                                )
                            });
                            rhs_due.clean_with(&due_view, |key, _| {
                                visit_nested_key(
                                    &mut rhs_state,
                                    key,
                                    cut,
                                    &mut obs_seq,
                                    &mut rhs_state_cleaner,
                                )
                            });
                        }
                    }

                    if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(|lowest_tp| capas.delayed(&TimePoint(lowest_tp)), |emit_cap, part| {
                            output.session(emit_cap).give_container(part)
                        });
                    } else {
                        results.clear();
                    }

                    if eos {
                        if cap.is_some() {
                            // End of stream: final knowledge — convert still-parked
                            // satisfactions on both sides with a full-range update (the
                            // shared sequences emit only NEW satisfactions, so this is
                            // the trait-level analogue of until_finite's flush_parked)
                            // and cross-probe; the second flush sees the first side's
                            // conversions, covering new-new pairs. Runs BEFORE the
                            // downgrade below: the notificator's all-None EOS answer is
                            // the highest registered tp and would strand these
                            // emissions below the capability.
                            let full_range = 0..highest_tp + 1;
                            lhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let vals =
                                        alpha.update_time(&mut obs_seq, full_range.clone());
                                    join_with_ohs(
                                        key,
                                        non_key,
                                        vals,
                                        lhs_key_indices.clone(),
                                        Lhs,
                                        &mut rhs_state,
                                    )
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        results.push_transmission(tup, val);
                                    });
                                });
                            });
                            rhs_state.iter_mut().for_each(|(key, alphas)| {
                                alphas.iter_mut().for_each(|(non_key, alpha)| {
                                    let vals =
                                        alpha.update_time(&mut obs_seq, full_range.clone());
                                    join_with_ohs(
                                        key,
                                        non_key,
                                        vals,
                                        lhs_key_indices.clone(),
                                        Rhs,
                                        &mut lhs_state,
                                    )
                                    .into_iter()
                                    .for_each(|(tup, val)| {
                                        results.push_transmission(tup, val);
                                    });
                                });
                            });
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

                    // Forward-only downgrade (same guard as until_finite/until_agg):
                    // safe_cut_off's first-carrier lookup can move backwards under
                    // partially resolved timestamp ties even though the notificator is
                    // monotone; a backwards downgrade panics in timely.
                    if let Some(tp) = notificator.highest_tp(all.prefix(TopRule::Block)) {
                        if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                            if let Some(capability) = cap.as_mut() {
                                crate::types::advance_held_tp(capability, tp);
                            }
                        }
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn merged_join_operator_eq_attrs(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        lhs_operator: OperatorTyp,
        rhs_operator: OperatorTyp,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut obs_seq = ObservationSequence::init();
        let mut results = OutputStage::with_capacity(8);

        let (mut lhs_state, lhs_interval, _, lhs_relevant_range) =
            unfold_operator_typ(lhs_operator.clone());
        let (mut rhs_state, rhs_interval, _, rhs_relevant_range) =
            unfold_operator_typ(rhs_operator.clone());
        // Fused time-sweep fix — see the non-eq variant: lazy ONCE[0,*)
        // routing plus sweep gate, driven by the same predicate.
        let lhs_constructor = join_constructor_connective(lhs_operator.clone(), &rhs_operator);
        let rhs_constructor = join_constructor_connective(rhs_operator.clone(), &lhs_operator);
        let lhs_sweeps = !is_lazy_once_0inf_join_side(&lhs_operator, &rhs_operator);
        let rhs_sweeps = !is_lazy_once_0inf_join_side(&rhs_operator, &lhs_operator);

        let mut safe_clean_up = SafeCleanUp::init(lhs_operator.clone(), rhs_operator.clone());

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Merged Join Eq Attributes",
            move |capability, _| {
                let mut cap = Some(capability);
                let top_chain = Antichain::from_elem(Top);
                let mut notificator = NotificatorWithMemory::init();
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();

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
                                .filter(|_| lhs_sweeps)
                        {
                            lhs_state.iter_mut().for_each(|(key, alpha)| {
                                let (old_min, _, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, _, new_n) = alpha.get_min_max_len();
                                if stored_sooner(old_min, old_n, new_min, new_n) {
                                    lhs_due.touch(key, new_min);
                                }

                                let val = join_with_ohs_eq(key, vals, &mut rhs_state);
                                for (k, v) in val {
                                    results.push_transmission(k, v);
                                }
                            });
                        }

                        if let Some(relevant_range) =
                            rhs_relevant_range(ts, rhs_interval, &mut obs_seq, tp)
                                .filter(|_| rhs_sweeps)
                        {
                            rhs_state.iter_mut().for_each(|(key, alpha)| {
                                let (old_min, _, old_n) = alpha.get_min_max_len();
                                let vals = alpha.update_time(&mut obs_seq, relevant_range.clone());
                                let (new_min, _, new_n) = alpha.get_min_max_len();
                                if stored_sooner(old_min, old_n, new_min, new_n) {
                                    rhs_due.touch(key, new_min);
                                }

                                let val = join_with_ohs_eq(key, vals, &mut lhs_state);
                                for (k, v) in val {
                                    results.push_transmission(k, v);
                                }
                            });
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

                            let pseq = lhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = pseq.get_min_max_len();

                            let val = join_with_ohs_eq(
                                &key,
                                pseq.insert_into(sats, &mut obs_seq),
                                &mut rhs_state,
                            );
                            for (k, v) in val {
                                results.push_transmission(k, v);
                            }

                            let (new_min, _, new_n) = pseq.get_min_max_len();
                            if new_key {
                                lhs_due.file(|| key, (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                lhs_due.touch(&key, new_min);
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.register_time_point(time.time().unwrap());
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !rhs_state.contains_key(&key);
                            if new_key {
                                rhs_state.insert(key.clone(), rhs_constructor(rhs_interval));
                            }

                            let pseq = rhs_state.get_mut(&key).unwrap();
                            pseq.setting_max_tp(max(highest_tp, get_last_elem(&sats)));
                            let (old_min, _, old_n) = pseq.get_min_max_len();

                            let val = join_with_ohs_eq(
                                &key,
                                pseq.insert_into(sats, &mut obs_seq),
                                &mut lhs_state,
                            );
                            for (k, v) in val {
                                results.push_transmission(k, v);
                            }

                            let (new_min, _, new_n) = pseq.get_min_max_len();
                            if new_key {
                                rhs_due.file(|| key, (new_n > 0).then_some(new_min));
                            } else if stored_sooner(old_min, old_n, new_min, new_n) {
                                rhs_due.touch(&key, new_min);
                            }
                        }
                    });

                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    let eos = [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow());

                    // Coupled GC — see the non-eq variant for the rationale (cross-side
                    // probing sets each side's retention floor; an infinite future side
                    // vetoes GC of both). Skipped at EOS so parked state survives to
                    // the flush.
                    if !eos {
                        let lhs_opt = lhs_state_cleaner.safe_bound(&all, lhs_interval, &mut obs_seq);
                        let rhs_opt = rhs_state_cleaner.safe_bound(&all, rhs_interval, &mut obs_seq);
                        if let Some(cut) =
                            advanced_cut(&mut last_cut, joint_clean_up_cut(lhs_opt, rhs_opt))
                        {
                            due_view.set_scalar(cut + 1);
                            lhs_due.clean(&due_view, &mut lhs_state, |seq, _| {
                                visit_seq(seq, cut, &mut obs_seq, &mut lhs_state_cleaner)
                            });
                            rhs_due.clean(&due_view, &mut rhs_state, |seq, _| {
                                visit_seq(seq, cut, &mut obs_seq, &mut rhs_state_cleaner)
                            });
                        }
                    }

                    if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(|lowest_tp| capas.delayed(&TimePoint(lowest_tp)), |emit_cap, part| {
                            output.session(emit_cap).give_container(part)
                        });
                    } else {
                        results.clear();
                    }

                    if eos {
                        if cap.is_some() {
                            // End of stream flush — see the non-eq variant. Runs BEFORE
                            // the downgrade below.
                            let full_range = 0..highest_tp + 1;
                            lhs_state.iter_mut().for_each(|(key, alpha)| {
                                let vals = alpha.update_time(&mut obs_seq, full_range.clone());
                                let val = join_with_ohs_eq(key, vals, &mut rhs_state);
                                for (k, v) in val {
                                    results.push_transmission(k, v);
                                }
                            });
                            rhs_state.iter_mut().for_each(|(key, alpha)| {
                                let vals = alpha.update_time(&mut obs_seq, full_range.clone());
                                let val = join_with_ohs_eq(key, vals, &mut lhs_state);
                                for (k, v) in val {
                                    results.push_transmission(k, v);
                                }
                            });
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

                    // Forward-only downgrade — see the non-eq variant.
                    if let Some(tp) = notificator.highest_tp(all.prefix(TopRule::Block)) {
                        if let Some(tp) = safe_clean_up.safe_clean_up(tp, &mut obs_seq) {
                            if let Some(capability) = cap.as_mut() {
                                crate::types::advance_held_tp(capability, tp);
                            }
                        }
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }
}

fn join_with_ohs(
    key: &Vec<Constant>,
    non_key: &Vec<Constant>,
    ranges: Vec<TransmissionRange>,
    key_indices: Vec<usize>,
    join_with: JoinWithSide,
    stash: &mut MergedConnectiveNestedStash,
) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if ranges.is_empty() || !stash.contains_key(key) {
        return vec![];
    }
    let inner_stash = stash.get_mut(key).unwrap();

    inner_stash
        .into_iter()
        .flat_map(|(ohs_non_key, sats_seq)| {
            let sub_res = sats_seq.join_wrapper(&ranges);
            if sub_res.is_empty() {
                None
            } else {
                let (v1, v2) = if join_with == Lhs {
                    (non_key, ohs_non_key)
                } else {
                    (ohs_non_key, non_key)
                };
                let key = join_matching_tuples(&key, v1, &key_indices, v2);
                Some((key, sub_res))
            }
        })
        .collect()
}

fn join_with_ohs_eq(
    key: &Vec<Constant>,
    ranges: Vec<TransmissionRange>,
    stash: &mut MergedConnectiveStash,
) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if ranges.is_empty() || !stash.contains_key(key) {
        return vec![];
    }

    let sats_seq = stash.get_mut(key).unwrap();
    let sub_res = sats_seq.join_wrapper(&ranges);
    if sub_res.is_empty() {
        vec![]
    } else {
        vec![(key.clone(), sub_res)]
    }
}

/// A due visit to one sequence: the side's clean-up rule at `cut`, whether the
/// visit freed anything, and the window to refile its key under (its earliest
/// stored point, see kept_window).
fn visit_seq(
    seq: &mut Box<dyn TemporalSatisfactionSequence>,
    cut: usize,
    obs_seq: &mut ObservationSequence,
    cleaner: &mut StateCleaner,
) -> (CleanUp, bool, Option<DueWindow>) {
    let before = seq.get_min_max_len().2;
    let verdict = seq.cleaning_up(cut, obs_seq, cleaner);
    let (first, _, after) = seq.get_min_max_len();
    (verdict, after < before, Some(kept_window((after > 0).then_some(first), cut)))
}

/// A due visit to one key of the join: every sequence under the key is
/// visited, the ones the clean-up rule lets go are dropped, and the key goes
/// once none is left; otherwise it is filed again under the earliest point the
/// others still store.
fn visit_nested_key(
    state: &mut MergedConnectiveNestedStash,
    key: &Valuation,
    cut: usize,
    obs_seq: &mut ObservationSequence,
    cleaner: &mut StateCleaner,
) -> Visit {
    let Some(inner) = state.get_mut(key) else {
        return Visit::Missing;
    };
    let (mut freed, mut first) = (false, None::<usize>);
    inner.retain(|_, seq| {
        let before = seq.get_min_max_len().2;
        let keep = seq.cleaning_up(cut, obs_seq, cleaner) == CleanUp::Keep;
        let (seq_first, _, after) = seq.get_min_max_len();
        freed |= after < before || !keep;
        if keep && after > 0 {
            first = Some(first.map_or(seq_first, |f| f.min(seq_first)));
        }
        keep
    });
    if inner.is_empty() {
        state.remove(key);
        return Visit::Removed;
    }
    Visit::Kept { freed, window: Some(kept_window(first, cut)) }
}
