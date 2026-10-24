use crate::operators::quantifiers::dedup_store::{AmortisedWalk, DedupStore};
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Timestamp;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::future_temporal::until_due::{dedup_window, file_or_lower_alpha, file_or_lower_beta};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::aggregation::table::{AggregationTable, Erosion};
use crate::types::{OperatorOptions, Valuation, TDataTime, TransmissionRange, get_last_elem};
use crate::types::TDataTime::TimePoint;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::init_overlap_free_future_neg_until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::due_clean::{DueClean, DueStates, HistoryCut};
use crate::operators::due_windows::{DueWindows, OpenHistory};
use crate::operators::future_temporal::eventually_due::{file_or_lower, window_marks};
use crate::operators::future_temporal::future_shared_functionalities::{eventually_message_selector, release_cut_off, safe_cut_off, until_message_selector};
use crate::operators::skipped_sweep::check_skipped_sweep;
use crate::operators::start_rule::StartRule;
use crate::operators::temporal_shared_functions::step_selector;
use crate::core::high_water::{DataInputs, HighWater, TimeInput};
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::Run;
use crate::progress::frontiers::{Frontiers, InputSet, Port};
use crate::operators::framework::{
    Aggregate, AggregateWindow, DatedOrder, EndPath, Entitlement, Eos, EosGate, FromStart, RuleFloorProgress, SweepMode, TemporalOp, TimePath, Verdicts, VisitOrder,
    WalkRule,
};
use crate::operators::future_temporal::until_family::Until;
use crate::operators::future_temporal::eventually_family::Eventually;
use crate::operators::future_temporal::not_until_family::NotUntil;
use crate::progress::output::OutputStage;
use crate::progress::owed::{OwedSet, RuleFloor};
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::progress::time_message::TimeMessage;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::state::agenda::Stale;
use crate::state::store::{Entry, KeyedStore};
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

    #[cfg(test)]
    fn until_finite_legacy(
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

    fn until_agg_closure(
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

    #[cfg(test)]
    fn eventually_finite_legacy(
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

    fn eventually_agg_closure(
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

    fn neg_until_closure(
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
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key. A timestamp is filed
        // with the due windows after the sweep.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        // The due visit's conversions go out with the activation; at the end of
        // the stream the parked betas left are converted before the downgrade,
        // under the previous activation's owed set.
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::BeforeFlush, eos: EosGate::WhileHeld };
        let obs = ObservationSequence::new(options.lookup());

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let family = Until::new(interval, rhs_key, true);
                let due = family.due();
                let progress = RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff);
                let mut op = TemporalOp::new("until_finite", family, due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    /// The closure `until_finite` replaced, kept as its twin (`operators::twin`).
    #[cfg(test)]
    fn until_finite_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // The key of a right tuple: its columns at those positions, in their
        // order; a position past the tuple is left out.
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);

        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key.
        let sweeps = !options.tp_eq_ts();
        // Each key's state and, unless tp = ts, the agenda of the time path:
        // every key filed at its slot (`AgendaSlot::slot`, which every key
        // has). tp axis (anchor admission is anchor >= lower).
        let mut alphas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            KeyedStore::new(sweeps);
        // Clean-up agenda: every key of `alphas`, filed under its due window;
        // after each pass the history below what is still read is dropped.
        let mut due = DueWindows::new(DueClean::new(interval), HistoryCut::new(interval));
        let mut all = TimedView::new();
        let mut obs_seq = ObservationSequence::new(options.lookup());
        let mut results = OutputStage::with_capacity(8);
        // The verdicts the due visits convert (`TakingResolved`).
        let mut resolved: Vec<(Valuation, Vec<Range<usize>>)> = Vec::new();

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                // No notification advances the capabilities: they follow the
                // owed set published at the end of the activation.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // The time points the time messages named.
                let mut named = HighWater::<TimeInput>::default();
                // What the release has freed, and as the owed set its
                // complement.
                let mut rule_floor = RuleFloor::default();

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                            obs_seq.name(&m);
                            if !sweeps && !cfg!(test) {
                                due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
                                return;
                            }

                            if let Some(relevant_range) = until_message_selector(&m, interval, &mut obs_seq) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;

                                if !sweeps {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("UNTIL", &m, alphas.iter_mut(), |alpha| {
                                        alpha.insert_time_message(&mut obs_seq, relevant_range.clone(), &m)
                                    });
                                } else {
                                    let visit = |_: &Vec<Constant>, alpha: &mut Box<dyn OverlapFreePartialSequencesFuture>| {
                                        alpha
                                            .insert_time_message(&mut obs_seq, relevant_range.clone(), &m)
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                results.push_ranges(tup, vals);
                                            });
                                    };
                                    if lo == 0 {
                                        // Genuine stretch-to-0 queries only (the
                                        // future family has no full-rescan fallback);
                                        // the only skips are the structures' own
                                        // emptiness bails.
                                        alphas.walk_all(lo, hi, visit);
                                    } else {
                                        alphas.walk_band(lo, hi, Stale::Abort, "until_finite", visit);
                                    }
                                }
                            }
                            // The timestamp can make the end of a window known.
                            due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                // The store refiles the key: insert_alpha can flip
                                // emptiness disjuncts and unpark.
                                alphas.upsert(&tuple, || flushing_until_key(interval), |pseq, entry| {
                                    let first_alpha = pseq.first_alpha();
                                    let arrived = sats.iter().map(|r| r.start()).min();
                                    pseq.insert_alpha(sats, &mut obs_seq)
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            results.push_ranges(tup, vals);
                                        });
                                    file_or_lower_alpha(due.agenda(), &tuple, pseq.as_ref(), entry == Entry::New, first_alpha, arrived, &mut obs_seq);
                                });
                            }
                        };
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments = rhs_key.gather(&tuple);
                                // The store refiles the key: insert_beta folds the
                                // tp ceiling.
                                let vals = alphas.upsert(&key_assignments, || flushing_until_key(interval), |pseq, entry| {
                                    let vals = pseq.insert_betas(&tuple, &sats, &mut obs_seq);
                                    file_or_lower_beta(due.agenda(), &key_assignments, &tuple, pseq.as_ref(), entry == Entry::New, &mut obs_seq);
                                    vals
                                });
                                results.push_ranges(tuple, vals);
                            }
                        }
                    });

                    // Clean-up visits only the keys whose due window the settled
                    // set covers, and the store refiles each in the agenda. A
                    // visit converts a parked beta whose outcome is final as the
                    // end-of-stream flush would, and its verdicts go out with
                    // this activation's, under the owed set the downgrade below
                    // replaces.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    let mut keys = TakingResolved { keys: &mut alphas, resolved: &mut resolved };
                    due.clean(&all, &mut keys, &mut obs_seq);
                    for (tup, vals) in resolved.drain(..) {
                        results.push_ranges(tup, vals);
                    }

                    // Partitioned emission from the owed set; the waiver
                    // bucket clamps under the open tail as everywhere else.
                    results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));

                    // (notification-driven advance removed; see the downgrade below)

                    if all.at_top() {
                        if !caps.is_empty() {
                            // End of stream: convert still-parked betas against the
                            // final observation sequence and emit, in the map's
                            // order, mirroring until_agg's release_all flush. The
                            // store refiles each key whose slot the flush moved.
                            alphas.for_each_mut(|_, alpha| {
                                alpha
                                    .flush_parked(&mut obs_seq)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        results.push_ranges(tup, vals);
                                    });
                            });
                            // The flush runs BEFORE the downgrade below, so
                            // the previous activation's owed set is still
                            // held; parked emissions below its tail ride the
                            // waiver bucket (clamped stamp, payload intact).
                            results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                        }
                    }

                    // Publish the owed set as the last statement; with every
                    // input drained (and the flush above emitted) it is empty
                    // and the capabilities go with it, replacing `cap = None`.
                    // Rule floor (family-standard): gap-plus-tail complement
                    // of the accumulated safe_cut_off entitlement over the
                    // all-planes cut, real eos. For an immediate emitter the
                    // drain-synchrony is trivial: everything computed is emitted
                    // in the same activation, so the entitlement never releases
                    // a position with anything left to emit; the EOS
                    // flush of parked betas runs before this downgrade in the same
                    // activation, under the previous promise, same as the aggregations.
                    // `all` as the due pass read it; the eos comes from the time input.
                    rule_floor.absorb(all.cut(named.eos()).settled_stretches(), |hi| {
                        release_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                    });
                    rule_floor.owed(all.drained()).downgrade(&mut caps);

                    #[cfg(debug_assertions)]
                    {
                        // Activation-end tripwires: the agenda files every key at
                        // its slot, also after the end-of-stream flush, which
                        // refiles the keys it moves (under tp = ts there is no
                        // agenda), and the clean-up holds every key.
                        alphas.check_coherent("until_finite");
                        debug_assert_eq!(due.len(), alphas.len(), "due index desync");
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
        // The key of a right tuple: its columns at those positions, in their
        // order; a position past the tuple is left out.
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);

        // Each key's state. The time path keeps no agenda: no state of a
        // window without an end rejects a band.
        let mut alphas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            KeyedStore::new(false);
        // Clean-up agenda: every key of `alphas`, filed under its due window
        // (in time points; a key whose state keeps living waits twice as long).
        // After each pass the history below what is still read is dropped
        // ([0,*) reads no past timestamp; [a,*) keeps its history).
        let mut due = DueWindows::new(DueClean::new(interval), HistoryCut::new(interval));
        let mut all = TimedView::new();
        let mut obs_seq = ObservationSequence::new(options.lookup());
        // tp = ts: the per-time-message sweep is skipped (see `skipped_sweep`);
        // test builds still run it and check that it would not have changed a
        // key.
        let sweeps = !options.tp_eq_ts();
        let mut results = OutputStage::with_capacity(8);
        // The verdicts the due visits convert (`TakingResolved`).
        let mut resolved: Vec<(Valuation, Vec<Range<usize>>)> = Vec::new();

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
                let mut cap = Some(capability);
                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                // The highest time point a delivered notification named, and
                // the last time point the keys' gaps were read at.
                let mut notified: Option<usize> = None;
                let mut gaps_read: Option<usize> = None;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            // One notification for the message: the work it
                            // wakes is monotone and clamped to the settled floor.
                            notificator.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            obs_seq.name(&m);
                            // The timestamp can make the end of a window known.
                            due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);

                            if interval.get_start() != 0 && (sweeps || cfg!(test)) {
                                if let Some(relevant_range) = until_message_selector(&m, interval, &mut obs_seq) {
                                    if !sweeps {
                                        // tp = ts (see `sweeps`): the check of test builds.
                                        check_skipped_sweep("UNTIL", &m, alphas.iter_mut(), |alpha| {
                                            alpha.insert_time_message(&mut obs_seq, relevant_range.clone(), &m)
                                        });
                                    } else {
                                        alphas.for_each_mut(|_, alpha| {
                                            alpha
                                                .insert_time_message(
                                                    &mut obs_seq,
                                                    relevant_range.clone(),
                                                    &m,
                                                )
                                                .into_iter()
                                                .for_each(|(tup, vals)| {
                                                    results.push_ranges(tup, vals);
                                                });
                                        });
                                    }
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                alphas.upsert(&tuple, || flushing_until_key(interval), |pseq, entry| {
                                    let first_alpha = pseq.first_alpha();
                                    let arrived = sats.iter().map(|r| r.start()).min();
                                    pseq.insert_alpha(sats, &mut obs_seq)
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            results.push_ranges(tup, vals);
                                        });
                                    file_or_lower_alpha(due.agenda(), &tuple, pseq.as_ref(), entry == Entry::New, first_alpha, arrived, &mut obs_seq);
                                });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments = rhs_key.gather(&tuple);
                                let vals = alphas.upsert(&key_assignments, || flushing_until_key(interval), |pseq, entry| {
                                    let vals = pseq.insert_betas(&tuple, &sats, &mut obs_seq);
                                    file_or_lower_beta(due.agenda(), &key_assignments, &tuple, pseq.as_ref(), entry == Entry::New, &mut obs_seq);
                                    vals
                                });
                                results.push_ranges(tuple, vals);
                            }
                        }
                    });

                    // Clean-up visits only the keys whose due window the settled
                    // set covers. A visit converts a parked beta whose outcome is
                    // final as the end-of-stream flush would, and its verdicts go
                    // out with this activation's, before the advance below can
                    // pass their time points.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    let mut keys = TakingResolved { keys: &mut alphas, resolved: &mut resolved };
                    due.clean(&all, &mut keys, &mut obs_seq);
                    for (tup, vals) in resolved.drain(..) {
                        results.push_ranges(tup, vals);
                    }

                    if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(
                            |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                            |emit_cap, part| output.session(emit_cap).give_container(part),
                        );
                    } else {
                        results.clear();
                    }

                    // A notified time is not a prefix boundary: a time point
                    // below it can still be live, and a gap read above a live
                    // time point is not final (a beta still to come there
                    // derives verdicts below it). So the gaps are read at the
                    // highest notified time point, or at the last time point
                    // below the lowest live one when that lies lower, once per
                    // activation in which that read point has risen: a
                    // notification read below its own time point is read again
                    // as the floor rises. Every time point up to the read point
                    // is settled, and a key's gap there (`settled_gap`) reads
                    // only its alpha runs: a beta reaches a position below its
                    // own only through them, whatever the timestamps, so the
                    // read looks up no timestamp. The advance is clamped to
                    // the settled floor in every activation. `all` was reread
                    // for the due pass above.
                    let settled = all.floor();
                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let Some((tp, _)) = time.time().bounds() {
                                notified = notified.max(Some(tp));
                            }
                        },
                    );
                    let read = match (notified, settled) {
                        (None, _) | (_, Some(0)) => None,
                        (Some(notified), Some(floor)) => Some(notified.min(floor - 1)),
                        (Some(notified), None) => Some(notified),
                    };
                    if let Some(tp) = read.filter(|tp| gaps_read.is_none_or(|last| *tp > last)) {
                        gaps_read = Some(tp);
                        let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                        let mut no_gap = false;
                        alphas.iter_mut().for_each(|(_, pseq)| {
                            if let Some(gap) = pseq.settled_gap(tp) {
                                gaps.push(gap)
                            } else {
                                no_gap = true
                            }
                        });

                        // A key with a smaller gap can still produce verdicts
                        // above it, so only the minimum gap is safe. A key
                        // that stores no alpha has its last gap at the time
                        // point read, which is settled with everything below
                        // it (`settled_gap`), and with no keyed state at all,
                        // nothing below it can be satisfied anymore. A later
                        // key can report a lower gap, so never move the
                        // capability backwards.
                        let min_gap = if no_gap {
                            None
                        } else {
                            gaps.iter().min().copied().or(Some(tp))
                        };
                        if let Some(min_gap) = min_gap {
                            held_advance.notified(min_gap);
                        }
                    }
                    held_advance.apply(cap.as_mut(), settled);

                    if all.at_top() {
                        if cap.is_some() {
                            // End of stream: the observation sequence is final, so a
                            // parked beta that is resolvable now will never be
                            // revisited by an alpha- or time-input unpark — convert
                            // and emit before dropping the capability (until_agg
                            // does the same via release_all; neg_until flushes
                            // through its per-invocation compute_beta).
                            alphas.for_each_mut(|_, alpha| {
                                alpha
                                    .flush_parked(&mut obs_seq)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        results.push_ranges(tup, vals);
                                    });
                            });
                            if let Some(capas) = cap.as_mut() {
                                results.flush_scalar(
                                    |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                                    |emit_cap, part| output.session(emit_cap).give_container(part),
                                );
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
        // An unbounded window has no bounded downward reach, so it holds a
        // min-stamped capability, not an owed set (see `until_agg_closure`).
        if interval.is_infinite() {
            return self.until_agg_closure(
                rhs_stream, time_stream, lhs_attrs, rhs_attrs, interval, options, agg_f, result_var, term, group_by,
            );
        }
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key. Many keys fold into
        // one group's aggregate, so SUM and AVG visit every key in the map's
        // order (`Aggregate::order_sensitive`). A timestamp is filed with the
        // due windows after the sweep.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        // The due visit runs after the release and before the flush; once
        // every input is at the top, every aggregate still held goes out.
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::BeforeFlush, eos: EosGate::Always };
        let obs = ObservationSequence::new(options.lookup());

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                // The keys keep their parked betas (no flush): a position's
                // aggregate is released once its whole window is settled.
                let family = Until::new(interval, rhs_key, false);
                let due = family.due();
                // DUAL EROSION: over a settled stretch [s, e] a parked position
                // is final when its whole window lies at or below e.
                let window = AggregateWindow::Future { b: interval.get_raw_end() };
                let sink = Aggregate::new(agg_f, group_key, term_index, window, false, None);
                // The owed set is the complement of what the erosion released:
                // the floor passes a position only in the activation that
                // emitted its parked verdicts.
                let progress = RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::Released);
                let mut op = TemporalOp::new("until_agg", family, due, path, end, obs, sink, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (new_attrs, output_stream)
    }

    /// The UNTIL aggregation as one closure for both windows: the operator of an
    /// unbounded window, and the twin (`operators::twin`) of the bounded one.
    fn until_agg_closure(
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
        // The key of a right tuple: its columns at those positions, in their
        // order; a position past the tuple is left out.
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);

        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key.
        let sweeps = !options.tp_eq_ts();
        let agenda_on = !interval.is_infinite() && sweeps;
        // Each key's state and, while `agenda_on`, the agenda of the time path
        // (the mirror of since_agg's).
        let mut alphas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            KeyedStore::new(agenda_on);
        // Clean-up agenda: every key of `alphas`, filed under its due window;
        // after each pass the history below what is still read is dropped.
        let mut due = DueWindows::new(DueClean::new(interval), HistoryCut::new(interval));
        let mut all = TimedView::new();
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is admissible only for commuting aggregators; Sum/Avg take
        // the order-preserving filtered-full arm.
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);
        let mut obs_seq = ObservationSequence::new(options.lookup());
        let mut results = OutputStage::with_capacity(8);

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg = AggregationTable::new(agg_f);

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                // An unbounded window's notifications, one per message, which
                // hold the output frontier back to the message until every
                // input passes it. A bounded window keeps none: its capabilities
                // are the owed set alone.
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                // Same gate as eventually_agg / neg_until: an infinite window
                // has no bounded downward reach, so it keeps the min-stamped
                // capability.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // The time points the time messages named.
                let mut named = HighWater::<TimeInput>::default();
                // The positions the erosion has released, and as the owed set
                // their complement.
                let mut rule_floor = RuleFloor::default();
                // Highest position released by the [a,∞) gap-based release; a later key can
                // report a numerically lower gap, so the bound must never move backwards.
                let mut agg_released_until: Option<usize> = None;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                            if !gapped {
                                notificator.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            }
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_points(m.lo, m.hi);
                            obs_seq.name(&m);
                            if !sweeps && !cfg!(test) {
                                due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
                                return;
                            }

                            let relevant_range_opt = until_message_selector(&m, interval, &mut obs_seq);
                            // [0,inf): BetaAlphaSequence0Inf::insert_time is
                            // unconditionally vec![] and mutates nothing, so
                            // this sweep is pure O(keys) waste per
                            // time event (landed precedent: until_infinite /
                            // eventually_infinite). Dropping the sweep's
                            // state_cleaner.get_mut calls is inert: get_mut
                            // only auto-registers ABSENT keys, and sweep keys
                            // are already registered via register_data.
                            let inf_0_arm =
                                interval.is_infinite() && interval.get_start() == 0;
                            if let Some(relevant_range) =
                                relevant_range_opt.filter(|_| !inf_0_arm)
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                if !sweeps {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("UNTIL aggregation", &m, alphas.iter_mut(), |alpha| {
                                        alpha.insert_time_message(&mut obs_seq, relevant_range.clone(), &m)
                                    });
                                } else {
                                    let visit = |_: &Vec<Constant>, alpha: &mut Box<dyn OverlapFreePartialSequencesFuture>| {
                                        alpha
                                            .insert_time_message(&mut obs_seq, relevant_range.clone(), &m)
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                if !vals.is_empty() {
                                                    let val_key = group_key.gather(&tup);
                                                    let cst = tup[term_index].clone();
                                                    aggreg.insert(val_key, cst, vals);
                                                }
                                            });
                                    };
                                    if !agenda_on || !reorder_safe || lo == 0 {
                                        // Every key, in the map's order, which SUM and
                                        // AVG fold in.
                                        alphas.walk_all(lo, hi, visit);
                                    } else {
                                        alphas.walk_band(lo, hi, Stale::Abort, "until_agg", visit);
                                    }
                                }
                            }
                            // The timestamp can make the end of a window known.
                            due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            if !gapped {
                                notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                // The store refiles the key at its slot.
                                alphas.upsert(&tuple, || init_overlap_free_partial_future(interval), |pseq, entry| {
                                    let first_alpha = pseq.first_alpha();
                                    let arrived = sats.iter().map(|r| r.start()).min();
                                    pseq.insert_alpha(sats, &mut obs_seq)
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            if !vals.is_empty() {
                                                let val_key = group_key.gather(&tup);
                                                let cst = tup[term_index].clone();
                                                aggreg.insert(val_key, cst, vals);
                                            }
                                        });
                                    file_or_lower_alpha(due.agenda(), &tuple, pseq.as_ref(), entry == Entry::New, first_alpha, arrived, &mut obs_seq);
                                });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            if !gapped {
                                notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments = rhs_key.gather(&tuple);
                                // The store refiles the key at its slot.
                                alphas.upsert(&key_assignments, || init_overlap_free_partial_future(interval), |pseq, entry| {
                                    // One aggregate insert per record: the term goes in
                                    // at every position the record's betas emitted, once
                                    // per emission.
                                    let vals = pseq.insert_betas(&tuple, &sats, &mut obs_seq);
                                    if !vals.is_empty() {
                                        let val_key = group_key.gather(&tuple);
                                        let cst = tuple[term_index].clone();
                                        aggreg.insert(val_key, cst, vals);
                                    }
                                    file_or_lower_beta(due.agenda(), &key_assignments, &tuple, pseq.as_ref(), entry == Entry::New, &mut obs_seq);
                                });
                            }
                        }
                    });

                    // DUAL EROSION (future aggregation release). Today's gate
                    // takes the scalar frontier floor and releases below
                    // `safe_cut_off(top, b)`, which is exactly this rule with
                    // the settled set assumed to be ONE PREFIX. On a gapped
                    // input the settled set is a union of regions, and every
                    // region has its own erosion: over `[s, e]` a parked
                    // position is final when its whole window lies at or below
                    // `e`, i.e. strictly below `safe_cut_off(e, b)`. `e` is
                    // settled, so its date is resolved and the inversion is the
                    // same guarded one the scalar path uses.
                    //
                    // Purely ADDITIVE: it reaches only regions ABOVE the
                    // straggler that the scalar floor can never see. Skipped for
                    // infinite windows (no window top to erode against).
                    //
                    // `all` (time + lhs + rhs) is read once here, for this
                    // erosion, the due pass and the rule floor below. The
                    // erosion's cut ends one past the highest time point a
                    // time message named, and what it releases is what the
                    // rule floor below takes out of the owed set: the published
                    // floor passes a position only in the activation that
                    // emitted its parked verdicts. A cut without an end of
                    // stream differs only when no input holds an open element
                    // (the last facts still on their way to this worker after
                    // the source ended): its top stretch then runs to the top
                    // of the domain, where no time point has a timestamp, and
                    // released nothing while the owed set dropped it.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    if !interval.is_infinite() {
                        aggreg.release_eroded(
                            all.cut(named.eos()).settled_stretches(),
                            Erosion::Future { b: interval.get_raw_end() },
                            &mut obs_seq,
                            &mut results,
                            |run| rule_floor.release(run),
                        );
                    }

                    if let Some(tp) = notifier.highest_tp(all.prefix(TopRule::Block)) {
                        if interval.is_infinite() {
                            // [a,∞): a position is final once every key's alpha sequence has a
                            // confirmed gap above it — alpha continuity to any future beta is
                            // broken, so no new contribution can reach it. A key that has not
                            // appeared below the frontier can never reach back either: one
                            // that stores no alpha has its last gap at `tp`, which is
                            // settled with everything below it (`settled_gap`).
                            let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                            let mut no_gap = false;
                            alphas.iter_mut().for_each(|(_, pseq)| {
                                if let Some(gap) = pseq.settled_gap(tp) {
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
                                    aggreg.release(bound, &mut results);

                                    // An unbounded window is not gapped: the
                                    // release advances the held capability.
                                    if let Some(cap) = cap.as_mut() {
                                        results.flush_scalar(
                                            |lowest_tp| crate::types::min_stamp_clamped(cap, lowest_tp),
                                            |emit_cap, part| output.session(emit_cap).give_container(part),
                                        );

                                        crate::types::advance_held_tp(cap, bound);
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
                                aggreg.release(bound, &mut results);

                                // A finite window is gapped: the release emits
                                // through the owed set.
                                results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                            }
                        }
                    }

                    // Runs after the release block: pending aggregates live in
                    // `aggreg`, which the pass never touches, and a visit drops
                    // only what no unreleased position can still read. With an
                    // unbounded window it trims, inside one settled stretch, the
                    // alpha runs from below that lie between settled holes. A
                    // release reads at the last time point of the settled
                    // prefix: when the stretch is the prefix, at or above the
                    // upper hole, where has_gap does not read the trimmed runs;
                    // when the stretch lies above the floor, below them, where
                    // has_gap answers the time point read, before the trim as
                    // after it. A key the trim empties has its last gap at the
                    // time point read (`PartialSequence::settled_gap`).
                    // Clean-up visits only the keys whose due window the settled
                    // set covers (and the store refiles each in the agenda);
                    // `all` was read before the erosion.
                    due.clean(&all, &mut alphas, &mut obs_seq);

                    // Drain the notifications every input has passed (an
                    // unbounded window's; a bounded one registers none). With a
                    // finite window the owed set published at the end of the
                    // activation is the advance: it passes only what the
                    // erosion released, so nothing stays parked outside it (test
                    // and checks builds assert that after the downgrade). With an
                    // unbounded one the release above advances the held
                    // capability.
                    notificator.for_each(&[&time_frontier, &lhs_frontier, &rhs_frontier], |_, _| {});


                    // The islands pass can produce results in an activation
                    // where the scalar gate does not fire (its bound is the
                    // frontier FLOOR, pinned by the straggler), so emit here
                    // too. Runs before any capability advance below.
                    if gapped {
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    } else if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(
                            |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                            |emit_cap, part| output.session(emit_cap).give_container(part),
                        );
                    }
                    if all.at_top() {
                        aggreg.release_all(&mut results);

                        if gapped {
                            results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                        } else if let Some(capas) = cap.as_mut() {
                            results.flush_scalar(
                                |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                                |emit_cap, part| output.session(emit_cap).give_container(part),
                            );
                        }

                        if !gapped {
                            cap = None;
                        }
                    }

                    // The owed set as the LAST statement of the activation.
                    if gapped {
                        // Rule floor, as in eventually_agg: the gap-plus-tail
                        // complement of the accumulated entitlement. The
                        // entitlement grows by exactly the stretches the erosion
                        // above released in this activation, so the floor
                        // never passes a position whose verdicts are still
                        // parked.
                        rule_floor.owed(all.drained()).downgrade(&mut caps);
                        // Test and checks builds: every parked aggregate lies
                        // under a capability of the operator.
                        #[cfg(any(test, debug_assertions, feature = "checks"))]
                        crate::types::check_parked_covered(
                            &caps,
                            aggreg.pending_spans(),
                        );
                    }
                    // Activation-end tripwire: the agenda files every key at its
                    // slot (while `agenda_on`; there is none otherwise).
                    #[cfg(debug_assertions)]
                    alphas.check_coherent("until_agg");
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
        let mut obs_seq = ObservationSequence::new(options.lookup());
        // tp = ts: the verdict at i is known when the fact at i + 1 arrives, so
        // the per-time-message sweep is skipped (see `skipped_sweep`; test
        // builds still run it and check that it would not have changed a key),
        // and a verdict below the trace's lowest known time point waits
        // (`StartRule`).
        let sweeps = !options.tp_eq_ts();
        let mut start = StartRule::new();
        let mut results = OutputStage::with_capacity(8);
        // Each key's state. The time path keeps no agenda: no NEXT state
        // rejects a band.
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = KeyedStore::new(false);
        let mut state_cleaner = TemporalStateCleanerSpecial::init(
            options.get_future_temporal_clean_up(),
            options.get_clean_up_step(),
        );


        let output =
            self.binary_frontier(time_stream, Pipeline, Pipeline, "Next", |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // Forward-only floor high-water mark; see `next_owed`.
                let mut floor_hwm: usize = 0;
                // The time and data frontiers, read once per activation, and
                // what the operator still owes (`next_owed`).
                let mut all = TimedView::new();
                let mut owed = OwedSet::default();

                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                move |(data_input, data_frontier), (time_input, time_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            state_cleaner.register_time(time.time().clone());
                            // One notification for the message: the clean-up it
                            // wakes only advances and is clamped to the floor.
                            notificator.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            obs_seq.name(&m);
                            let relevant_range = step_selector(&m);

                            if !sweeps {
                                if cfg!(test) {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("NEXT", &m, betas.iter_mut(), |sats| {
                                        sats.update(&mut obs_seq, relevant_range.clone())
                                    });
                                }
                                return;
                            }
                            betas.for_each_mut(|tup, sats| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                if !vals.is_empty() {
                                    results.push_ranges(tup.clone(), vals);
                                }
                            });
                        }

                        // Partitioned emission from the owed set.
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            state_cleaner.register_time(time.time().clone());
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let vals = betas.upsert(&tuple, || init_overlap_free_future_next(interval), |beta_sats, _| {
                                    let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                    let vals = beta_sats.insert_betas(&sats, &mut obs_seq);

                                    let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                    state_cleaner
                                        .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                    vals
                                });

                                let vals = start.admit(&tuple, vals, obs_seq.trace_domain());
                                results.push_ranges(tuple, vals);
                            }
                        }

                        // Partitioned emission from the owed set.
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    });

                    // The held verdicts whose time points joined the trace.
                    start.resolve(obs_seq.trace_domain(), time_frontier.frontier(), |tup, vals| {
                        results.push_ranges(tup, vals)
                    });
                    results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));

                    // A NEXT verdict at i depends on i + 1 only, so the bound is
                    // one step behind the frontier whatever the interval. Letting
                    // it trail the frontier by the window made safe_cut_off look
                    // up timestamps the notificator below had already pruned (it
                    // prunes to tp - 1): it answered None, and a bounded NEXT
                    // never cleaned up.
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    if let Some(tp) =
                        state_cleaner.highest_tp_to_clean_up_future(all.prefix(TopRule::AsZero), 0, &mut obs_seq)
                    {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                        });
                        if tp > 0 {
                            obs_seq.clean_up_tp(tp - 1);
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    // A notified time is NOT a prefix boundary any more, so both
                    // the dating cut and the capability advance are clamped to what
                    // the frontiers actually settle. Without this, a notification
                    // above a live island would discard the timestamps of
                    // time-points whose data has not arrived. The lowest live
                    // time point f keeps its predecessor's timestamp as well:
                    // the verdict at f - 1 reads the timestamps of f - 1 and f,
                    // so the cut stays at f - 1, and nothing is cut while 0 is
                    // live.
                    let floor = all.floor();
                    notificator.for_each(&[&data_frontier, &time_frontier], |time, _| {
                        if let Some((tp, _)) = time.time().bounds() {
                            // Next's verdict horizon is one step regardless of the interval.
                            let cut_off = match floor {
                                Some(f) => (tp.min(f)).checked_sub(1),
                                None => tp.checked_sub(1),
                            };
                            if let Some(cut_off) = cut_off {
                                held_advance.notified(cut_off);
                                obs_seq.clean_up_tp(cut_off);
                            }
                        }
                    });
                    // The notificator above still drives obs_seq GC; the
                    // capabilities follow the owed set below. `held_advance` is
                    // clamped to the settled floor, so it never passed a time
                    // point whose verdict could still come: the owed set is
                    // there to publish the settled stretches between live
                    // ones, not for safety.
                    let _ = &held_advance;

                    // The owed set of a one-step operator (`next_owed`), read
                    // from `all` as the cleaner and the prune above read it.
                    next_owed(&all, &mut floor_hwm, &mut owed);
                    owed.downgrade(&mut caps);
                    // Test builds: the held verdicts can still go out.
                    start.check_held_covered(caps.iter().map(|c| c.time()));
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
        // tp = ts: a beta's whole window [j-b, j-a] is known when it arrives and
        // is emitted then, so a time event cannot add to any key (no window is
        // incomplete; a beta parks only when j < a, and then for good). The
        // per-time-event sweep and the agenda that steers it are skipped
        // (see `skipped_sweep`); the time path keeps the trace domain, the
        // clean-up registration and the rule-floor release (the downgrade
        // reads the frontiers, not the sweep). Test builds still run the sweep
        // and check that it would not have changed a key.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());

        let output_stream =
            self.future_binary_frontier(time_stream, Pipeline, Pipeline, "Eventually finite", move |capability, _info| {
                let family = Eventually::new(interval);
                let due = family.due();
                // tp = ts: a verdict lies at or before its beta; below the
                // trace's lowest known time point it waits (`FromStart`).
                let progress = RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff);
                let mut op = TemporalOp::new("eventually_finite", family, due, path, end, obs, FromStart::new(), progress);
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    data_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                        output.session(cap).give_container(part)
                    });
                }
            });

        (attrs.clone(), output_stream)
    }

    /// The closure `eventually_finite` replaced, kept as its twin (`operators::twin`).
    #[cfg(test)]
    fn eventually_finite_legacy(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::new(options.lookup());
        // tp = ts: a beta's whole window [j-b, j-a] is known when it arrives and
        // is emitted then, so a time event cannot add to any key (no window is
        // incomplete; a beta parks only when j < a, and then for good). The
        // per-time-event sweep and the agenda that steers it are skipped
        // (see `skipped_sweep`); the time path keeps the trace domain, the
        // clean-up registration and the rule-floor release (the downgrade below
        // reads the frontiers, not the sweep). Test builds still run the sweep
        // and check that it would not have changed a key.
        let sweeps = !options.tp_eq_ts();
        // tp = ts: a verdict lies at or before its beta; below the trace's
        // lowest known time point it waits (`StartRule`).
        let mut start = StartRule::new();

        let mut results = OutputStage::with_capacity(8);
        // Each key's state and, unless tp = ts, the agenda of the time path:
        // every key filed at its slot (`AgendaSlot::slot`, which every key
        // has). tp axis only; non-destructive queries.
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = KeyedStore::new(sweeps);

        // Only [a,b] parks betas.
        let parks = interval.get_start() > 0;

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                // No notification advances the capabilities: one delivered
                // while a time point below it was live moved the capability
                // past verdicts still to come. The owed set published below
                // derives the floor from the frontiers instead.
                // Clean-up at due windows (see `eventually_due`).
                // [a,b]: the history keeps the dates the parked betas at
                // undated time points read (see `eventually_due`).
                let mut due = DueWindows::new(DueClean::new(interval), OpenHistory::new(HistoryCut::new(interval)));
                let mut all = TimedView::new();
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // The time points the time messages named.
                let mut named = HighWater::<TimeInput>::default();
                // What the release has freed, and as the owed set its
                // complement.
                let mut rule_floor = RuleFloor::default();

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                            obs_seq.name(&m);
                            // A window end waiting for this timestamp can be known now.
                            due.dated(m.ts_hi(), &mut betas, &mut obs_seq);
                            if !sweeps && !cfg!(test) {
                                return;
                            }

                            // A timestamp also bounds the time points without one
                            // next to it: their betas can be placed now.
                            if let Some(relevant_range) = eventually_message_selector(&m, interval, &mut obs_seq) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;

                                if !sweeps {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("EVENTUALLY", &m, betas.iter_mut(), |beta_sats| {
                                        beta_sats.update(&mut obs_seq, relevant_range.clone())
                                    });
                                    return;
                                }

                                let visit = |tup: &Vec<Constant>, beta_sats: &mut Box<dyn OverlapFreeSequencesFuture>| {
                                    let marks = window_marks(beta_sats.as_ref());
                                    let vals = beta_sats.update(&mut obs_seq, relevant_range.clone());
                                    // An update can place a parked beta ahead of the
                                    // key's first run: the key moves to its window.
                                    if window_marks(beta_sats.as_ref()) != marks {
                                        file_or_lower(due.agenda(), tup, false, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    if parks {
                                        due.history_mut().parked.note(tup, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    if !vals.is_empty() {
                                        results.push_ranges(tup.clone(), vals);
                                    }
                                };
                                if lo == 0 {
                                    betas.walk_all(lo, hi, visit);
                                } else {
                                    betas.walk_band(lo, hi, Stale::Abort, "eventually_finite", visit);
                                }

                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                // The store refiles the key at its slot.
                                let vals = betas.upsert(&tuple, || init_overlap_free_future_eventually(interval), |beta_sats, entry| {
                                    let marks = window_marks(beta_sats.as_ref());
                                    let vals = beta_sats.insert_betas(&sats, &mut obs_seq);
                                    // A new key is filed under its first run's window; an
                                    // older beta can arrive after the key was filed and
                                    // lowers it.
                                    if entry == Entry::New || window_marks(beta_sats.as_ref()) != marks {
                                        file_or_lower(due.agenda(), &tuple, entry == Entry::New, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    if parks {
                                        due.history_mut().parked.note(&tuple, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    vals
                                });

                                let vals = start.admit(&tuple, vals, obs_seq.trace_domain());
                                if !vals.is_empty() {
                                    results.push_ranges(tuple, vals);
                                }
                            }
                        }
                    });

                    // The held verdicts whose time points joined the trace.
                    start.resolve(obs_seq.trace_domain(), time_frontier.frontier(), |tup, vals| {
                        results.push_ranges(tup, vals)
                    });

                    // Partitioned emission from the owed set; the waiver
                    // bucket clamps under the open tail as everywhere else.
                    results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));

                    // Clean-up at the keys whose window the settled set covers;
                    // the agenda follows each visited key's slot (only the sweep
                    // reads it). A slot is a time point, never a timestamp, so
                    // the truncation of obs_seq by time point cannot orphan it.
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    due.clean(&all, &mut betas, &mut obs_seq);
                    debug_assert_eq!(due.len(), betas.len(), "due windows: key count desync");

                    // (notification-driven advance removed; see the downgrade below)

                    // Publish the owed set as the last statement; with every
                    // input drained it is empty and the capabilities go with
                    // it, replacing the explicit EOS `cap = None`.
                    // Rule floor (family-standard): gap-plus-tail complement
                    // of the accumulated safe_cut_off entitlement over the
                    // all-planes cut, real eos. For an immediate emitter the
                    // drain-synchrony is trivial: everything computed is emitted
                    // in the same activation, so the entitlement never releases
                    // a position with anything left to emit.
                    // `all` as the due pass read it; the eos comes from the time input.
                    rule_floor.absorb(all.cut(named.eos()).settled_stretches(), |hi| {
                        release_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                    });
                    rule_floor.owed(all.drained()).downgrade(&mut caps);

                    // Activation-end tripwire: the agenda files every key at its
                    // slot, also once the owed set empties at the end of the
                    // stream (under tp = ts there is no agenda).
                    #[cfg(debug_assertions)]
                    betas.check_coherent("eventually_finite");
                    // Test builds: the held verdicts can still go out.
                    start.check_held_covered(caps.iter().map(|c| c.time()));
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
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::new(options.lookup());
        // tp = ts: a beta's window reaches back to the start of the trace and is
        // known when it arrives, so the [a,*) sweep is skipped (see
        // `skipped_sweep`; test builds still run it and check that it would not
        // have changed a key), and a verdict below the trace's lowest known time
        // point waits (`StartRule`).
        let sweeps = !options.tp_eq_ts();
        let mut start = StartRule::new();
        // The time and data frontiers, read once per activation.
        let mut all = TimedView::new();

        let mut results = OutputStage::with_capacity(8);
        // Each key's state. The time path keeps no agenda: no state of a
        // window without an end rejects a band.
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = KeyedStore::new(false);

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
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            // One notification for the message: the work it
                            // wakes is monotone and clamped to the settled floor.
                            notifier.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            if interval.get_start() != 0 || !sweeps {
                                obs_seq.name(&m);
                            }

                            // [0,inf): BetaSatisfaction0Inf::update is
                            // unconditionally empty with zero mutation, the
                            // operator has no state cleaner and no stats
                            // brackets, so this sweep was pure O(keys) waste
                            // per time event. Mirror the obs_seq gate above
                            // (and until_infinite's same-shaped gate).
                            if interval.get_start() != 0 && !sweeps {
                                if cfg!(test) {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("EVENTUALLY", &m, betas.iter_mut(), |beta| {
                                        beta.update(&mut obs_seq, 0..0)
                                    });
                                }
                            } else if interval.get_start() != 0 {
                                betas.for_each_mut(|tup, beta| {
                                    let vals = beta.update(&mut obs_seq, 0..0);
                                    if !vals.is_empty() {
                                        results.push_ranges(tup.clone(), vals);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let vals = betas.upsert(&tuple, || init_overlap_free_future_eventually(interval), |beta_sats, _| {
                                    beta_sats.insert_betas(&sats, &mut obs_seq)
                                });

                                let vals = start.admit(&tuple, vals, obs_seq.trace_domain());
                                results.push_ranges(tuple, vals);
                            }
                        }
                    });

                    // The held verdicts whose time points joined the trace.
                    start.resolve(obs_seq.trace_domain(), time_frontier.frontier(), |tup, vals| {
                        results.push_ranges(tup, vals)
                    });

                    if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(
                            |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                            |emit_cap, part| output.session(emit_cap).give_container(part),
                        );
                    } else {
                        results.clear();
                    }

                    // Drain pending notifications; eventually [a,∞) cannot downgrade
                    // its capability mid-stream (a beta at any later timestamp can
                    // still satisfy any earlier position).
                    notifier.for_each(&[&time_frontier, &data_frontier], |_, _| {});

                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    if all.at_top() {
                        cap = None;
                    }
                    // Test builds: the held verdicts can still go out.
                    start.check_held_covered(cap.iter().map(|c| c.time()));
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
        // An unbounded window has no bounded downward reach (`safe_cut_off` is
        // None for every time point), so it holds a min-stamped capability,
        // not an owed set (see `eventually_agg_closure`).
        if interval.is_infinite() {
            return self.eventually_agg_closure(time_stream, attrs, interval, options, agg_f, result_var, term, group_by);
        }
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`; test builds still run the sweep and
        // check that it would not have changed a key), and a verdict below the
        // trace's lowest known time point waits before it is aggregated (the
        // aggregate's start rule). A timestamp is filed with the due windows
        // before the sweep. Many keys fold into one group's aggregate, so SUM
        // and AVG visit every key in the map's order.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        // The due visit runs after the release and before the flush; once
        // every input is at the top, every aggregate still held goes out.
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::BeforeFlush, eos: EosGate::Always };
        let obs = ObservationSequence::new(options.lookup());

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, attrs.len(), OutOfRange::Panic);

        let output_stream = self.future_binary_frontier(time_stream, Pipeline, Pipeline, "Eventually finite", move |capability, _info| {
            let family = Eventually::new(interval);
            let due = family.due();
            let window = AggregateWindow::Future { b: interval.get_raw_end() };
            let sink = Aggregate::new(agg_f, group_key, term_index, window, false, Some(StartRule::new()));
            // The rule floor over the settled stretches, eos from the time
            // input. It is published after the release, the islands emission
            // and the drained flush have run, so what stays parked sits below a
            // live stretch whose own bounded claim covers it.
            let progress = RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff);
            let mut op = TemporalOp::new("eventually_agg", family, due, path, end, obs, sink, progress);
            move |(time_input, time_frontier), (data_input, data_frontier), output| {
                time_input.for_each_time(|time, data| {
                    op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                });
                data_input.for_each_time(|time, data| {
                    op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                });
                op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                    output.session(cap).give_container(part)
                });
            }
        });

        (new_attrs, output_stream)
    }

    /// The EVENTUALLY aggregation as one closure for both windows: the operator
    /// of an unbounded window, and the twin (`operators::twin`) of the bounded
    /// one.
    fn eventually_agg_closure(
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
        let mut obs_seq = ObservationSequence::new(options.lookup());
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`; test builds still run the sweep
        // and check that it would not have changed a key), and a verdict below
        // the trace's lowest known time point waits before it is aggregated
        // (`StartRule`).
        let sweeps = !options.tp_eq_ts();
        let mut start = StartRule::new();
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg = AggregationTable::new(agg_f);

        let mut results = OutputStage::with_capacity(8);
        let agenda_on = !interval.is_infinite();
        // Only the sweep reads the agenda.
        let indexed = agenda_on && sweeps;
        // Each key's state and, while `indexed`, the agenda of the time path
        // (the mirror of eventually_finite's).
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> = KeyedStore::new(indexed);
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is only admissible for commuting aggregators. Sum/Avg go
        // float on first Flt and f64 addition is not associative, so they take
        // the order-preserving filtered-full arm (still skipping the expensive
        // update, losing only the map walk).
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);

        // Only bounded [a,b] parks betas whose history the prune keeps.
        let parks = interval.get_start() > 0 && !interval.is_infinite();

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, attrs.len(), OutOfRange::Panic);

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                // Clean-up at due windows, for finite windows only (see
                // `eventually_due`).
                // [a,b]: the history keeps the dates the parked betas at
                // undated time points read (see `eventually_due`).
                let mut due = DueWindows::new(DueClean::new(interval), OpenHistory::new(HistoryCut::new(interval)));
                let mut all = TimedView::new();
                // Same gate as neg_until: an infinite window has no bounded
                // downward reach (`safe_cut_off` is None for every tp), so it
                // keeps the min-stamped capability. This operator serves both
                // shapes, like neg_until and unlike eventually_finite.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // Real EOS bound for the cut geometry (the neg_until fix): at
                // the EOS transition the frontiers hold only covering TimePoint
                // stamps, and a usize::MAX eos fabricates a phantom region.
                let mut named = HighWater::<TimeInput>::default();
                // Monotone accumulated entitlement (rule floor): spans once
                // released may never be re-claimed, so the complement is
                // computed against this union, never from scratch.
                let mut rule_floor = RuleFloor::default();

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                            notifier.register_time_points(m.lo, m.hi);
                            obs_seq.name(&m);
                            if agenda_on {
                                // A window end waiting for this timestamp can be known now.
                                due.dated(m.ts_hi(), &mut betas, &mut obs_seq);
                            }
                            if !sweeps && !cfg!(test) {
                                return;
                            }

                            let relevant_range_opt = eventually_message_selector(&m, interval, &mut obs_seq);
                            // [0,inf): BetaSatisfaction0Inf::update is unconditionally
                            // vec![] with zero mutation, so this sweep is pure O(keys)
                            // waste per time event (landed precedent:
                            // eventually_infinite / until_infinite).
                            let inf_0_arm = interval.is_infinite() && interval.get_start() == 0;
                            if let Some(relevant_range) = relevant_range_opt.filter(|_| !inf_0_arm) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;

                                if !sweeps {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    check_skipped_sweep("EVENTUALLY aggregation", &m, betas.iter_mut(), |beta_sats| {
                                        beta_sats.update(&mut obs_seq, relevant_range.clone())
                                    });
                                } else {
                                    let visit = |tup: &Vec<Constant>, beta_sats: &mut Box<dyn OverlapFreeSequencesFuture>| {
                                        let marks = window_marks(beta_sats.as_ref());
                                        let vals =
                                            beta_sats.update(&mut obs_seq, relevant_range.clone());
                                        if agenda_on {
                                            // An update can place a parked beta ahead of the
                                            // key's first run: the key moves to its window.
                                            if window_marks(beta_sats.as_ref()) != marks {
                                                file_or_lower(due.agenda(), tup, false, beta_sats.as_ref(), &mut obs_seq);
                                            }
                                            if parks {
                                                due.history_mut().parked.note(tup, beta_sats.as_ref(), &mut obs_seq);
                                            }
                                        }
                                        if !vals.is_empty() {
                                            let val_key = group_key.gather(tup);
                                            let cst = tup[term_index].clone();
                                            aggreg.insert(val_key, cst, vals);
                                        }
                                    };
                                    if !agenda_on || !reorder_safe || lo == 0 {
                                        // Every key, in the map's order, which SUM and
                                        // AVG fold in.
                                        betas.walk_all(lo, hi, visit);
                                    } else {
                                        betas.walk_band(lo, hi, Stale::Abort, "eventually_agg", visit);
                                    }
                                }

                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                // The store refiles the key at its slot while `indexed`.
                                let vals = betas.upsert(&tuple, || init_overlap_free_future_eventually(interval), |beta_sats, entry| {
                                    let marks = window_marks(beta_sats.as_ref());
                                    // An unbounded window takes the record by its last
                                    // beta; a bounded one takes every beta of it.
                                    let vals = if interval.is_infinite() {
                                        beta_sats.insert_beta(get_last_elem(&sats), &mut obs_seq)
                                    } else {
                                        beta_sats.insert_betas(&sats, &mut obs_seq)
                                    };
                                    // A new key is filed under its first run's window; an
                                    // older beta can arrive after the key was filed and
                                    // lowers it. Finite windows only.
                                    if agenda_on
                                        && (entry == Entry::New || window_marks(beta_sats.as_ref()) != marks)
                                    {
                                        file_or_lower(due.agenda(), &tuple, entry == Entry::New, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    if parks {
                                        due.history_mut().parked.note(&tuple, beta_sats.as_ref(), &mut obs_seq);
                                    }
                                    vals
                                });

                                let vals = start.admit(&tuple, vals, obs_seq.trace_domain());
                                if !vals.is_empty() {
                                    let val_key = group_key.gather(&tuple);
                                    let cst = tuple[term_index].clone();
                                    aggreg.insert(val_key, cst, vals);
                                }
                            }
                        }
                    });

                    // The held verdicts whose time points joined the trace are
                    // aggregated now.
                    start.resolve(obs_seq.trace_domain(), time_frontier.frontier(), |tuple, vals| {
                        let val_key = group_key.gather(&tuple);
                        let cst = tuple[term_index].clone();
                        aggreg.insert(val_key, cst, vals);
                    });

                    // DUAL EROSION (future aggregation release). Today's gate
                    // takes the scalar frontier floor and releases below
                    // `safe_cut_off(top, b)`, which is exactly this rule with
                    // the settled set assumed to be ONE PREFIX. On a gapped
                    // input the settled set is a union of regions, and every
                    // region has its own erosion: over `[s, e]` a parked
                    // position is final when its whole window lies at or below
                    // `e`, i.e. strictly below `safe_cut_off(e, b)`. `e` is
                    // settled, so its date is resolved and the inversion is the
                    // same guarded one the scalar path uses.
                    //
                    // Purely ADDITIVE: it reaches only regions ABOVE the
                    // straggler that the scalar floor can never see. Skipped for
                    // infinite windows (no window top to erode against).
                    //
                    // `all` (time + data) is read once here, for this erosion,
                    // the due pass and the rule floor below, which run for a
                    // finite window, and the end-of-input test, which runs for
                    // every window. This erosion's cut ends at the time-fed
                    // eos, as the UNTIL aggregation's does.
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    if !interval.is_infinite() {
                        aggreg.release_eroded(
                            all.cut(named.eos()).settled_stretches(),
                            Erosion::Future { b: interval.get_raw_end() },
                            &mut obs_seq,
                            &mut results,
                            |_| {},
                        );
                    }

                    if let Some(tp) = notifier.highest_tp(all.prefix(TopRule::Block)) {
                        if !interval.is_infinite() {
                            if let Some(a) =
                                safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                            {
                                // `a` is the first position with ts == ts(tp) - b, resolved
                                // in the correct domain (tp -> ts, then ts -> first tp) by
                                // safe_cut_off and clamped to the frontier: a later beta
                                // with a tied timestamp still reaches its window edge, so
                                // release only strictly below it.
                                if a > 0 {
                                    let bound = a - 1;
                                    aggreg.release(bound, &mut results);

                                    // A finite window is gapped: no
                                    // `advance_held_tp`, the owed set published
                                    // at the end of the activation IS the
                                    // advance, and being derived from the
                                    // frontiers it also claims BELOW a live
                                    // stretch instead of stepping over it.
                                    results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                                }
                            }
                        }
                    }

                    // GC is gated to finite intervals: for [a,∞) a later beta can
                    // still satisfy any earlier position (eventually_infinite has no
                    // GC and the infinite variants' clean_up is a no-op), and the
                    // observation sequence must be kept in full.
                    if !interval.is_infinite() {
                        // Clean-up at the keys whose window the settled set
                        // covers (`all`, read before the erosion); the agenda
                        // index (kept for finite windows, as here) follows each
                        // visited key's slot.
                        due.clean(&all, &mut betas, &mut obs_seq);
                        debug_assert_eq!(due.len(), betas.len(), "due windows: key count desync");
                    }


                    // The islands pass can produce results in an activation
                    // where the scalar gate does not fire (its bound is the
                    // frontier FLOOR, pinned by the straggler), so emit here
                    // too. Runs before any capability advance below.
                    if gapped {
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    } else if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(
                            |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                            |emit_cap, part| output.session(emit_cap).give_container(part),
                        );
                    }
                    if all.at_top() {
                        aggreg.release_all(&mut results);

                        if gapped {
                            results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                        } else if let Some(capas) = cap.as_mut() {
                            results.flush_scalar(
                                |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                                |emit_cap, part| output.session(emit_cap).give_container(part),
                            );
                        }

                        if !gapped {
                            cap = None;
                        }
                    }

                    // Publish the owed set as the LAST statement, after the
                    // erosion release, the islands emission and the drained
                    // flush have all run. That ordering is what makes a
                    // parked-state floor unnecessary: everything this activation
                    // can release has already been released when the set is
                    // recomputed, and what stays parked sits below a live
                    // stretch whose own bounded claim covers it. With every
                    // input drained the owed set is empty and the capabilities
                    // go with it, which is what replaces `cap = None`.
                    if gapped {
                        // The rule floor: the gap-plus-tail complement of the
                        // accumulated entitlement.
                        // `all` as the erosion read it (`gapped` is a finite
                        // window); the eos comes from the time input.
                        rule_floor.absorb(all.cut(named.eos()).settled_stretches(), |hi| {
                            release_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                        });
                        // Complement with NO ceiling-bounded piece: gaps
                        // between accumulated released spans, then ONE open
                        // tail at the release's end. A ceiling-bounded
                        // piece merges across the previous antichain's
                        // partition boundary every activation and is
                        // unparentable under the single-parent rule; this
                        // shape shrinks inside its parents by construction.
                        // Computed once: the probe reads the set it downgrades to.
                        let owed = rule_floor.owed(all.drained());
                        // Invariant probe on the published floor: nothing may
                        // remain parked below it.
                        if crate::core::diag::diag().park_probe {
                            let parked = aggreg.lowest_pending();
                            let floor = owed
                                .guaranteed()
                                .iter()
                                .filter_map(|e| e.bounds())
                                .map(|(lo, _)| lo)
                                .min();
                            if let (Some(pk), Some(f)) = (parked, floor) {
                                if pk < f {
                                    eprintln!(
                                        "[PARK-VIOLATION] parked_min={pk} < published_floor={f} owed={:?}",
                                        owed.guaranteed()
                                    );
                                }
                            }
                        }
                        owed.downgrade(&mut caps);
                        // Test and checks builds: every parked aggregate lies
                        // under a capability of the operator.
                        #[cfg(any(test, debug_assertions, feature = "checks"))]
                        crate::types::check_parked_covered(
                            &caps,
                            aggreg.pending_spans(),
                        );
                    }
                    // Activation-end tripwire: the agenda files every key at its
                    // slot (while `indexed`; there is none otherwise).
                    #[cfg(debug_assertions)]
                    betas.check_coherent("eventually_agg");
                    // Test builds: the held verdicts can still go out.
                    start.check_held_covered(caps.iter().chain(cap.iter()).map(|c| c.time()));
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
        // An unbounded window holds a min-stamped capability, not an owed set
        // (see `neg_until_closure`).
        if interval.is_infinite() {
            return self.neg_until_closure(rhs_stream, time_stream, lhs_attrs, rhs_attrs, interval, options);
        }
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // No sweep: the pending betas are resolved after every activation's
        // input, through the agenda (`NotUntil::resolve`). tp = ts: the
        // identity answers every timestamp, and a verdict lies at or before its
        // beta, so below the trace's lowest known time point it waits
        // (`FromStart`).
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAtZero, agenda: true };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Until",
            move |capability, _| {
                let family = NotUntil::new(interval, rhs_key);
                let due = family.due();
                // The rule floor over the three-plane cut, eos fed by the data
                // records. The resolve admits a record when its position is
                // settled on the alpha plane, and a position inside a stretch
                // settled on all three planes is so a fortiori, so everything
                // the entitlement releases was emitted in this activation or
                // earlier.
                let progress = RuleFloorProgress::new(capability, interval, Eos::Data, Entitlement::CutOff);
                let mut op = TemporalOp::new("neg_until", family, due, path, end, obs, FromStart::new(), progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    /// NOT UNTIL as one closure for both windows: the operator of an unbounded
    /// window, and the twin (`operators::twin`) of the bounded one.
    fn neg_until_closure(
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
        // The key of a right tuple: its columns at those positions, in their
        // order; a position past the tuple is left out.
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // data structures
        // alpha_tuple -> SatisfactionDs
        // Each key's state and the agenda of the sweep (dual of neg_since's):
        // the keys with a PENDING subscriber, each filed at its slot. The sweep
        // resolves only slot <= frontier; keys with no pending subscriber
        // (slot None) emit nothing and are left out, verdict-neutrally.
        let mut alphas: KeyedStore<Vec<Constant>, Box<dyn crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture>> = KeyedStore::new(true);
        // Clean-up agenda: every key of `alphas`, filed under its due window.
        // The operator resolves its pending betas by walking its keys at every
        // activation, so dead state costs time here: bounded windows pace by
        // one timestamp, and an arriving alpha moves a key's window to it.
        // Bounded windows and [0,*) drop the history below what is still read
        // after each pass.
        let mut due = DueWindows::new(DueClean::new(interval).swept(), HistoryCut::new(interval));
        let mut all = TimedView::new();
        // The lhs frontier alone, for the per-record sweep.
        let mut alpha = SettledView::new();
        // tp = ts: the identity answers every timestamp; this operator has no
        // per-time-message sweep (it resolves its pending betas at every
        // activation). A verdict lies at or before its beta, so below the
        // trace's lowest known time point it waits (`StartRule`).
        let mut obs_seq = ObservationSequence::new(options.lookup());
        let mut start = StartRule::new();
        // Finding 15: for an UNBOUNDED interval a later beta witness re-derives
        // absence positions an earlier witness already certified, so the same
        // (tp, tuple) verdict was emitted twice (observed as overlapping ranges
        // 32-33 then 32-50). Verdicts are a SET per tp and downstream
        // union/joins do not dedup, so filter per tuple at the emission sites.
        // A bounded window drops the recorded intervals whose readers have all
        // settled once as many have been added as the last drop kept: each
        // drop walks all records, so it is paid for by the intervals added
        // since, and the dead ones kept meanwhile are bounded by the live ones.
        let mut emitted_ranges: DedupStore<AmortisedWalk> = DedupStore::with_policy(AmortisedWalk::default());

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results = OutputStage::with_capacity(8);
        // The time points the operands' records hold (`name_record`).
        let mut named = HighWater::<DataInputs>::default();

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Until",
            move |capability, _| {
                // GATED conversion. The owed set is derived from the window's
                // downward reach (`safe_cut_off` inverts `ts - b`), which does
                // not exist for b = INFINITY: `safe_cut_off` returns None for
                // every tp, so a published owed set would under-claim and the
                // partitioned emission would abort on a time-point still owed.
                // That is not a defect to fix, it is the semantics: an
                // unbounded future window can be discharged by a witness
                // arbitrarily far ahead, so NO progress is threadable and the
                // owed set is everything. Infinite variants keep the
                // min-stamped capability (the pre-existing, correct path);
                // finite ones publish the owed set. neg_until is the only future
                // operator serving both, which is why it alone hit this.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // Bounded windows: what the release has freed, and as the
                // owed set its complement.
                let mut rule_floor = RuleFloor::default();
                // An unbounded window's notifications, one per message, which
                // hold the output frontier back to the message until every
                // input passes it. A bounded window keeps none: its capabilities
                // are the owed set alone.
                let mut clean_up_notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();

                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            if !gapped {
                                clean_up_notificator.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            }
                            obs_seq.name(&m);
                            // The timestamp can make the end of a window known.
                            due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            if !gapped {
                                clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                name_record(&mut named, &sats);
                                // An alpha changes no subscriber, so the key keeps its
                                // slot and the store reads none (a new key has none
                                // and stays out of the agenda).
                                alphas.upsert_keeping_slot(&tuple, || init_overlap_free_future_neg_until(interval), |pseq, entry| {
                                    let arrived = pseq.insert_alphas(&sats, &mut obs_seq);
                                    if entry == Entry::New {
                                        due.file(tuple.clone(), pseq.key_window(&mut obs_seq));
                                    } else if let Some(window) =
                                        arrived.and_then(|tp| pseq.alpha_window(tp, &mut obs_seq))
                                    {
                                        // A bounded key now holds a presence that the
                                        // betas above it read; below an unbounded
                                        // one's alpha the stored betas' windows end
                                        // at it.
                                        due.lower(&tuple, window);
                                    }
                                });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            if !gapped {
                                clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                name_record(&mut named, &sats);
                                let key_assignments = rhs_key.gather(&tuple);
                                // The store refiles the key at its earliest pending beta.
                                let vals = alphas.upsert(&key_assignments, || init_overlap_free_future_neg_until(interval), |pseq, entry| {
                                    let vals = pseq.insert_betas(&tuple, &sats, &mut obs_seq);
                                    // A new key is filed under its window; an older beta can
                                    // arrive after a key was filed, and a beta serves the
                                    // positions before it: lower by the subscriber's window.
                                    if entry == Entry::New {
                                        due.file(key_assignments.clone(), pseq.key_window(&mut obs_seq));
                                    } else if let Some(window) = pseq.subscriber_window(&tuple, &mut obs_seq) {
                                        due.lower(&key_assignments, window);
                                    }
                                    let vals = dedup_new_ranges(&mut emitted_ranges, &tuple, vals);
                                    start.admit(&tuple, vals, obs_seq.trace_domain())
                                });
                                results.push_ranges(tuple, vals);
                            }
                        }
                    });

                    // ISLANDS-AWARE SWEEP BOUND, the neg_since treatment applied
                    // to the future dual. `compute_sats(f)` admits an entry only
                    // when its POSITION is below `f` (`b.tp < f` / `lower < f` in
                    // every variant); the evidence read `future_from_to(x)` takes
                    // no upper bound and is clipped by the window through
                    // obs_seq, so the gate is about entry positions, not evidence
                    // extent. The sound bound for a key is therefore the first
                    // LIVE tp at or above its earliest anchor: every position in
                    // between is settled.
                    //
                    // The old bound was the lhs frontier's global `scalar()`
                    // floor, which a straggler collapses to the straggler,
                    // stopping the sweep dead. With no islands the two are the
                    // same number for every hot key. The eos is fed by the data
                    // inputs only.
                    alpha.reread([lhs_frontier.frontier()]);
                    let cut = alpha.cut(named.highest().unwrap_or(0) + 1);
                    // Hot keys: anchored below the open TAIL rather than below
                    // the collapsed floor, so a key above a straggler island is
                    // considered at all. Keys with slot None emit nothing and
                    // stay out of the agenda, verdict-neutrally. The agenda is
                    // walked in place through the scan's end; the keys whose
                    // slot moved are refiled afterwards, and a key the store
                    // no longer holds leaves the agenda.
                    alphas.walk_through(cut.scan_end(), Stale::Drop, |_, betas| {
                        // The walk reaches every key with a pending beta at or
                        // below the scan's end: the store files each key at
                        // its earliest pending beta as its state has it now.
                        // The CUT goes down: gating is per RECORD inside
                        // compute_sats now (each entry admitted when its own
                        // position is settled), so deferral granularity
                        // matches claim granularity. That is the recorded
                        // prerequisite for tightening this operator's
                        // capability, which remains min-stamped for now.
                        // (A window is measured from a record's witnesses,
                        // which emitting does not move: unparking keeps the
                        // parked beta's, and a merge takes the lower of two
                        // filed ones. Development's lowering after an emit has
                        // nothing left to do here.)
                        for (tup, vals) in betas.compute_sats(&cut, &mut obs_seq) {
                            let vals = dedup_new_ranges(&mut emitted_ranges, &tup, vals);
                            let vals = start.admit(&tup, vals, obs_seq.trace_domain());
                            results.push_ranges(tup, vals);
                        }
                    });
                    // The agenda files exactly the keys with a pending beta, each
                    // at its slot.
                    #[cfg(debug_assertions)]
                    alphas.check_coherent("neg_until");

                    // The held verdicts whose time points joined the trace.
                    start.resolve(obs_seq.trace_domain(), time_frontier.frontier(), |tup, vals| {
                        results.push_ranges(tup, vals)
                    });

                    if gapped {
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    } else if let Some(capas) = cap.as_mut() {
                        results.flush_scalar(
                            |lowest_tp| crate::types::min_stamp_clamped(capas, lowest_tp),
                            |emit_cap, part| output.session(emit_cap).give_container(part),
                        );
                    } else {
                        results.clear();
                    }

                    // Clean-up visits only the keys whose due window the settled
                    // set covers, and keeps the agenda (keys with a pending beta,
                    // by the earliest) in sync per visited key.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    if let Some(cut) = due.clean(&all, &mut alphas, &mut obs_seq) {
                        // Each recorded interval is dropped once its own window
                        // (`dedup_window`) is settled: no beta still to come
                        // derives a position of it again. Below the pruned
                        // history every such beta has arrived and no stored one
                        // reaches down there. The walk over all records runs
                        // once as many intervals have been added as the last one
                        // kept, so it is paid for by the additions. (An unbounded
                        // window re-derives positions back to the key's last
                        // alpha and keeps its records, as on development.)
                        if !interval.is_infinite() && emitted_ranges.walk_due() {
                            let b = interval.get_raw_end();
                            let pruned_below = due.history().as_ref().map_or(0, |p| p.pruned_below);
                            emitted_ranges.walk(|first, last| {
                                last >= pruned_below && !dedup_window(&mut obs_seq, first, last, b).settled_in(&cut)
                            });
                        }
                    }

                    let settled = all.floor();
                    // The notifications every input has passed go: an unbounded
                    // window's advance comes from its keys below, not from them.
                    clean_up_notificator.for_each(&[&time_frontier, &lhs_frontier, &rhs_frontier], |_, _| {});
                    if gapped {
                        // Rule floor (same construction as the aggregations):
                        // gap-plus-tail complement of the accumulated
                        // safe_cut_off entitlement over the three-plane cut,
                        // real eos. The per-record sweep admits a record when
                        // its position is settled on the alpha plane; a
                        // position inside a stretch settled on all three planes
                        // is a fortiori alpha-settled, so everything the
                        // entitlement releases was admitted and emitted in this
                        // activation or earlier -- the drain is synchronous with
                        // the promise by the sweep's own gate.
                        // `all` as the due pass read it; eos fed by the data
                        // inputs only.
                        rule_floor.absorb(all.cut(named.eos()).settled_stretches(), |hi| {
                            release_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                        });
                        rule_floor.owed(all.drained()).downgrade(&mut caps);
                    } else {
                        // An unbounded window. A beta reaches back to the last
                        // alpha of its key below it, and a key the operator
                        // has not seen yet holds none: its first beta reaches
                        // the start of the trace. So while the right input can
                        // still deliver a beta, every time point's verdict can
                        // still be derived, and the held capability stays
                        // where it is. Once it can deliver none, only the
                        // stored betas derive verdicts, none at or below the
                        // last alpha of its key up to the read point: the last
                        // time point below the lowest live one, up to which
                        // everything is settled, so that alpha is final. A key
                        // that stores a beta and no alpha up to the read point
                        // holds the capability where it is; a key that stores
                        // none holds back nothing. The advance is clamped to
                        // the settled floor in every activation.
                        let beta_can_come = rhs_frontier.frontier().iter().any(|t| t.bounds().is_some());
                        if let Some(read) = settled.and_then(|floor| floor.checked_sub(1)).filter(|_| !beta_can_come) {
                            let mut bound = Some(read + 1);
                            for (_, pseq) in alphas.iter_mut().filter(|(_, pseq)| pseq.slot().is_some()) {
                                bound = bound.zip(pseq.has_gap(read)).map(|(bound, gap)| bound.min(gap));
                                if bound.is_none() {
                                    break;
                                }
                            }
                            if let Some(bound) = bound {
                                held_advance.notified(bound);
                            }
                        }
                        held_advance.apply(cap.as_mut(), settled);

                        if all.at_top() {
                            cap = None;
                        }
                    }
                    // Test builds: the held verdicts can still go out.
                    start.check_held_covered(caps.iter().chain(cap.iter()).map(|c| c.time()));

                    // Wedge probe (env-gated). Logs, per activation and
                    // per worker: whether this operator still HOLDS its
                    // capability and where the three input frontiers are. The
                    // hypothesis under test is that at wedge time one worker
                    // still holds an un-downgraded capability while its peer
                    // has already exited.
                    if crate::core::diag::diag().nucap {
                        // Log ONLY the suspicious state, not every activation:
                        // all three inputs drained (frontier empty => no more
                        // input can ever arrive) while this operator STILL
                        // holds its capability. If the wedge hypothesis is
                        // right, the surviving worker sits here forever.
                        let drained = time_frontier.frontier().is_empty()
                            && lhs_frontier.frontier().is_empty()
                            && rhs_frontier.frontier().is_empty();
                        if drained && cap.is_some() {
                            eprintln!(
                                "[NUCAP-STUCK {}] cap={:?} alphas={} (all inputs drained, capability retained)",
                                std::thread::current().name().unwrap_or("?"),
                                cap.as_ref().map(|c| c.time().clone()),
                                alphas.len(),
                            );
                        }
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}

/// NEXT's owed set. An output at time point t reads input at t + 1, so a
/// pending live stretch element `[p, q]` owes outputs over `[p - 1, q]` and
/// the open tail shifts down by one. No timestamp arithmetic is involved (the
/// horizon is one time point whatever the interval), so the window inversion
/// of the rule floors (`release_cut_off`) does not apply and would only add
/// its failure modes. The tail is kept forward-only by `floor_hwm`, raised
/// here: the input floor can still regress under stretch retirement.
///
/// Read from the raw elements, duplicates dropped, not from the merged live
/// stretches: `[3, 3]` and `[4, 4]` owe `[2, 3]` and `[3, 4]`, merged they
/// would owe `[2, 4]`. Written into `owed`, which it empties first.
fn next_owed(all: &SettledView, floor_hwm: &mut usize, owed: &mut OwedSet) {
    let open_floor = all.tail().map(|t| {
        *floor_hwm = t.saturating_sub(1).max(*floor_hwm);
        *floor_hwm
    });
    owed.clear();
    let mut previous: Option<&Run> = None;
    for element in all.stretch_elements() {
        // sorted, so equal elements are adjacent
        if previous == Some(element) {
            continue;
        }
        previous = Some(element);
        // NO hwm clamp on a BOUNDED claim (the 7bc8ec2b rule, second copy):
        // clamping raised lo to the tail floor, where the guard below then
        // discarded EVERY bounded claim whenever a tail existed, so a verdict
        // inside a live stretch fell into the waiver bucket and was stamped at
        // the tail (measured: 23 relabels at w4 on pf_straggler_mid). The hwm
        // is a TAIL argument.
        let lo = element.lo.saturating_sub(1);
        if open_floor.is_some_and(|f| lo >= f) {
            continue;
        }
        if lo <= element.hi {
            owed.push_guaranteed(TDataTime::covering(lo, element.hi));
        }
    }
    if let Some(floor) = open_floor {
        owed.push_guaranteed(TDataTime::open(floor));
    }
}

/// The time points of a record of NOT UNTIL's operands join `named`. Its
/// highest one ends the stream that the sweep and the rule floor read, so that
/// end lies above every time point a record delivered and the sweep reaches
/// every stored beta. The first time point of the record's stamp is not
/// enough: an operand that another operator derives delivers records under
/// range stamps, whose time points reach the top of the range.
pub(crate) fn name_record(named: &mut HighWater<DataInputs>, ranges: &[TransmissionRange]) {
    for r in ranges.iter().filter_map(TransmissionRange::time_points) {
        named.name_range(r.lo, r.hi);
    }
}

/// Verdict dedup for an operator that can RE-DERIVE ranges it already emitted
/// (see Finding 15 and `ElapsedSet::take_new`): keeps only the positions of
/// `vals` not yet emitted for `tuple`, recording them as emitted.
pub(crate) fn dedup_new_ranges(
    emitted: &mut DedupStore<AmortisedWalk>,
    tuple: &Valuation,
    vals: Vec<Range<usize>>,
) -> Vec<Range<usize>> {
    let ranges: Vec<TransmissionRange> = vals
        .iter()
        .filter(|r| r.start < r.end)
        .map(|r| {
            if r.end - r.start == 1 {
                TransmissionRange::Single(r.start)
            } else {
                TransmissionRange::Multiple(r.start, r.end - 1)
            }
        })
        .collect();
    emitted
        .dedup(tuple, ranges)
        .into_iter()
        .map(|tr| match tr {
            TransmissionRange::Single(a) => a..a + 1,
            TransmissionRange::Multiple(a, b) => a..b + 1,
        })
        .collect()
}

/// A new key of UNTIL (`until_finite`, `until_infinite`): these operators
/// convert the parked betas left at the end of the stream, so a due-window
/// visit converts a parked beta whose outcome is final instead of dropping it.
pub(crate) fn flushing_until_key(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
    let mut seq = init_overlap_free_partial_future(interval);
    seq.flushes_parked();
    seq
}

/// The keys of `until_finite` or `until_infinite` as a due pass visits them:
/// the verdicts each visit converts (`take_resolved`) join `resolved`, which
/// the operator emits in the activation of the visit, before its owed set or
/// held capability passes their time points.
pub(crate) struct TakingResolved<'a> {
    pub(crate) keys: &'a mut KeyedStore<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>>,
    pub(crate) resolved: &'a mut Vec<(Valuation, Vec<Range<usize>>)>,
}

impl DueStates<dyn OverlapFreePartialSequencesFuture> for TakingResolved<'_> {
    fn visit(
        &mut self,
        key: &Vec<Constant>,
        f: impl FnOnce(&mut (dyn OverlapFreePartialSequencesFuture + 'static)) -> bool,
    ) -> Option<bool> {
        let resolved = &mut *self.resolved;
        self.keys.visit(key, |state| {
            let keep = f(state);
            resolved.extend(state.take_resolved());
            keep
        })
    }
}

/// NEXT's owed set as it read the data and time frontiers itself before
/// `next_owed` read the view, frozen: the oracle of its test.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::types::TDataTime;
    use timely::progress::frontier::AntichainRef;

    pub(crate) fn next_owed(
        data_frontier: AntichainRef<'_, TDataTime>,
        time_frontier: AntichainRef<'_, TDataTime>,
        floor_hwm: &mut usize,
    ) -> Vec<TDataTime> {
        let mut owed: Vec<TDataTime> = Vec::new();
        let mut islands: Vec<(usize, usize)> = [data_frontier, time_frontier]
            .iter()
            .flat_map(|f| f.iter())
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi != usize::MAX)
            .collect();
        islands.sort_unstable();
        islands.dedup();
        let in_tail = [data_frontier, time_frontier]
            .iter()
            .flat_map(|f| f.iter())
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi == usize::MAX)
            .map(|(lo, _)| lo)
            .min();
        let open_floor = in_tail.map(|t| {
            let cand = t.saturating_sub(1).max(*floor_hwm);
            *floor_hwm = cand;
            cand
        });
        for (p, q) in islands {
            let lo = p.saturating_sub(1);
            if open_floor.is_some_and(|f| lo >= f) {
                continue;
            }
            if lo <= q {
                owed.push(TDataTime::covering(lo, q));
            }
        }
        if let Some(f) = open_floor {
            owed.push(TDataTime::open(f));
        }
        owed
    }
}

#[cfg(test)]
mod next_owed_tests {
    use super::{legacy, next_owed};
    use crate::progress::frontier_domain::antichains;
    use crate::progress::frontiers::{Frontiers, InputSet};
    use crate::progress::owed::OwedSet;
    use crate::progress::settled::TimedView;

    /// The owed set read from the view is the frozen one, element for
    /// element and in order, with the same high-water mark after, over every
    /// pair of data and time frontiers of at most two elements on 0..=6 and
    /// every mark in 0..8. One owed set is reused throughout.
    #[test]
    fn next_owed_is_the_frozen_owed_set() {
        let all_frontiers = antichains(6, 2);
        let mut all = TimedView::new();
        let mut owed = OwedSet::default();
        for data in &all_frontiers {
            for time in &all_frontiers {
                let ports = [data.borrow()];
                all.reread(Frontiers { time: time.borrow(), data: &ports }, InputSet::ALPHA);
                for hwm in 0..8 {
                    let (mut old_hwm, mut new_hwm) = (hwm, hwm);
                    let want = legacy::next_owed(data.borrow(), time.borrow(), &mut old_hwm);
                    next_owed(&all, &mut new_hwm, &mut owed);
                    assert_eq!(owed.guaranteed(), want, "data {data:?}, time {time:?}, hwm {hwm}");
                    assert_eq!(new_hwm, old_hwm);
                }
            }
        }
    }
}

#[cfg(test)]
mod taking_resolved_tests {
    use super::{flushing_until_key, TakingResolved};
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open};
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::due_clean::DueClean;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::state::store::KeyedStore;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TDataTime;
    use crate::types::TransmissionRange::Multiple;

    /// UNTIL [2,6] (`until_finite`) and [2,*) (`until_infinite`), the key of
    /// `until_due`'s `a_parked_beta_is_resolved_once_its_outcome_is_final`: a
    /// beta at 3 (ts 10) parked because its window's timestamps are unknown;
    /// the alphas at 1 and 2 arrive, then their timestamps, without an event
    /// that reaches the key. The due pass whose visit settles what its
    /// conversion reads hands the verdicts the visit converts to the
    /// operator, which emits them in that activation, and leaves none for the
    /// end-of-stream flush.
    #[test]
    fn a_due_pass_hands_out_the_verdicts_its_visits_convert() {
        for interval in [TimeInterval::new(2, TS::new(6)), TimeInterval::new(2, TS::INFINITY)] {
            let mut due = DueClean::new(interval);
            let mut keys = KeyedStore::new(true);
            let mut obs = ObservationSequence::init();
            let (key, tuple) = (vec![Int(7)], vec![Int(7), Int(0)]);
            obs.insert(0, 0);
            obs.insert(3, 10);
            let window = keys.upsert(&key, || flushing_until_key(interval), |seq, _| {
                assert!(seq.insert_beta(&tuple, 3, &mut obs).is_empty());
                let res = seq.insert_alpha(vec![Multiple(1, 2)], &mut obs);
                assert!(res.iter().all(|(_, v)| v.is_empty()));
                obs.insert(1, 5);
                obs.insert(2, 6);
                obs.insert(4, 20);
                seq.key_window(&mut obs)
            });
            for tp in 0..=4 {
                due.register_time(&TDataTime::TimePoint(tp));
            }
            due.file(key, window);
            // the hole above the alphas settles too
            let mut resolved = Vec::new();
            let f = frontier(&[open(5)]);
            due.clean_frontiers(&[f.borrow()], &mut TakingResolved { keys: &mut keys, resolved: &mut resolved }, &mut obs);
            assert_eq!(resolved, vec![(tuple.clone(), vec![1..3])], "{interval:?}");
            keys.for_each_mut(|_, seq| {
                assert!(seq.flush_parked(&mut obs).iter().all(|(_, v)| v.is_empty()), "{interval:?}");
            });
        }
    }
}
