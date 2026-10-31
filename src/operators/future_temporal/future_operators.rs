use crate::operators::quantifiers::dedup_store::{AmortisedWalk, DedupStore};
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Timestamp;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::types::{OperatorOptions, Valuation, TDataTime, TransmissionRange};
use crate::types::TDataTime::TimePoint;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::due_clean::DueStates;
use crate::operators::skipped_sweep::check_skipped_sweep;
use crate::operators::start_rule::StartRule;
use crate::operators::temporal_shared_functions::step_selector;
use crate::core::high_water::{DataInputs, HighWater};
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::Run;
use crate::progress::frontiers::{Frontiers, InputSet, Port};
use crate::operators::framework::{Aggregate, AggregateWindow, DatedOrder, EndPath, Entitlement, Eos, EosGate, FromStart, FutureProgress, HeldProgress, HeldRead, HoldingAggregate, RuleFloorProgress, SweepMode, TailProgress, TemporalOp, TimePath, Verdicts, VisitOrder, WalkRule};
use crate::operators::future_temporal::until_family::Until;
use crate::operators::future_temporal::eventually_family::Eventually;
use crate::operators::future_temporal::not_until_family::NotUntil;
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::progress::time_message::TimeMessage;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::state::store::KeyedStore;
use crate::timeunits::TimeInterval;

pub trait FutureOperators<'scope, T: Timestamp> {
    fn until(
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

    fn eventually(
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

    /// `result_var <- agg_f term; group_by ((NOT self) UNTIL_interval rhs)`:
    /// NOT UNTIL's family read for where each valuation of the right operand
    /// holds, each C's reach told once, into a `HoldingAggregate` with the
    /// future rule. The operands come partitioned as for the other grouped
    /// temporal aggregations (`distribute_agg`).
    #[allow(clippy::too_many_arguments)]
    fn neg_until_agg(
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
}

impl<'scope> FutureOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    /// UNTIL over `interval`, bounded or not.
    ///
    /// A bounded window releases by its rule floor. Under tp = ts the
    /// per-time-message sweep and the agenda that steers it are skipped (see
    /// `skipped_sweep`); test builds still run the sweep and check that it
    /// would not have changed a key. A timestamp is filed with the due windows
    /// after the sweep.
    ///
    /// A window without an end holds its capability and advances it as far as
    /// the settled set and the keys' gaps allow (`HeldProgress::advancing`).
    /// Every key is swept at every time message from a start above 0, without
    /// an agenda; a timestamp is filed with the due windows before the sweep.
    ///
    /// Either way the due visit's conversions go out with the activation, and
    /// at the end of the stream the parked betas left are converted before the
    /// downgrade, under what the operator held.
    fn until(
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
        let bounded = !interval.is_infinite();
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = if bounded {
            TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() }
        } else {
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAlways, agenda: false }
        };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::BeforeFlush, eos: EosGate::WhileHeld };
        let obs = ObservationSequence::new(options.lookup());

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until",
            move |capability, _| {
                let family = Until::new(interval, rhs_key, true);
                let due = family.due();
                let progress = if bounded {
                    FutureProgress::Floor(RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff))
                } else {
                    FutureProgress::Held(HeldProgress::advancing(capability, HeldRead::Notified))
                };
                let mut op = TemporalOp::new("until", family, due, path, end, obs, Verdicts, progress);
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
        // An unbounded window has no bounded downward reach, so it holds its
        // capability: it releases up to the keys' lowest gap and advances to it
        // (`HeldRead::Released`), and releases everything at the end of the
        // stream; it keeps no agenda.
        let bounded = !interval.is_infinite();
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key. Many keys fold into
        // one group's aggregate, so SUM and AVG visit every key in the map's
        // order (`Aggregate::order_sensitive`). A timestamp is filed with the
        // due windows after the sweep.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda: bounded && !options.tp_eq_ts() };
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
            "Until Aggregation",
            move |capability, _| {
                // The keys keep their parked betas (no flush): a position's
                // aggregate is released once its whole window is settled.
                let family = Until::new(interval, rhs_key, false);
                let due = family.due();
                // DUAL EROSION: over a settled stretch [s, e] a parked position
                // is final when its whole window lies at or below e.
                let window = if bounded { AggregateWindow::Future { b: interval.get_raw_end() } } else { AggregateWindow::Unbounded };
                let sink = Aggregate::new(agg_f, group_key, term_index, window, false, None);
                // A bounded window: the owed set is the complement of what the
                // erosion released, so the floor passes a position only in the
                // activation that emitted its parked verdicts.
                let progress = if bounded {
                    FutureProgress::Floor(RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::Released))
                } else {
                    FutureProgress::Held(HeldProgress::advancing(capability, HeldRead::Released))
                };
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

    /// EVENTUALLY over `interval`, bounded or not. Outside tp = ts the time
    /// messages of an activation are swept once, over the hull of their bands,
    /// after all of them named their timestamps (`SweepMode::Activation`).
    ///
    /// A bounded window releases by its rule floor. Under tp = ts a beta's
    /// whole window [j-b, j-a] is known when it arrives and is emitted then, so
    /// a time event cannot add to any key (no window is incomplete; a beta
    /// parks only when j < a, and then for good). The per-time-event sweep and
    /// the agenda that steers it are skipped (see `skipped_sweep`); the time
    /// path keeps the trace domain, the clean-up registration and the
    /// rule-floor release (the downgrade reads the frontiers, not the sweep).
    /// Test builds still run the sweep and check that it would not have
    /// changed a key.
    ///
    /// A window without an end holds its capability (`HeldProgress`): a beta at
    /// any later time point can still satisfy any earlier position. [a,*),
    /// a > 0, sweeps the keys of its agenda at every sweep, which
    /// leaves out the complete ones (`WalkRule::Filed`); [0,*) has no sweep.
    /// Under tp = ts a beta's window reaches back to the start of the trace
    /// and is known when it arrives, so the sweep is skipped there too
    /// (checked in test builds).
    ///
    /// Either way, under tp = ts a verdict below the trace's lowest known time
    /// point waits (`FromStart`).
    fn eventually(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let bounded = !interval.is_infinite();
        let tp_eq_ts = options.tp_eq_ts();
        let sweep = if tp_eq_ts { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Activation };
        let path = if bounded {
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !tp_eq_ts }
        } else if interval.get_start() > 0 {
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::Filed, agenda: !tp_eq_ts }
        } else {
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAlways, agenda: false }
        };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());

        let output_stream =
            self.future_binary_frontier(time_stream, Pipeline, Pipeline, "Eventually", move |capability, _info| {
                let family = Eventually::new(interval, tp_eq_ts);
                let due = family.due();
                let progress = if bounded {
                    FutureProgress::Floor(RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff))
                } else {
                    FutureProgress::Held(HeldProgress::new(capability))
                };
                let mut op = TemporalOp::new("eventually", family, due, path, end, obs, FromStart::new(), progress);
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
        // None for every time point), so it holds its capability, and releases
        // every aggregate at the end of the stream. Its agenda, from a start
        // above 0, leaves out the complete keys (`WalkRule::Filed`). Outside
        // tp = ts the time messages of an activation are swept once, over the
        // hull of their bands (`SweepMode::Activation`).
        let bounded = !interval.is_infinite();
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`; test builds still run the sweep and
        // check that it would not have changed a key), and a verdict below the
        // trace's lowest known time point waits before it is aggregated (the
        // aggregate's start rule). A timestamp is filed with the due windows
        // before the sweep. Many keys fold into one group's aggregate, so SUM
        // and AVG visit every key in the map's order.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Activation };
        let completes = !bounded && interval.get_start() > 0;
        let walk = if completes { WalkRule::Filed } else { WalkRule::FullAtZero };
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep, walk, agenda: (bounded || completes) && !options.tp_eq_ts() };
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

        let output_stream = self.future_binary_frontier(time_stream, Pipeline, Pipeline, "Eventually Aggregation", move |capability, _info| {
            let family = Eventually::aggregating(interval);
            let due = family.due();
            let window = if bounded { AggregateWindow::Future { b: interval.get_raw_end() } } else { AggregateWindow::Unbounded };
            let sink = Aggregate::new(agg_f, group_key, term_index, window, false, Some(StartRule::new()));
            // A bounded window: the rule floor over the settled stretches, eos
            // from the time input. It is published after the release, the
            // islands emission and the drained flush have run, so what stays
            // parked sits below a live stretch whose own bounded claim covers it.
            let progress = if bounded {
                FutureProgress::Floor(RuleFloorProgress::new(capability, interval, Eos::Time, Entitlement::CutOff))
            } else {
                FutureProgress::Held(HeldProgress::new(capability))
            };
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

    fn neg_until(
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
                // A bounded window: the rule floor over the three-plane cut, eos
                // fed by the data records. The resolve admits a record when its
                // position is settled on the alpha plane, and a position inside a
                // stretch settled on all three planes is so a fortiori, so
                // everything the entitlement releases was emitted in this
                // activation or earlier. An unbounded window can be discharged by
                // a witness arbitrarily far ahead, so it holds its capability,
                // and advances it once the right input can deliver no more betas.
                let progress = if interval.is_infinite() {
                    FutureProgress::Held(HeldProgress::advancing(capability, HeldRead::BetasDrained))
                } else {
                    FutureProgress::Floor(RuleFloorProgress::new(capability, interval, Eos::Data, Entitlement::CutOff))
                };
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

    fn neg_until_agg(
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
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        let group_by_indices = get_group_by_indices(rhs_attrs, &group_by);
        let term_index = get_term_index(rhs_attrs, term).expect("the term is a variable of the right operand");
        let mut attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        attrs.insert(0, result_var);
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);
        let b = (!interval.is_infinite()).then(|| interval.get_raw_end());
        // As NOT UNTIL's operator, the family read for membership: the resolve
        // tells each C's reach once everything below it is complete.
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAtZero, agenda: true };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Until Aggregation",
            move |capability, _| {
                let family = NotUntil::membership(interval, rhs_key);
                let due = family.due();
                let sink = HoldingAggregate::future(agg_f, group_key, term_index, b);
                // Every aggregate still to come lies at or above what the sink
                // released: the open tail from there is owed.
                let progress = TailProgress::new(capability);
                let mut op = TemporalOp::new("neg_until_agg", family, due, path, end, obs, sink, progress);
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
        (attrs, output_stream)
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

/// A new key of UNTIL (`until`, either window): these operators
/// convert the parked betas left at the end of the stream, so a due-window
/// visit converts a parked beta whose outcome is final instead of dropping it.
pub(crate) fn flushing_until_key(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
    let mut seq = init_overlap_free_partial_future(interval);
    seq.flushes_parked();
    seq
}

/// The keys of `until` as a due pass visits them:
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

    /// UNTIL [2,6] and [2,*) (`until`), the key of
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
