//! Twin runs: an operator and its twin (the closure it replaces, kept under
//! `cfg(test)`) fed the same script, wired as the dataflow constructor wires
//! them, so that the two can be compared message by message.
//!
//! A script is a sequence of steps (a timestamp, a fact on a data port, the
//! completion of a prefix of time points), each followed by some worker steps;
//! it can deliver what a run across workers delivers: a fact before its time
//! point's timestamp, and frontier advances one by one or coalesced. A run
//! records, per worker and per script step, every output message (its
//! capability time and its payload, in order) and the output frontier after
//! the step, and a last entry for the run to its end ([`run_twin`]). At one
//! worker the trace is deterministic, so two operators are equal exactly when
//! their traces are; across workers only the verdicts are compared
//! ([`verdicts`]). A failing script is shrunk to a small one that still fails
//! ([`shrink`]).

use std::cell::RefCell;
use std::rc::Rc;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
use timely::dataflow::operators::{Inspect, Probe};

use crate::operators::future_temporal::future_operators::FutureOperators;
use crate::operators::past_temporal::past_operators::PastOperators;
use crate::operators::relational::relational_operators::RelationalOperators;
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::progress::frontiers::Port;
use crate::timeunits::TimeInterval;
use crate::types::DistributeOperator::{Relational, Temporal};
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TDataTime::TimePoint;
use crate::types::{
    default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime, TransmissionRange,
    TransmissionType,
};

/// One step of a twin script.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TwinStep {
    /// A time point's timestamp.
    Time(usize, usize),
    /// A fact at a time point, on a data port.
    Fact(Port, usize, Vec<i64>),
    /// Every time point up to this one is complete.
    Complete(usize),
}

/// The operators a twin script can drive.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TwinOperator {
    /// `ONCE interval x`: one data port (alpha).
    OnceFinite(TimeInterval),
    /// `ONCE interval x` with an unbounded interval.
    OnceInfinite(TimeInterval),
    /// `x SINCE interval x`: the alpha and the beta port.
    SinceFinite(TimeInterval),
    /// The closure `since_finite` replaced.
    SinceFiniteLegacy(TimeInterval),
    /// `x SINCE interval x` with an unbounded interval.
    SinceInfinite(TimeInterval),
    /// The closure `since_infinite` replaced.
    SinceInfiniteLegacy(TimeInterval),
    /// `(NOT x) SINCE interval x`: the alpha and the beta port.
    NotSince(TimeInterval),
    /// The closure `neg_since` replaced.
    NotSinceLegacy(TimeInterval),
    /// `(NOT x) UNTIL interval x`, bounded: the alpha and the beta port.
    NotUntil(TimeInterval),
    /// The closure the bounded `neg_until` replaced.
    NotUntilClosure(TimeInterval),
    /// `EVENTUALLY interval x`, bounded: one data port (alpha).
    EventuallyFinite(TimeInterval),
    /// The closure `eventually_finite` replaced.
    EventuallyFiniteLegacy(TimeInterval),
    /// `AGG x; (x SINCE interval x)`: the alpha and the beta port.
    SinceAgg(TimeInterval, AggFunc),
    /// The closure `since_agg` replaced.
    SinceAggLegacy(TimeInterval, AggFunc),
    /// `AGG x; ONCE interval x`: one data port (alpha).
    OnceAgg(TimeInterval, AggFunc),
    /// The closure `once_agg` replaced.
    OnceAggLegacy(TimeInterval, AggFunc),
    /// `AGG x; (x UNTIL interval x)`: the alpha and the beta port.
    UntilAgg(TimeInterval, AggFunc),
    /// The closure the bounded `until_agg` replaced.
    UntilAggClosure(TimeInterval, AggFunc),
    /// `AGG x; EVENTUALLY interval x`: one data port (alpha).
    EventuallyAgg(TimeInterval, AggFunc),
    /// The closure the bounded `eventually_agg` replaced.
    EventuallyAggClosure(TimeInterval, AggFunc),
    /// `x AND NOT x`, the keyed store: the alpha and the beta port.
    AntiJoin,
    /// The closure `anti_join` replaced.
    AntiJoinLegacy,
    /// `x AND NOT x`, both halves of a key in one entry.
    AntiJoinEqual,
    /// The closure `anti_join_equal_attrs` replaced.
    AntiJoinEqualLegacy,
    /// `x AND NOT x` on a LETPAST cycle, the keyed store, wired off a loop.
    AntiJoinLetPast,
    /// The closure `anti_join_let_past` replaced.
    AntiJoinLetPastLegacy,
    /// `x AND NOT x` on a LETPAST cycle, the paired store, wired off a loop.
    AntiJoinEqualLetPast,
    /// The closure `anti_join_equal_attrs_let_past` replaced.
    AntiJoinEqualLetPastLegacy,
    /// `x AND y`, no shared variable: the alpha and the beta port.
    CrossProduct,
    /// The closure `cross_product` replaced.
    CrossProductLegacy,
    /// `x AND y` on a LETPAST cycle, wired off a loop.
    CrossProductLetPast,
    /// The closure `cross_product_let_past` replaced.
    CrossProductLetPastLegacy,
    /// `x UNTIL interval x`, bounded: the alpha and the beta port.
    UntilFinite(TimeInterval),
    /// The closure `until_finite` replaced.
    UntilFiniteLegacy(TimeInterval),
}

impl TwinOperator {
    /// The data ports a script for this operator feeds.
    pub(crate) fn ports(self) -> &'static [Port] {
        match self {
            TwinOperator::OnceFinite(_)
            | TwinOperator::OnceInfinite(_)
            | TwinOperator::OnceAgg(..)
            | TwinOperator::OnceAggLegacy(..)
            | TwinOperator::EventuallyAgg(..)
            | TwinOperator::EventuallyAggClosure(..)
            => &[Port::Alpha],
            TwinOperator::SinceFinite(_)
            | TwinOperator::SinceFiniteLegacy(_)
            | TwinOperator::SinceInfinite(_)
            | TwinOperator::SinceInfiniteLegacy(_)
            | TwinOperator::NotSince(_)
            | TwinOperator::NotSinceLegacy(_)
            | TwinOperator::NotUntil(_)
            | TwinOperator::NotUntilClosure(_)
            | TwinOperator::SinceAgg(..)
            | TwinOperator::SinceAggLegacy(..)
            | TwinOperator::UntilAgg(..)
            | TwinOperator::UntilAggClosure(..)
            | TwinOperator::AntiJoin
            | TwinOperator::AntiJoinLegacy
            | TwinOperator::AntiJoinEqual
            | TwinOperator::AntiJoinEqualLegacy
            | TwinOperator::AntiJoinLetPast
            | TwinOperator::AntiJoinLetPastLegacy
            | TwinOperator::AntiJoinEqualLetPast
            | TwinOperator::AntiJoinEqualLetPastLegacy
            | TwinOperator::CrossProduct
            | TwinOperator::CrossProductLegacy
            | TwinOperator::CrossProductLetPast
            | TwinOperator::CrossProductLetPastLegacy
            | TwinOperator::UntilFinite(_)
            | TwinOperator::UntilFiniteLegacy(_) => {
                &[Port::Alpha, Port::Beta]
            }
            TwinOperator::EventuallyFinite(_) | TwinOperator::EventuallyFiniteLegacy(_) => &[Port::Alpha],
        }
    }
}

/// What a worker's output did during one script step.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StepOutput {
    /// Every output message, in order: its capability time and its payload.
    pub messages: Vec<(TDataTime, Vec<TransmissionType>)>,
    /// The output frontier after the step.
    pub frontier: Vec<TDataTime>,
}

/// Per worker, the output of every script step, then of the run to its end.
pub(crate) type Trace = Vec<Vec<StepOutput>>;

/// Runs `op` over `script` at `workers` workers. Worker 0 gives each timestamp
/// and fact; every worker advances its capabilities at a completion (to the
/// open tail above it) and steps `after` times after each step (0 puts the step
/// into one activation with the next); then the inputs close and the workers
/// run to the end. Returns the trace, or the error of a panicking worker.
pub(crate) fn run_twin(op: TwinOperator, script: &[(TwinStep, usize)], workers: usize) -> Result<Trace, String> {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    let script = script.to_vec();
    let guards = timely::execute(timely::Config::process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let attrs = vec!["x".to_string()];
        let log: Rc<RefCell<Vec<(TDataTime, Vec<TransmissionType>)>>> = Rc::new(RefCell::new(Vec::new()));
        let seen = log.clone();
        let ((mut alpha_input, mut cap_alpha), (mut beta_input, mut cap_beta), (mut time_input, mut cap_time), probe) =
            worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                let (alpha_input, alpha_stream) = scope.new_unordered_input::<TransmissionType>();
                let (beta_input, beta_stream) = scope.new_unordered_input::<TransmissionType>();
                let out = match op {
                    TwinOperator::OnceFinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        // The beta input is not read; it only closes.
                        drop(beta_stream);
                        alpha.once_finite(time_stream.broadcast(), &attrs, interval, default_options()).1
                    }
                    TwinOperator::OnceInfinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        drop(beta_stream);
                        alpha.once_infinite(time_stream.broadcast(), &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceFinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.since_finite(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceFiniteLegacy(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.since_finite_legacy(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceInfinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.since_infinite(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceInfiniteLegacy(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.since_infinite_legacy(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotSince(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_since(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotSinceLegacy(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_since_legacy(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotUntil(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_until(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotUntilClosure(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_until_closure(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .since_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::SinceAggLegacy(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .since_agg_legacy(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::OnceAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.once_agg(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::OnceAggLegacy(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.once_agg_legacy(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::UntilAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .until_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::UntilAggClosure(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .until_agg_closure(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::EventuallyAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.eventually_agg(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::EventuallyAggClosure(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.eventually_agg_closure(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::AntiJoin => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.anti_join(beta, &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinLegacy => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.anti_join_legacy(beta, &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinEqual => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.anti_join_equal_attrs(beta, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinEqualLegacy => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.anti_join_equal_attrs_legacy(beta, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinLetPast => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        alpha.anti_join_let_past(beta, time_stream.broadcast(), &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinLetPastLegacy => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        alpha.anti_join_let_past_legacy(beta, time_stream.broadcast(), &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinEqualLetPast => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        alpha.anti_join_equal_attrs_let_past(beta, time_stream.broadcast(), &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinEqualLetPastLegacy => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        alpha.anti_join_equal_attrs_let_past_legacy(beta, time_stream.broadcast(), &attrs, default_options()).1
                    }
                    TwinOperator::CrossProduct => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.cross_product(beta, &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::CrossProductLegacy => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.cross_product_legacy(beta, &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::CrossProductLetPast => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        alpha.cross_product_let_past(beta, time_stream.broadcast(), &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::CrossProductLetPastLegacy => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        alpha.cross_product_let_past_legacy(beta, time_stream.broadcast(), &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::UntilFinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.until_finite(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::UntilFiniteLegacy(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha
                            .until_finite_legacy(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options())
                            .1
                    }
                    TwinOperator::EventuallyFinite(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        drop(beta_stream);
                        alpha.eventually_finite(time_stream.broadcast(), &attrs, interval, default_options()).1
                    }
                    TwinOperator::EventuallyFiniteLegacy(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        drop(beta_stream);
                        alpha.eventually_finite_legacy(time_stream.broadcast(), &attrs, interval, default_options()).1
                    }
                };
                let (probe, _out) =
                    out.inspect_batch(move |time, data| seen.borrow_mut().push((time.clone(), data.to_vec()))).probe();
                (alpha_input, beta_input, time_input, probe)
            });
        let mut trace = Vec::new();
        let record = |frontier: Vec<TDataTime>| StepOutput { messages: log.borrow_mut().drain(..).collect(), frontier };
        for (step, after) in &script {
            match step {
                TwinStep::Time(tp, ts) if worker.index() == 0 => {
                    time_input.activate().session(&cap_time.delayed(&TimePoint(*tp))).give(*ts);
                }
                TwinStep::Fact(port, tp, values) if worker.index() == 0 => {
                    let fact: Vec<Constant> = values.iter().map(|v| Int(*v)).collect();
                    let (input, cap) = match port {
                        Port::Alpha => (&mut alpha_input, &cap_alpha),
                        Port::Beta => (&mut beta_input, &cap_beta),
                    };
                    input
                        .activate()
                        .session(&cap.delayed(&TimePoint(*tp)))
                        .give((fact, vec![TransmissionRange::Single(*tp)]));
                }
                TwinStep::Complete(tp) => {
                    cap_time.downgrade(&TDataTime::open(tp + 1));
                    cap_alpha.downgrade(&TDataTime::open(tp + 1));
                    cap_beta.downgrade(&TDataTime::open(tp + 1));
                }
                _ => {}
            }
            for _ in 0..*after {
                worker.step();
            }
            trace.push(record(probe.with_frontier(|f| f.to_vec())));
        }
        drop((cap_alpha, cap_beta, cap_time));
        while !probe.done() {
            worker.step();
        }
        trace.push(record(probe.with_frontier(|f| f.to_vec())));
        send.send((worker.index(), trace)).unwrap();
    })?;
    for r in guards.join() {
        r?;
    }
    let mut traces: Vec<(usize, Vec<StepOutput>)> = recv.into_iter().collect();
    traces.sort_by_key(|(index, _)| *index);
    Ok(traces.into_iter().map(|(_, trace)| trace).collect())
}

/// The verdicts of a trace, over all workers and steps: sorted (tp, tuple).
pub(crate) fn verdicts(trace: &Trace) -> Vec<(usize, Vec<Constant>)> {
    let mut out: Vec<(usize, Vec<Constant>)> = trace
        .iter()
        .flatten()
        .flat_map(|step| &step.messages)
        .flat_map(|(_, payload)| payload)
        .flat_map(|(tuple, ranges)| flatten_transmission_ranges(ranges.clone()).into_iter().map(move |tp| (tp, tuple.clone())))
        .collect();
    out.sort();
    out
}

/// The first place two traces differ, or `None` when they are equal.
pub(crate) fn first_difference(a: &Trace, b: &Trace) -> Option<String> {
    if a.len() != b.len() {
        return Some(format!("{} workers against {}", a.len(), b.len()));
    }
    for (w, (wa, wb)) in a.iter().zip(b).enumerate() {
        for (i, (sa, sb)) in wa.iter().zip(wb).enumerate() {
            if sa != sb {
                return Some(format!("worker {w}, step {i}: {sa:?} against {sb:?}"));
            }
        }
        if wa.len() != wb.len() {
            return Some(format!("worker {w}: {} steps against {}", wa.len(), wb.len()));
        }
    }
    None
}

/// A random script over at most `max_tps` time points for an operator with
/// data ports `ports`. Timestamps rise with gaps (and repeat); each time point
/// has a few facts with values in 0..3 on each port; a timestamp can come
/// after facts of later time points, and completions come one by one or
/// coalesced, the last one always.
pub(crate) fn random_script(seed: u64, ports: &[Port], max_tps: usize) -> Vec<(TwinStep, usize)> {
    let mut rng = StdRng::seed_from_u64(seed);
    let tps = rng.random_range(1..=max_tps);
    let mut ts = rng.random_range(0..3);
    let mut pending: Vec<TwinStep> = Vec::new();
    let mut steps: Vec<(TwinStep, usize)> = Vec::new();
    for tp in 0..tps {
        if tp > 0 {
            ts += [0, 0, 1, 1, 2, 3, 7][rng.random_range(0..7)];
        }
        let mut here = vec![TwinStep::Time(tp, ts)];
        for &port in ports {
            for _ in 0..rng.random_range(0..3) {
                here.push(TwinStep::Fact(port, tp, vec![rng.random_range(0..3)]));
            }
        }
        // A timestamp can wait until a later time point's facts are given.
        if rng.random_bool(0.3) {
            pending.push(here.remove(0));
        }
        while !here.is_empty() {
            let step = here.remove(rng.random_range(0..here.len()));
            steps.push((step, rng.random_range(0..3)));
        }
        if rng.random_bool(0.5) {
            for step in pending.drain(..) {
                steps.push((step, rng.random_range(0..3)));
            }
            if rng.random_bool(0.7) {
                steps.push((TwinStep::Complete(tp), rng.random_range(0..3)));
            }
        }
    }
    for step in pending.drain(..) {
        steps.push((step, rng.random_range(0..3)));
    }
    steps.push((TwinStep::Complete(tps - 1), 1));
    steps
}

/// Shrinks a script on which `fails` holds to a smaller one on which it still
/// holds: drops a time point (its timestamp and facts), a fact or a completion
/// (but the last), lowers a fact's value and the worker steps after a step,
/// as long as one of these keeps `fails`.
pub(crate) fn shrink(
    mut script: Vec<(TwinStep, usize)>,
    fails: impl Fn(&[(TwinStep, usize)]) -> bool,
) -> Vec<(TwinStep, usize)> {
    assert!(fails(&script), "shrink: the script does not fail");
    loop {
        let candidates = smaller(&script);
        match candidates.into_iter().find(|c| fails(c)) {
            Some(c) => script = c,
            None => return script,
        }
    }
}

/// The one-move reductions of `script`, smallest first.
fn smaller(script: &[(TwinStep, usize)]) -> Vec<Vec<(TwinStep, usize)>> {
    let mut out = Vec::new();
    let last_complete = script.iter().rposition(|(s, _)| matches!(s, TwinStep::Complete(_)));
    let mut tps: Vec<usize> = script
        .iter()
        .filter_map(|(s, _)| match s {
            TwinStep::Time(tp, _) => Some(*tp),
            _ => None,
        })
        .collect();
    tps.dedup();
    for tp in tps {
        out.push(
            script
                .iter()
                .filter(|(s, _)| !matches!(s, TwinStep::Time(t, _) | TwinStep::Fact(_, t, _) if *t == tp))
                .cloned()
                .collect(),
        );
    }
    for i in 0..script.len() {
        let removable = match &script[i].0 {
            TwinStep::Fact(..) => true,
            TwinStep::Complete(_) => Some(i) != last_complete,
            TwinStep::Time(..) => false,
        };
        if removable {
            let mut c = script.to_vec();
            c.remove(i);
            out.push(c);
        }
    }
    for i in 0..script.len() {
        if let TwinStep::Fact(port, tp, values) = &script[i].0 {
            if values.iter().any(|v| *v > 0) {
                let mut c = script.to_vec();
                c[i].0 = TwinStep::Fact(*port, *tp, values.iter().map(|v| (v - 1).max(0)).collect());
                out.push(c);
            }
        }
        if script[i].1 > 0 {
            let mut c = script.to_vec();
            c[i].1 -= 1;
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timeunits::TS;

    fn operators() -> [TwinOperator; 4] {
        [
            TwinOperator::OnceFinite(TimeInterval::new(0, TS::new(2))),
            TwinOperator::OnceFinite(TimeInterval::new(1, TS::new(3))),
            TwinOperator::OnceInfinite(TimeInterval::new(2, TS::INFINITY)),
            TwinOperator::SinceFinite(TimeInterval::new(0, TS::new(3))),
        ]
    }

    /// The harness against itself: two runs of the same operator on the same
    /// script give the same trace at one worker and the same verdicts at one,
    /// two and four, and every run ends.
    #[test]
    fn an_operator_is_its_own_twin() {
        for op in operators() {
            assert_twins(op, op, 12);
            let trace = run_twin(op, &random_script(0, op.ports(), 6), 1).unwrap();
            assert!(trace[0].last().unwrap().frontier.is_empty(), "the run ends: {op:?}");
            let script = random_script(1, op.ports(), 6);
            let one = verdicts(&run_twin(op, &script, 1).unwrap());
            assert_eq!(one, verdicts(&run_twin(op, &script, 2).unwrap()), "{op:?} at 1 and 2 workers");
        }
    }

    /// `new` against its twin `old` on `scripts` random scripts: equal traces
    /// at one worker, equal verdicts at two and four. A mismatch at one worker
    /// is shrunk before it is reported.
    fn assert_twins(new: TwinOperator, old: TwinOperator, scripts: u64) {
        let differ = |script: &[(TwinStep, usize)]| {
            first_difference(&run_twin(new, script, 1).unwrap(), &run_twin(old, script, 1).unwrap())
        };
        let mut seen = 0;
        for seed in 0..scripts {
            let script = random_script(seed, new.ports(), 8);
            seen += verdicts(&run_twin(new, &script, 1).unwrap()).len();
            if let Some(difference) = differ(&script) {
                let small = shrink(script, |s| differ(s).is_some());
                panic!("{new:?} against {old:?}: {difference}; shrunk script {small:?}");
            }
            for workers in [2, 4] {
                assert_eq!(
                    verdicts(&run_twin(new, &script, workers).unwrap()),
                    verdicts(&run_twin(old, &script, workers).unwrap()),
                    "{new:?} against {old:?} at {workers} workers, script {script:?}"
                );
            }
        }
        // The scripts must reach the operator's verdicts, not only its silence.
        assert!(4 * seen >= scripts as usize, "{new:?}: the scripts gave {seen} verdicts");
    }

    #[test]
    fn eventually_finite_matches_its_twin() {
        for (a, b) in [(0, 0), (0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            assert_twins(TwinOperator::EventuallyFinite(interval), TwinOperator::EventuallyFiniteLegacy(interval), 40);
        }
    }

    #[test]
    fn until_finite_matches_its_twin() {
        for (a, b) in [(0, 0), (0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            assert_twins(TwinOperator::UntilFinite(interval), TwinOperator::UntilFiniteLegacy(interval), 40);
        }
    }

    #[test]
    fn since_finite_matches_its_twin() {
        for (a, b) in [(0, 0), (0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            assert_twins(TwinOperator::SinceFinite(interval), TwinOperator::SinceFiniteLegacy(interval), 40);
        }
    }

    #[test]
    fn since_infinite_matches_its_twin() {
        for a in [0, 2] {
            let interval = TimeInterval::new(a, TS::INFINITY);
            assert_twins(TwinOperator::SinceInfinite(interval), TwinOperator::SinceInfiniteLegacy(interval), 40);
        }
    }

    #[test]
    fn neg_since_matches_its_twin() {
        for (a, b) in [(0, 0), (0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            assert_twins(TwinOperator::NotSince(interval), TwinOperator::NotSinceLegacy(interval), 40);
        }
        for a in [0, 2] {
            let interval = TimeInterval::new(a, TS::INFINITY);
            assert_twins(TwinOperator::NotSince(interval), TwinOperator::NotSinceLegacy(interval), 40);
        }
    }

    #[test]
    fn neg_until_matches_its_twin() {
        for (a, b) in [(0, 0), (0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            assert_twins(TwinOperator::NotUntil(interval), TwinOperator::NotUntilClosure(interval), 40);
        }
    }

    /// The aggregations' windows: bounded from 0 and above, and unbounded.
    fn aggregation_windows() -> [TimeInterval; 5] {
        [
            TimeInterval::new(0, TS::new(2)),
            TimeInterval::new(1, TS::new(3)),
            TimeInterval::new(2, TS::new(5)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(2, TS::INFINITY),
        ]
    }

    #[test]
    fn since_agg_matches_its_twin() {
        for interval in aggregation_windows() {
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_twins(TwinOperator::SinceAgg(interval, agg), TwinOperator::SinceAggLegacy(interval, agg), 24);
            }
        }
    }

    #[test]
    fn once_agg_matches_its_twin() {
        for interval in aggregation_windows() {
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_twins(TwinOperator::OnceAgg(interval, agg), TwinOperator::OnceAggLegacy(interval, agg), 24);
            }
        }
    }

    #[test]
    fn until_agg_matches_its_twin() {
        for (a, b) in [(0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_twins(TwinOperator::UntilAgg(interval, agg), TwinOperator::UntilAggClosure(interval, agg), 30);
            }
        }
    }

    #[test]
    fn eventually_agg_matches_its_twin() {
        for (a, b) in [(0, 2), (1, 3), (2, 5)] {
            let interval = TimeInterval::new(a, TS::new(b));
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_twins(TwinOperator::EventuallyAgg(interval, agg), TwinOperator::EventuallyAggClosure(interval, agg), 30);
            }
        }
    }

    #[test]
    fn anti_join_matches_its_twin() {
        assert_twins(TwinOperator::AntiJoin, TwinOperator::AntiJoinLegacy, 60);
    }

    #[test]
    fn anti_join_equal_attrs_matches_its_twin() {
        assert_twins(TwinOperator::AntiJoinEqual, TwinOperator::AntiJoinEqualLegacy, 60);
    }

    #[test]
    fn anti_join_let_past_matches_its_twin() {
        assert_twins(TwinOperator::AntiJoinLetPast, TwinOperator::AntiJoinLetPastLegacy, 60);
    }

    #[test]
    fn anti_join_equal_attrs_let_past_matches_its_twin() {
        assert_twins(TwinOperator::AntiJoinEqualLetPast, TwinOperator::AntiJoinEqualLetPastLegacy, 60);
    }

    #[test]
    fn cross_product_matches_its_twin() {
        assert_twins(TwinOperator::CrossProduct, TwinOperator::CrossProductLegacy, 60);
    }

    #[test]
    fn cross_product_let_past_matches_its_twin() {
        assert_twins(TwinOperator::CrossProductLetPast, TwinOperator::CrossProductLetPastLegacy, 60);
    }

    /// A trace with the verdicts of the tuple (1) dropped from every message.
    fn without_one(trace: &Trace) -> Trace {
        let mut out = trace.clone();
        for step in out.iter_mut().flatten() {
            for (_, payload) in &mut step.messages {
                payload.retain(|(tuple, _)| tuple != &vec![Int(1)]);
            }
        }
        out
    }

    /// An injected difference (a verdict dropped) is found, and the shrinker
    /// takes its script down to a time point, a fact and the completion.
    #[test]
    fn an_injected_difference_is_found_and_shrunk() {
        let op = TwinOperator::OnceFinite(TimeInterval::new(0, TS::new(2)));
        let fails = |script: &[(TwinStep, usize)]| {
            let trace = run_twin(op, script, 1).unwrap();
            first_difference(&trace, &without_one(&trace)).is_some()
        };
        let script = (0..50)
            .map(|seed| random_script(seed, op.ports(), 6))
            .find(|script| fails(script))
            .expect("a script with a verdict for (1)");
        let small = shrink(script, fails);
        assert!(small.len() <= 3, "shrunk to {small:?}");
        assert!(small.iter().any(|(s, _)| matches!(s, TwinStep::Fact(_, _, v) if v == &vec![1])), "{small:?}");
    }
}
