//! Twin runs: an operator and its twin (another implementation of it, such as
//! the closure an unbounded window still runs on) fed the same script, wired
//! as the dataflow constructor wires them, so that the two can be compared
//! message by message.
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
use timely::dataflow::operators::feedback::Handle;
use timely::dataflow::operators::vec::{Broadcast, Filter, UnorderedInput};
use timely::dataflow::operators::{Concat, ConnectLoop, Feedback, Inspect, Probe};

use crate::dataflow_constructor::dataflow_constructor::MonitorStream;

use crate::operators::future_temporal::future_operators::FutureOperators;
use crate::operators::past_temporal::neg_since_agg::neg_since_agg;
use crate::operators::future_temporal::neg_until_agg::neg_until_agg;
use crate::operators::past_temporal::past_operators::PastOperators;
use crate::operators::relational::anti_join::{anti_join_let_past_stream, anti_join_stream};
use crate::operators::relational::relational_operators::{keyed_halves, RelationalOperators};
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::progress::cycle::CyclePorts;
use crate::progress::frontiers::Port;
use crate::timeunits::TimeInterval;
use crate::types::DistributeOperator::{Relational, Temporal};
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TDataTime::TimePoint;
use crate::types::{
    default_options, flatten_transmission_ranges, DistributeOperatorType, OperatorOptions, TDataTime, TpOffset,
    TransmissionRange, TransmissionType,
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
    /// `ONCE interval x`, either window: one data port (alpha).
    Once(TimeInterval),
    /// `x SINCE interval x`, either window: the alpha and the beta port.
    Since(TimeInterval),
    /// `(NOT x) SINCE interval x`: the alpha and the beta port.
    NotSince(TimeInterval),
    /// `(NOT x) UNTIL interval x`, bounded: the alpha and the beta port.
    NotUntil(TimeInterval),
    /// `EVENTUALLY interval x`, either window: one data port (alpha).
    Eventually(TimeInterval),
    /// `AGG x; (x SINCE interval x)`: the alpha and the beta port.
    SinceAgg(TimeInterval, AggFunc),
    /// `AGG x; (x SINCE interval x)` inside a LETPAST definition, the ports
    /// given reading the feedback, closed on itself.
    SinceAggLetPast(TimeInterval, AggFunc, &'static [Port]),
    /// `AGG x; ONCE interval x`: one data port (alpha).
    OnceAgg(TimeInterval, AggFunc),
    /// `AGG x; ONCE interval x` inside a LETPAST definition, the data port
    /// reading the feedback, closed on itself.
    OnceAggLetPast(TimeInterval, AggFunc),
    /// `AGG x; (x UNTIL interval x)`: the alpha and the beta port.
    UntilAgg(TimeInterval, AggFunc),
    /// `AGG x; EVENTUALLY interval x`: one data port (alpha).
    EventuallyAgg(TimeInterval, AggFunc),
    /// `AGG x; ((NOT x) SINCE interval x)`, a window from 0: NOT SINCE's
    /// family read for membership. The alpha and the beta port.
    NotSinceAgg(TimeInterval, AggFunc),
    /// The same as the operator that follows the SINCE by its changes
    /// (`neg_since_agg`).
    NotSinceAggChanges(TimeInterval, AggFunc),
    /// `AGG x; ((NOT x) UNTIL interval x)`: NOT UNTIL's family read for
    /// membership. The alpha and the beta port.
    NotUntilAgg(TimeInterval, AggFunc),
    /// The same as the operator that follows each C's reach
    /// (`neg_until_agg`).
    NotUntilAggReaches(TimeInterval, AggFunc),
    /// `x AND NOT x`, the keyed store: the alpha and the beta port.
    AntiJoin,
    /// `x AND NOT x`, both halves of a key in one entry.
    AntiJoinEqual,
    /// `x AND NOT x` on a LETPAST cycle, the keyed store, wired off a loop.
    AntiJoinLetPast,
    /// `x AND NOT x` on a LETPAST cycle, the paired store, wired off a loop.
    AntiJoinEqualLetPast,
    /// `x AND y`, no shared variable: the alpha and the beta port.
    CrossProduct,
    /// `x AND y` on a LETPAST cycle, wired off a loop.
    CrossProductLetPast,
    /// `x UNTIL interval x`, either window: the alpha and the beta port.
    Until(TimeInterval),
}

impl TwinOperator {
    /// The data ports a script for this operator feeds.
    pub(crate) fn ports(self) -> &'static [Port] {
        match self {
            TwinOperator::Once(_)
            | TwinOperator::OnceAgg(..)
            | TwinOperator::OnceAggLetPast(..)
            | TwinOperator::EventuallyAgg(..)
            => &[Port::Alpha],
            TwinOperator::Since(_)
            | TwinOperator::NotSince(_)
            | TwinOperator::NotUntil(_)
            | TwinOperator::SinceAgg(..)
            | TwinOperator::SinceAggLetPast(..)
            | TwinOperator::UntilAgg(..)
            | TwinOperator::NotSinceAgg(..)
            | TwinOperator::NotSinceAggChanges(..)
            | TwinOperator::NotUntilAgg(..)
            | TwinOperator::NotUntilAggReaches(..)
            | TwinOperator::AntiJoin
            | TwinOperator::AntiJoinEqual
            | TwinOperator::AntiJoinLetPast
            | TwinOperator::AntiJoinEqualLetPast
            | TwinOperator::CrossProduct
            | TwinOperator::CrossProductLetPast
            | TwinOperator::Until(_)
            => {
                &[Port::Alpha, Port::Beta]
            }
            TwinOperator::Eventually(_) => &[Port::Alpha],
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

/// The default options with `ports` reading the LETPAST feedback through one
/// guard: the feedback edge of [`closed_on_itself`].
fn on_the_cycle(ports: &[Port]) -> OperatorOptions {
    let mut options = default_options();
    options.set_cycle_ports(ports.iter().fold(CyclePorts::NONE, |cycle, port| cycle.with(*port, 1)));
    options
}

/// `out`, also fed back to `handle` with none of its records: on the loop
/// only the operator's own capability comes back, raised by one, so a feedback
/// port's frontier is held by it as on a LETPAST cycle, and the operator's
/// verdicts stay those of its script.
fn closed_on_itself<'scope>(out: MonitorStream<'scope, TDataTime>, handle: Handle<'scope, TDataTime, Vec<TransmissionType>>) -> MonitorStream<'scope, TDataTime> {
    out.clone().filter(|_| false).connect_loop(handle);
    out
}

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
                    TwinOperator::Once(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        drop(beta_stream);
                        alpha.once(time_stream.broadcast(), &attrs, interval, default_options()).1
                    }
                    TwinOperator::Since(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.since(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotSince(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_since(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::NotUntil(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.neg_until(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::SinceAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .since_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::NotSinceAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .neg_since_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::NotSinceAggChanges(interval, agg) => {
                        let (r, x) = ("r".to_string(), "x".to_string());
                        let options = default_options();
                        let time = time_stream.broadcast();
                        neg_since_agg(alpha_stream, beta_stream, time, &attrs, &attrs, interval, &options, agg, r, x, vec![]).1
                    }
                    TwinOperator::NotUntilAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .neg_until_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::NotUntilAggReaches(interval, agg) => {
                        let (r, x) = ("r".to_string(), "x".to_string());
                        let time = time_stream.broadcast();
                        neg_until_agg(alpha_stream, beta_stream, time, &attrs, &attrs, interval, agg, r, x, vec![]).1
                    }
                    TwinOperator::SinceAggLetPast(interval, agg, ports) => {
                        let (handle, feedback) = scope.feedback(TpOffset::By(1));
                        let alpha = if ports.contains(&Port::Alpha) { alpha_stream.concat(feedback.clone()) } else { alpha_stream };
                        let beta = if ports.contains(&Port::Beta) { beta_stream.concat(feedback) } else { beta_stream };
                        let alpha = alpha.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        let (options, time) = (on_the_cycle(ports), time_stream.broadcast());
                        let out = alpha.since_agg(beta, time, &attrs, &attrs, interval, options, agg, r, x, vec![]).1;
                        closed_on_itself(out, handle)
                    }
                    TwinOperator::OnceAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.once_agg(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::OnceAggLetPast(interval, agg) => {
                        let (handle, feedback) = scope.feedback(TpOffset::By(1));
                        let alpha = alpha_stream.concat(feedback).distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        let options = on_the_cycle(&[Port::Alpha]);
                        let out = alpha.once_agg(time_stream.broadcast(), &attrs, interval, options, agg, r, x, vec![]).1;
                        closed_on_itself(out, handle)
                    }
                    TwinOperator::UntilAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(LHS, &attrs, &attrs, &vec![]);
                        let beta = beta_stream.distribute_agg(RHS, &attrs, &attrs, &vec![]);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha
                            .until_agg(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options(), agg, r, x, vec![])
                            .1
                    }
                    TwinOperator::EventuallyAgg(interval, agg) => {
                        let alpha = alpha_stream.distribute_agg(RHS, &vec![], &attrs, &vec![]);
                        drop(beta_stream);
                        let (r, x) = ("r".to_string(), "x".to_string());
                        alpha.eventually_agg(time_stream.broadcast(), &attrs, interval, default_options(), agg, r, x, vec![]).1
                    }
                    TwinOperator::AntiJoin => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        // The keyed store, which `anti_join` takes only for
                        // operands with different attributes.
                        anti_join_stream(alpha, beta, keyed_halves(&attrs, &attrs), default_options())
                    }
                    TwinOperator::AntiJoinEqual => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.anti_join(beta, &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::AntiJoinLetPast => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let stash = keyed_halves(&attrs, &attrs);
                        anti_join_let_past_stream(alpha, beta, time_stream.broadcast(), stash, default_options())
                    }
                    TwinOperator::AntiJoinEqualLetPast => {
                        let alpha =
                            alpha_stream.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &attrs, &attrs);
                        alpha.anti_join_let_past(beta, time_stream.broadcast(), &attrs, &attrs, default_options()).1
                    }
                    TwinOperator::CrossProduct => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        // The time input is not read; it only closes.
                        drop(time_stream);
                        alpha.cross_product(beta, &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::CrossProductLetPast => {
                        let (alpha, beta) = (alpha_stream.partition_hashing(25), beta_stream.partition_hashing(25));
                        alpha.cross_product_let_past(beta, time_stream.broadcast(), &attrs, &vec!["y".to_string()]).1
                    }
                    TwinOperator::Until(interval) => {
                        let alpha =
                            alpha_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        let beta =
                            beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                        alpha.until(beta, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                    }
                    TwinOperator::Eventually(interval) => {
                        let alpha =
                            alpha_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                        drop(beta_stream);
                        alpha.eventually(time_stream.broadcast(), &attrs, interval, default_options()).1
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

    /// Every operator the harness drives, each with one window.
    fn operators() -> Vec<TwinOperator> {
        let bounded = TimeInterval::new(1, TS::new(3));
        let unbounded = TimeInterval::new(1, TS::INFINITY);
        vec![
            TwinOperator::Once(TimeInterval::new(0, TS::new(2))),
            TwinOperator::Once(bounded),
            TwinOperator::Once(TimeInterval::new(2, TS::INFINITY)),
            TwinOperator::Since(TimeInterval::new(0, TS::new(3))),
            TwinOperator::Since(TimeInterval::new(2, TS::INFINITY)),
            TwinOperator::NotSince(bounded),
            TwinOperator::NotUntil(bounded),
            TwinOperator::NotUntil(unbounded),
            TwinOperator::Eventually(bounded),
            TwinOperator::Eventually(unbounded),
            TwinOperator::Until(bounded),
            TwinOperator::Until(unbounded),
            TwinOperator::SinceAgg(bounded, AggFunc::Sum),
            TwinOperator::SinceAggLetPast(bounded, AggFunc::Sum, &[Port::Beta]),
            TwinOperator::SinceAggLetPast(unbounded, AggFunc::Sum, &[Port::Alpha, Port::Beta]),
            TwinOperator::OnceAgg(bounded, AggFunc::Sum),
            TwinOperator::OnceAggLetPast(bounded, AggFunc::Sum),
            TwinOperator::OnceAggLetPast(unbounded, AggFunc::Sum),
            TwinOperator::UntilAgg(bounded, AggFunc::Sum),
            TwinOperator::UntilAgg(unbounded, AggFunc::Sum),
            TwinOperator::EventuallyAgg(bounded, AggFunc::Sum),
            TwinOperator::EventuallyAgg(unbounded, AggFunc::Sum),
            TwinOperator::NotSinceAgg(TimeInterval::new(0, TS::new(3)), AggFunc::Sum),
            TwinOperator::NotSinceAgg(TimeInterval::new(0, TS::INFINITY), AggFunc::Cnt),
            TwinOperator::AntiJoin,
            TwinOperator::AntiJoinEqual,
            TwinOperator::AntiJoinLetPast,
            TwinOperator::AntiJoinEqualLetPast,
            TwinOperator::CrossProduct,
            TwinOperator::CrossProductLetPast,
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

    /// `new` against `old` on `scripts` random scripts, by their verdicts at
    /// one, two and four workers: for twins that send them differently.
    fn assert_same_verdicts(new: TwinOperator, old: TwinOperator, scripts: u64) {
        let mut seen = 0;
        for seed in 0..scripts {
            let script = random_script(seed, new.ports(), 8);
            for workers in [1, 2, 4] {
                let got = verdicts(&run_twin(new, &script, workers).unwrap());
                if workers == 1 {
                    seen += got.len();
                }
                let want = verdicts(&run_twin(old, &script, workers).unwrap());
                if got != want {
                    let differ = |s: &[(TwinStep, usize)]| {
                        verdicts(&run_twin(new, s, workers).unwrap()) != verdicts(&run_twin(old, s, workers).unwrap())
                    };
                    let small = shrink(script.clone(), differ);
                    panic!("{new:?} against {old:?} at {workers} workers: {got:?} != {want:?}; shrunk script {small:?}");
                }
            }
        }
        assert!(4 * seen >= scripts as usize, "{new:?}: the scripts gave {seen} verdicts");
    }

    /// The aggregation over NOT SINCE read for membership gives the verdicts
    /// of the one that follows the SINCE by its changes.
    #[test]
    fn the_not_since_aggregation_has_the_changes_twins_verdicts() {
        let windows = [
            TimeInterval::new(0, TS::new(3)),
            TimeInterval::new(0, TS::new(0)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(1, TS::new(3)),
            TimeInterval::new(2, TS::new(2)),
            TimeInterval::new(2, TS::INFINITY),
        ];
        for interval in windows {
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_same_verdicts(TwinOperator::NotSinceAgg(interval, agg), TwinOperator::NotSinceAggChanges(interval, agg), 150);
            }
        }
    }

    /// The aggregation over NOT UNTIL read for membership gives the verdicts
    /// of the one that follows each C's reach.
    #[test]
    fn the_not_until_aggregation_has_the_reaches_twins_verdicts() {
        let windows = [
            TimeInterval::new(0, TS::new(3)),
            TimeInterval::new(0, TS::new(0)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(1, TS::new(3)),
            TimeInterval::new(2, TS::new(2)),
            TimeInterval::new(2, TS::INFINITY),
        ];
        for interval in windows {
            for agg in [AggFunc::Cnt, AggFunc::Sum, AggFunc::Max] {
                assert_same_verdicts(TwinOperator::NotUntilAgg(interval, agg), TwinOperator::NotUntilAggReaches(interval, agg), 150);
            }
        }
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
        let op = TwinOperator::Once(TimeInterval::new(0, TS::new(2)));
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
