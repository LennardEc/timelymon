//! The test harness of the negated-SINCE evaluations and the asked joins
//! (lazy_neg_since_join_test, asked_once_join_test):
//! random traces with few A's, more C's and B at most time points, run through
//! the dataflow under several feed orders with the inputs' frontiers following
//! what is still to come, as claims would. Every feed keeps the timestamp
//! contract: each time point gets its timestamp, and the time input settles
//! it only then.
#![cfg(test)]

use crate::dataflow_constructor::dataflow_constructor::{asked_shape, AskedPast};
use crate::dataflow_constructor::evaluation_plan_generator::Expr::{self, *};
use crate::parser::formula_parser::parse_formula_fact;
use crate::types::TDataTime::TimePoint;
use crate::types::{default_options, flatten_transmission_ranges, TDataTime};
use crate::{create_dataflow, parse_formula, Formula};
use std::collections::BTreeSet;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::{ActivateCapability, Capture, Probe};
use timely::order::PartialOrder;

/// (tp, ts, facts at that time point)
pub(super) type Round = (usize, usize, Vec<String>);
/// (rendered valuation, time point)
pub(super) type Verdicts = BTreeSet<(String, usize)>;

pub(super) const LEN: usize = 40;

#[derive(Clone, Copy, Debug)]
pub(super) enum Feed {
    /// Each time point's timestamp and facts together, in order.
    Together,
    /// All facts first, every timestamp after.
    DataThenTime,
    /// Facts two time points ahead of their timestamps.
    DataLeads,
    /// All facts first, then the timestamps in order but that of the given
    /// round, which comes last: the facts' input is settled while that time
    /// point has no timestamp yet, which a time message that trails the
    /// facts on another worker can leave an operator with.
    TimeTrails(usize),
    /// Time points (timestamp and facts together) in a random order, each
    /// input's frontier at its lowest time point not yet delivered (a
    /// watermark).
    Shuffled(u64),
    /// Time points in a random order, each input settling exactly the time
    /// points it has received (an `>ELAPSED<` claim per time point): its
    /// frontier is the live set, gaps and all.
    Elapsed(u64),
    /// In order, but the `late` rounds' timestamps come after every other
    /// round, in the order of their time points: each such time point stays
    /// live on the time input, its facts in, while the time points above it
    /// stream through, and in the meantime it only lies between its
    /// neighbours' timestamps. The time input's frontier stays at the first
    /// late time point, so none above it settles before the late timestamps
    /// come; `LateTimestampsElapsed` settles them.
    LateTimestamps(Late),
    /// The rounds of `LateTimestamps(late)`, each delayed by up to three
    /// places (the seed), each input's frontier at its lowest time point not
    /// yet delivered: a time point with a timestamp can arrive after a later
    /// one, so the nearest timestamp delivered after a time point without one
    /// need not be its neighbour's yet. As in `LateTimestamps`, the time
    /// input holds every time point from the first late one on until the
    /// late timestamps come.
    LateTimestampsShuffled(Late, u64),
    /// The rounds of `LateTimestamps(late)` in a random order (the seed), each
    /// input settling exactly the time points it has received, as `Elapsed`:
    /// a late time point stays live on the time input while the time points
    /// above it settle.
    LateTimestampsElapsed(Late, u64),
}

/// Which rounds get their timestamps late.
#[derive(Clone, Copy, Debug)]
pub(super) enum Late {
    /// About one in five, drawn with the seed.
    Drawn(u64),
    /// Those whose bit is set in the mask.
    Mask(u64),
}

pub(super) struct XorShift(pub(super) u64);

impl XorShift {
    pub(super) fn below(&mut self, n: usize) -> usize {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        (x % n as u64) as usize
    }
}

/// Few A's, more C's, B at most time points; with `ts_is_tp` every
/// timestamp is its time point, otherwise timestamps repeat and jump.
pub(super) fn trace(seed: u64, ts_is_tp: bool) -> Vec<Round> {
    let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut clock = 0;
    (0..LEN)
        .map(|tp| {
            let ts = if ts_is_tp { tp } else { clock };
            clock += [0, 1, 1, 2, 3][rng.below(5)];
            let mut facts = Vec::new();
            for _ in 0..rng.below(5) {
                let (x0, x1) = (1 + rng.below(3), 1 + rng.below(2));
                facts.push(match rng.below(12) {
                    0 => format!("A({x0})"),
                    1 => format!("A2({x0},{x1})"),
                    2 | 3 => format!("C({x0})"),
                    4 => format!("C2({x0},{x1})"),
                    5 | 6 => format!("C3({x0},{},{x1})", 1 + rng.below(2)),
                    7 => format!("E({x0},{x1})"),
                    // halves: their sums are exact in any order
                    8 => format!("F({x0},{}.5)", rng.below(3)),
                    9 => format!("S({x0},'{}')", ["a", "b", "c"][rng.below(3)]),
                    _ => format!("B({x0},{x1})"),
                });
            }
            (tp, ts, facts)
        })
        .collect()
}

/// The live antichain of an input that has received the time points marked
/// `given`: with `gapped`, every run not yet received is a bounded island and
/// the tail is open above the last received one; otherwise the open tail from
/// the lowest one not yet received.
fn live(given: &[bool], gapped: bool) -> Vec<TDataTime> {
    let lowest = given.iter().position(|g| !g).unwrap_or(given.len());
    if !gapped {
        return vec![TDataTime::open(lowest)];
    }
    let mut islands = Vec::new();
    let mut tp = lowest;
    while tp < given.len() {
        let Some(end) = given[tp..].iter().position(|g| *g).map(|n| tp + n) else {
            break;
        };
        islands.push(TDataTime::covering(tp, end - 1));
        tp = end + given[end..].iter().position(|g| !g).unwrap_or(given.len() - end);
    }
    islands.push(TDataTime::open(tp));
    islands
}

/// The capability of the held island that contains `tp`.
fn mint(held: &[ActivateCapability<TDataTime>], tp: usize) -> ActivateCapability<TDataTime> {
    held.iter()
        .find(|c| c.time().less_equal(&TimePoint(tp)))
        .map(|c| c.delayed(&TimePoint(tp)))
        .unwrap_or_else(|| panic!("time point {tp} is not live"))
}

/// Retires the held capabilities to the live antichain `to`, each new island
/// inside one held before.
fn retire(held: &mut Vec<ActivateCapability<TDataTime>>, to: Vec<TDataTime>) {
    let old = std::mem::take(held);
    for island in to {
        let parent = old.iter().find(|c| c.time().less_equal(&island)).expect("island without a parent");
        held.push(parent.delayed(&island));
    }
}

/// The verdicts at the time points of the trace; `lazy` is the default plan
/// with its asked joins (`--eager-asked-joins` off), `tp_eq_ts` the flag.
pub(super) fn run(policy: &str, rounds: &[Round], workers: usize, feed: Feed, lazy: bool, tp_eq_ts: bool) -> Verdicts {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    let policy_owned = policy.to_string();
    let mut order: Vec<usize> = (0..rounds.len()).collect();
    if let Feed::Shuffled(seed) | Feed::Elapsed(seed) | Feed::LateTimestampsElapsed(_, seed) = feed {
        let mut rng = XorShift(seed | 1);
        for i in (1..order.len()).rev() {
            order.swap(i, rng.below(i + 1));
        }
    }
    if let Feed::LateTimestampsShuffled(_, seed) = feed {
        let mut rng = XorShift(seed | 1);
        let delay: Vec<usize> = order.iter().map(|_| rng.below(4)).collect();
        order.sort_by_key(|&round| (round + delay[round], round));
    }
    let rounds_owned = rounds.to_vec();

    timely::execute(crate::progress::timely_config(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let rounds = &rounds_owned;
        let parsed: Vec<Vec<Formula>> = rounds
            .iter()
            .map(|(_, _, facts)| facts.iter().map(|f| parse_formula_fact(f)).collect())
            .collect();

        let (mut input, cap, mut time_input, time_cap, _probe) = worker
            .dataflow::<TDataTime, _, _>(|scope| {
                let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                let mut options = default_options();
                options.set_asked_joins(lazy);
                options.set_tp_eq_ts(tp_eq_ts);
                let (_attrs, output) =
                    create_dataflow::<TDataTime>(parse_formula(&policy_owned), stream, time_stream, options);
                let (probe, output) = output.probe();
                output.capture_into(send);
                (input, input_cap, time_input, time_cap, probe)
            });

        if worker.index() == 0 {
            // Each input's frontier follows what it has not received yet, as
            // claims would, so verdicts are released while the feed runs.
            let gapped = matches!(feed, Feed::Elapsed(_) | Feed::LateTimestampsElapsed(..));
            let mut data_caps = vec![cap];
            let mut time_caps = vec![time_cap];
            let mut data_given = vec![false; rounds.len()];
            let mut time_given = vec![false; rounds.len()];
            let mut steps: Vec<(Option<usize>, Option<usize>)> = Vec::new();
            let late = late_rounds(feed, rounds.len());
            match feed {
                Feed::Together
                | Feed::Shuffled(_)
                | Feed::Elapsed(_)
                | Feed::LateTimestamps(_)
                | Feed::LateTimestampsShuffled(..)
                | Feed::LateTimestampsElapsed(..) => {
                    steps.extend(order.iter().map(|&round| (Some(round), (!late[round]).then_some(round))));
                    steps.extend((0..rounds.len()).filter(|&round| late[round]).map(|round| (None, Some(round))));
                }
                Feed::DataThenTime => {
                    steps.extend((0..rounds.len()).map(|round| (Some(round), None)));
                    steps.extend((0..rounds.len()).map(|round| (None, Some(round))));
                }
                Feed::TimeTrails(late) => {
                    steps.extend((0..rounds.len()).map(|round| (Some(round), None)));
                    steps.extend((0..rounds.len()).filter(|&round| round != late).map(|round| (None, Some(round))));
                    steps.push((None, Some(late)));
                }
                Feed::DataLeads => {
                    steps.extend((0..rounds.len() + 2).map(|step| {
                        ((step < rounds.len()).then_some(step), step.checked_sub(2))
                    }));
                }
            }
            for (data, time) in steps {
                if let Some(round) = time {
                    let (tp, ts, _) = &rounds[round];
                    time_input.activate().session(&mint(&time_caps, *tp)).give(*ts);
                    time_given[round] = true;
                }
                if let Some(round) = data {
                    let tp = rounds[round].0;
                    input
                        .activate()
                        .session(&mint(&data_caps, tp))
                        .give_iterator(parsed[round].clone().into_iter());
                    data_given[round] = true;
                }
                retire(&mut data_caps, live(&data_given, gapped));
                retire(&mut time_caps, live(&time_given, gapped));
                worker.step();
                worker.step();
            }
        }
        worker.step();
    })
    .unwrap();

    // Every batch goes out under a capability that covers its time points:
    // none is relabelled upward (the waiver), where a consumer could have
    // settled them before it arrives.
    let mut out: Verdicts = BTreeSet::new();
    for event in recv {
        if let Event::Messages(time, data) = event {
            for (val, tps) in data {
                let rendered = val.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(",");
                for tp in flatten_transmission_ranges(tps) {
                    assert!(time.covers(tp), "`{policy}`, {workers} worker(s), {feed:?}: ({rendered}) at {tp} went out under {time:?}");
                    if tp < LEN {
                        out.insert((rendered.clone(), tp));
                    }
                }
            }
        }
    }
    out
}

/// Which asked join a plan routes to.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Asked {
    NegSince,
    Once,
}

/// Whether `plan` holds a node the constructor builds as the asked join
/// `asked` (`asked_shape`).
pub(super) fn has_asked_shape(plan: &Expr, asked: Asked) -> bool {
    let here = match asked_shape(plan).map(|shape| shape.asked) {
        Some(AskedPast::NegSince { .. }) => asked == Asked::NegSince,
        Some(AskedPast::Once { .. }) => asked == Asked::Once,
        None => false,
    };
    here || plan.children().into_iter().any(|child| has_asked_shape(child, asked))
}

/// The verdicts of `policy` under the asked join equal the plain plan's in
/// order at one worker: on random traces (repeated timestamps, gaps), under
/// every feed order, watermarked or settled time point by time point, with
/// timestamps that come late, at one and two workers, and with `tp_eq_ts`
/// under `--tp-eq-ts` where timestamps equal time points. Adds to
/// `nonempty` the references that held verdicts.
pub(super) fn asked_join_keeps_every_verdict_of_the_plain_plan(policy: &str, nonempty: &mut usize, tp_eq_ts: bool) {
    for seed in 1..=3u64 {
        for ts_is_tp in [false, true] {
            let rounds = trace(seed, ts_is_tp);
            let reference = run(policy, &rounds, 1, Feed::Together, false, false);
            *nonempty += !reference.is_empty() as usize;
            for workers in [1, 2] {
                for feed in [
                    Feed::Together,
                    Feed::DataThenTime,
                    Feed::DataLeads,
                    Feed::Shuffled(seed * 7),
                    Feed::Elapsed(seed * 11),
                ] {
                    let mut modes = vec![false];
                    if ts_is_tp && tp_eq_ts {
                        modes.push(true);
                    }
                    for flag in modes {
                        let asked = run(policy, &rounds, workers, feed, true, flag);
                        assert_eq!(
                            reference, asked,
                            "`{policy}`, seed {seed}, ts = tp {ts_is_tp}, --tp-eq-ts {flag}, \
                             {workers} worker(s), {feed:?}: the asked join misses {:?}, adds {:?}",
                            reference.difference(&asked).collect::<Vec<_>>(),
                            asked.difference(&reference).collect::<Vec<_>>()
                        );
                    }
                }
            }
            if !ts_is_tp {
                check_late_timestamps(policy, &rounds, seed, &reference);
            }
        }
    }
}

/// Time points whose timestamps come late (their facts in place, their
/// timestamps after the time points above them), in order, with the
/// time points delayed, and settled time point by time point in a random
/// order, where the time points above a late one settle while it waits:
/// the asked join and the plain plan, at one worker and at two, give what
/// the plain plan gives in order at one worker. While such a time point
/// waits for its timestamp, a bounded window there is answered only once
/// no nearer timestamp after it can still come.
fn check_late_timestamps(policy: &str, rounds: &[Round], seed: u64, reference: &Verdicts) {
    let late = Late::Drawn(seed);
    for feed in [
        Feed::LateTimestamps(late),
        Feed::LateTimestampsShuffled(late, seed * 7),
        Feed::LateTimestampsShuffled(late, seed * 13),
        Feed::LateTimestampsElapsed(late, seed * 11),
    ] {
        for workers in [1, 2] {
            for asked in [false, true] {
                let got = run(policy, rounds, workers, feed, asked, false);
                assert_eq!(
                    reference,
                    &got,
                    "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}, asked {asked}: misses {:?}, adds {:?}",
                    reference.difference(&got).collect::<Vec<_>>(),
                    got.difference(reference).collect::<Vec<_>>()
                );
            }
        }
    }
}

/// Under `--tp-eq-ts` the verdicts of `policy` are those without it on the
/// same time stream, every time point fed its timestamp, the empty ones
/// included: the asked join with the flag at one and two workers, in order,
/// shuffled and settled time point by time point, against the asked join
/// without it in order at one, and that against the plain plan. Returns how
/// many references held verdicts.
pub(super) fn tp_eq_ts_keeps_the_verdicts_of(policy: &str) -> usize {
    let mut nonempty = 0;
    for seed in 1..=4u64 {
        let rounds = trace(seed, true);
        assert!(rounds.iter().any(|(_, _, facts)| facts.is_empty()), "seed {seed}: no empty time point");
        let asked = run(policy, &rounds, 1, Feed::Together, true, false);
        nonempty += !asked.is_empty() as usize;
        let plain = run(policy, &rounds, 1, Feed::Together, false, false);
        assert_eq!(
            plain, asked,
            "`{policy}`, seed {seed}: the asked join misses {:?}, adds {:?}",
            plain.difference(&asked).collect::<Vec<_>>(),
            asked.difference(&plain).collect::<Vec<_>>()
        );
        for workers in [1, 2] {
            for feed in [Feed::Together, Feed::Shuffled(seed * 5), Feed::Elapsed(seed * 3)] {
                let eq = run(policy, &rounds, workers, feed, true, true);
                assert_eq!(
                    asked, eq,
                    "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: --tp-eq-ts misses {:?}, adds {:?}",
                    asked.difference(&eq).collect::<Vec<_>>(),
                    eq.difference(&asked).collect::<Vec<_>>()
                );
            }
        }
    }
    nonempty
}

/// Which of `n` rounds the feed gives their timestamps late.
fn late_rounds(feed: Feed, n: usize) -> Vec<bool> {
    let late = match feed {
        Feed::LateTimestamps(late) | Feed::LateTimestampsShuffled(late, _) | Feed::LateTimestampsElapsed(late, _) => late,
        _ => return vec![false; n],
    };
    match late {
        Late::Drawn(seed) => {
            let mut rng = XorShift(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) | 1);
            (0..n).map(|_| rng.below(5) == 0).collect()
        }
        Late::Mask(mask) => (0..n).map(|round| round < 64 && mask >> round & 1 == 1).collect(),
    }
}

#[test]
fn live_follows_what_is_still_to_come() {
    let given = [true, false, false, true, false, true, true];
    assert_eq!(live(&given, false), vec![TDataTime::open(1)]);
    assert_eq!(
        live(&given, true),
        vec![TDataTime::covering(1, 2), TDataTime::covering(4, 4), TDataTime::open(7)]
    );
    assert_eq!(live(&[true, true], true), vec![TDataTime::open(2)]);
    assert_eq!(live(&[false, true, false], true), vec![TDataTime::covering(0, 0), TDataTime::open(2)]);
}
