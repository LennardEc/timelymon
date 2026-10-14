#[cfg(test)]
mod test {
    //! UNTIL and NOT UNTIL under their due windows, through the operators: the
    //! inputs advance time point by time point, so the clean-up visits keys
    //! mid-stream, optionally while one time point stays live in an island
    //! whose late facts arrive only at the end. Verdicts are compared with a
    //! direct evaluation of the formula.
    use std::collections::BTreeSet;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::Capture;

    use crate::operators::future_temporal::future_operators::FutureOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::NUM_WORKERS;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::DistributeOperator::Temporal;
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
        TransmissionRange, TransmissionType,
    };

    #[derive(Clone, Copy, Debug)]
    enum Op {
        Until,
        NegUntil,
    }

    type Facts = Vec<(usize, Vec<i64>)>;

    /// Feeds time point by time point (`timestamps[tp]`) and moves every
    /// input's tail past each time point before the next, stepping in
    /// between. The time point `island` stays live until the end: it is dated
    /// in order, its facts arrive after everything else. Returns the
    /// verdicts as (tp, tuple) pairs, duplicates kept.
    fn run(
        op: Op,
        interval: TimeInterval,
        timestamps: &[usize],
        lhs: &Facts,
        rhs: &Facts,
        island: Option<usize>,
        workers: usize,
    ) -> Vec<(usize, Vec<Constant>)> {
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let (timestamps, lhs, rhs) = (timestamps.to_vec(), lhs.clone(), rhs.clone());
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let (lhs_attrs, rhs_attrs) = (attrs.clone(), attrs.clone());
            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time)) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let lhs_stream = lhs_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &lhs_attrs, &rhs_attrs);
                    let rhs_stream = rhs_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &lhs_attrs, &rhs_attrs);
                    let time_stream = time_stream.broadcast();
                    let output = match op {
                        Op::Until if interval.is_infinite() => lhs_stream.until_infinite(
                            rhs_stream, time_stream, &lhs_attrs, &rhs_attrs, interval, default_options(),
                        ),
                        Op::Until => lhs_stream.until_finite(
                            rhs_stream, time_stream, &lhs_attrs, &rhs_attrs, interval, default_options(),
                        ),
                        Op::NegUntil => lhs_stream.neg_until(
                            rhs_stream, time_stream, &lhs_attrs, &rhs_attrs, interval, default_options(),
                        ),
                    };
                    output.1.sink_costume(default_options()).capture_into(send);
                    (lhs_input, rhs_input, time_input)
                });
            let fact = |values: &Vec<i64>, tp: usize| -> TransmissionType {
                let event: Vec<Constant> = values.iter().map(|v| Int(*v)).collect();
                (event, vec![TransmissionRange::Single(tp)])
            };
            let mut tails = [
                cap_time.delayed(&TDataTime::open(0)),
                cap_lhs.delayed(&TDataTime::open(0)),
                cap_rhs.delayed(&TDataTime::open(0)),
            ];
            drop((cap_time, cap_lhs, cap_rhs));
            let mut held = None;
            for (tp, ts) in timestamps.iter().copied().enumerate() {
                let at: Vec<_> = tails.iter().map(|c| c.delayed(&TimePoint(tp))).collect();
                if worker.index() == 0 {
                    time_input.activate().session(&at[0]).give(ts);
                    if island != Some(tp) {
                        for (_, values) in lhs.iter().filter(|(t, _)| *t == tp) {
                            lhs_input.activate().session(&at[1]).give(fact(values, tp));
                        }
                        for (_, values) in rhs.iter().filter(|(t, _)| *t == tp) {
                            rhs_input.activate().session(&at[2]).give(fact(values, tp));
                        }
                    }
                }
                if island == Some(tp) {
                    held = Some(at);
                }
                for tail in tails.iter_mut() {
                    *tail = tail.delayed(&TDataTime::open(tp + 1));
                }
                for _ in 0..8 {
                    worker.step();
                }
            }
            if let (Some(at), Some(tp)) = (held.take(), island) {
                if worker.index() == 0 {
                    for (_, values) in lhs.iter().filter(|(t, _)| *t == tp) {
                        lhs_input.activate().session(&at[1]).give(fact(values, tp));
                    }
                    for (_, values) in rhs.iter().filter(|(t, _)| *t == tp) {
                        rhs_input.activate().session(&at[2]).give(fact(values, tp));
                    }
                }
                for _ in 0..8 {
                    worker.step();
                }
            }
        })
        .unwrap();
        let mut verdicts = Vec::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        verdicts.push((tp, val.clone()));
                    }
                }
            }
        }
        verdicts.sort();
        verdicts
    }

    /// The verdicts by definition: `(NOT) A UNTIL [a,b] B` holds at i for
    /// tuple t when B(t) holds at some j >= i with ts(j) - ts(i) in [a, b] and
    /// A(t) (resp. not A(t)) at every time point in [i, j).
    fn expected(op: Op, interval: TimeInterval, timestamps: &[usize], lhs: &Facts, rhs: &Facts) -> BTreeSet<(usize, Vec<Constant>)> {
        let has = |facts: &Facts, tp: usize, t: &Vec<i64>| facts.iter().any(|(at, v)| *at == tp && v == t);
        let tuples: BTreeSet<Vec<i64>> = rhs.iter().map(|(_, v)| v.clone()).collect();
        let (a, b) = (interval.get_start(), (!interval.is_infinite()).then(|| interval.get_raw_end()));
        let mut out = BTreeSet::new();
        for t in tuples.iter() {
            for i in 0..timestamps.len() {
                let holds = (i..timestamps.len()).any(|j| {
                    let d = timestamps[j] - timestamps[i];
                    d >= a
                        && b.map_or(true, |b| d <= b)
                        && has(rhs, j, t)
                        && (i..j).all(|k| match op {
                            Op::Until => has(lhs, k, t),
                            Op::NegUntil => !has(lhs, k, t),
                        })
                });
                if holds {
                    out.insert((i, t.iter().map(|v| Int(*v)).collect()));
                }
            }
        }
        out
    }

    /// A deterministic trace: each of six tuples holds A with probability
    /// `pa` and B with probability `pb` at every time point; time stamps grow
    /// by 0 to 2, so equal-timestamp runs occur.
    fn trace(n: usize, pa: u64, pb: u64, seed: u64) -> (Vec<usize>, Facts, Facts) {
        let mut state = seed;
        let mut next = move || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % 100
        };
        let (mut timestamps, mut lhs, mut rhs) = (Vec::new(), Vec::new(), Vec::new());
        let mut ts = 0;
        for tp in 0..n {
            ts += (next() % 3) as usize;
            timestamps.push(ts);
            for x0 in 0..3 {
                for x1 in 0..2 {
                    if next() < pa {
                        lhs.push((tp, vec![x0, x1]));
                    }
                    if next() < pb {
                        rhs.push((tp, vec![x0, x1]));
                    }
                }
            }
        }
        (timestamps, lhs, rhs)
    }

    fn intervals() -> Vec<TimeInterval> {
        vec![
            TimeInterval::new(0, TS::new(3)),
            TimeInterval::new(1, TS::new(4)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(2, TS::INFINITY),
        ]
    }

    /// One time point stays live in an island while the trace above it
    /// streams through and settles, and its facts arrive last: the keys
    /// whose due windows lie above the island are visited meanwhile, and
    /// every verdict equals the direct evaluation, the island's included.
    #[test]
    fn until_family_verdicts_under_a_persistent_island() {
        for (op, pa) in [(Op::Until, 70), (Op::NegUntil, 25)] {
            for interval in intervals() {
                for island in [None, Some(0), Some(37)] {
                    let (timestamps, mut lhs, mut rhs) = trace(90, pa, 20, 7 + island.unwrap_or(1) as u64);
                    // Keys whose only state lies just above the island and reaches
                    // down into it: betas at q + 1 and q + 2, and for one of them a
                    // late alpha at q itself.
                    let q = island.unwrap_or(37);
                    for x1 in [0, 1] {
                        rhs.push((q + 1, vec![9, x1]));
                        rhs.push((q + 2, vec![9, x1]));
                    }
                    lhs.push((q, vec![9, 0]));
                    let want = expected(op, interval, &timestamps, &lhs, &rhs);
                    let got = run(op, interval, &timestamps, &lhs, &rhs, island, 1);
                    let distinct: BTreeSet<_> = got.iter().cloned().collect();
                    assert_eq!(got.len(), distinct.len(), "{:?} {:?} island {:?}: a verdict twice", op, interval, island);
                    let missing: Vec<_> = want.difference(&distinct).collect();
                    let extra: Vec<_> = distinct.difference(&want).collect();
                    assert!(
                        missing.is_empty() && extra.is_empty(),
                        "{:?} {:?} island {:?}: missing {:?}, extra {:?}",
                        op, interval, island, missing, extra
                    );
                }
            }
        }
    }

    // Development's fb633f29: the delta debugger's reduction of a failing
    // debug lane (F08_neguntil_1_5_or, 4 workers, file input). A new key is
    // filed under its beta's own death (ts 4 + 5 + 1), but the beta serves
    // time point 0, and emitting that verdict settles the head's output top,
    // which dies at 0 + 5 + 1: the key must be due then. Expected verdicts
    // from VeriMon.
    #[test]
    fn neg_until_new_key_is_due_when_its_verdict_dies() {
        let rhs: Facts = vec![(1, vec![7, 8])];
        for workers in [1, NUM_WORKERS] {
            let got = run(Op::NegUntil, TimeInterval::new(1, TS::new(5)), &[0, 4, 9], &Vec::new(), &rhs, None, workers);
            assert_eq!(vec![(0, vec![Int(7), Int(8)])], got, "{} workers", workers);
        }
    }
}
