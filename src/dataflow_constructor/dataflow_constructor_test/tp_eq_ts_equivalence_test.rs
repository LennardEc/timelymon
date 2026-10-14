//! `--tp-eq-ts` must not change a verdict on input that keeps its promise.
//!
//! Under the flag bounded ONCE and EVENTUALLY date every time point before it
//! arrives (ts = tp), answer window queries by arithmetic and skip the work that
//! only grows a verdict range as timestamps arrive; every other operator keeps
//! the dated observation sequence. On a trace whose time points are dense with
//! ts = tp, the dated run and the tp = ts run must agree at every time point of
//! the trace, whatever the feed order and the worker count. Beyond the trace the
//! two legitimately differ: the tp = ts run also reaches the empty time points
//! after the last one.
//!
//! The same holds under ELAPSED islands: on the straggler fixtures, fed claim by
//! claim with one time point left pending to the end (in file order, and with
//! the straggler's facts and date held back until after every other claim),
//! the tp = ts run agrees with the dated run in file order.
#[cfg(test)]
mod tests {
    use crate::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
    use crate::parser::formula_parser::parse_formula_fact;
    use crate::types::TDataTime::TimePoint;
    use crate::types::{default_options, flatten_transmission_ranges, TDataTime};
    use crate::{create_dataflow, parse_formula, Formula};
    use std::collections::BTreeSet;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::UnorderedInput;
    use timely::dataflow::operators::{ActivateCapability, Capture, Probe};
    use timely::order::PartialOrder;

    /// (tp = ts, facts at that time point)
    type Round = (usize, Vec<String>);
    /// (rendered valuation, time point)
    type Verdicts = BTreeSet<(String, usize)>;

    /// Time points with facts; the trace continues with `PAD` empty, dated
    /// time points, so every window of the formulas below that starts in the
    /// trace is dated in the plain run too.
    const LEN: usize = 36;
    const PAD: usize = 8;

    #[derive(Clone, Copy, Debug)]
    enum Feed {
        /// Each time point's timestamp and facts together, in order.
        Together,
        /// All facts first, every timestamp after.
        DataThenTime,
        /// Facts two time points ahead of their timestamps.
        DataLeads,
        /// Time points (timestamp and facts together) in a random order.
        Shuffled(u64),
    }

    struct XorShift(u64);

    impl XorShift {
        fn below(&mut self, n: usize) -> usize {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            (x % n as u64) as usize
        }
    }

    fn trace(seed: u64) -> Vec<Round> {
        let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        (0..LEN + PAD)
            .map(|tp| {
                let facts = if tp < LEN {
                    (0..rng.below(4))
                        .map(|_| {
                            let (a, b) = (1 + rng.below(2), 1 + rng.below(2));
                            match rng.below(3) {
                                0 => format!("A({a},{b})"),
                                1 => format!("B({a},{b})"),
                                _ => format!("C({a})"),
                            }
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                (tp, facts)
            })
            .collect()
    }

    fn run(policy: &str, rounds: &[Round], workers: usize, feed: Feed, tp_eq_ts: bool) -> Verdicts {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let policy_owned = policy.to_string();
        let mut order: Vec<usize> = (0..rounds.len()).collect();
        if let Feed::Shuffled(seed) = feed {
            let mut rng = XorShift(seed | 1);
            for i in (1..order.len()).rev() {
                order.swap(i, rng.below(i + 1));
            }
        }
        let rounds_owned = rounds.to_vec();

        timely::execute(timely::Config::process(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let rounds = &rounds_owned;
            let parsed: Vec<Vec<Formula>> = rounds
                .iter()
                .map(|(_, facts)| facts.iter().map(|f| parse_formula_fact(f)).collect())
                .collect();

            let (mut input, cap, mut time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let mut options = default_options();
                    options.set_tp_eq_ts(tp_eq_ts);
                    let (_attrs, output) =
                        create_dataflow::<TDataTime>(parse_formula(&policy_owned), stream, time_stream, options);
                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (input, input_cap, time_input, time_cap, probe)
                });

            if worker.index() == 0 {
                let mut give_time = |round: usize| {
                    let tp = rounds[round].0;
                    time_input.activate().session(&time_cap.delayed(&TimePoint(tp))).give(tp);
                };
                let mut give_data = |round: usize| {
                    let tp = rounds[round].0;
                    input
                        .activate()
                        .session(&cap.delayed(&TimePoint(tp)))
                        .give_iterator(parsed[round].clone().into_iter());
                };
                match feed {
                    Feed::Together | Feed::Shuffled(_) => {
                        for &round in &order {
                            give_time(round);
                            give_data(round);
                            worker.step();
                        }
                    }
                    Feed::DataThenTime => {
                        for round in 0..rounds.len() {
                            give_data(round);
                            worker.step();
                        }
                        for round in 0..rounds.len() {
                            give_time(round);
                            worker.step();
                        }
                    }
                    Feed::DataLeads => {
                        for step in 0..rounds.len() + 2 {
                            if step < rounds.len() {
                                give_data(step);
                            }
                            if let Some(round) = step.checked_sub(2) {
                                give_time(round);
                            }
                            worker.step();
                            worker.step();
                        }
                    }
                }
            }
            worker.step();
        })
        .unwrap();

        let mut out: Verdicts = BTreeSet::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    let rendered = val.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(",");
                    for tp in flatten_transmission_ranges(tps) {
                        if tp < LEN {
                            out.insert((rendered.clone(), tp));
                        }
                    }
                }
            }
        }
        out
    }

    /// Every temporal operator family, bounded and unbounded, past and future,
    /// plain, negated, aggregated, nested, recursive and under the relational
    /// connectives, with extra weight on bounded ONCE and EVENTUALLY, the
    /// operators the flag changes. The merged connectives are left out: the flag
    /// does not touch them, and their dated runs already disagree across feeds.
    const FORMULAS: [&str; 40] = [
        "ONCE [0,3] A(x0,x1)",
        "ONCE [2,5] A(x0,x1)",
        "ONCE [0,0] A(x0,x1)",
        "ONCE [3,3] A(x0,x1)",
        "ONCE [0,2] (ONCE [1,3] A(x0,x1))",
        "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)",
        "B(x0,x1) AND ONCE [1,4] (C(x0) AND ONCE [1,3] A(x0,x1))",
        "(ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1)",
        "B(x0,x1) AND NOT ONCE [1,3] A(x0,x1)",
        "ONCE [0,*) A(x0,x1)",
        "ONCE [2,*) A(x0,x1)",
        "c <- SUM x0; x1 ONCE [2,*) A(x0,x1)",
        "PREVIOUS [0,2] A(x0,x1)",
        "PREVIOUS [1,1] C(x0)",
        "A(x0,x1) SINCE [0,4] B(x0,x1)",
        "A(x0,x1) SINCE [1,4] B(x0,x1)",
        "A(x0,x1) SINCE [0,*) B(x0,x1)",
        "A(x0,x1) SINCE [2,*) B(x0,x1)",
        "(NOT A(x0,x1)) SINCE [0,4] B(x0,x1)",
        "(NOT A(x0,x1)) SINCE [2,*) B(x0,x1)",
        "EVENTUALLY [0,3] A(x0,x1)",
        "EVENTUALLY [2,5] A(x0,x1)",
        "EVENTUALLY [0,*) A(x0,x1)",
        "EVENTUALLY [2,*) A(x0,x1)",
        "NEXT [0,2] A(x0,x1)",
        "NEXT [1,1] C(x0)",
        "A(x0,x1) UNTIL [0,4] B(x0,x1)",
        "A(x0,x1) UNTIL [1,4] B(x0,x1)",
        "A(x0,x1) UNTIL [0,*) B(x0,x1)",
        "A(x0,x1) UNTIL [2,*) B(x0,x1)",
        "(NOT A(x0,x1)) UNTIL [0,4] B(x0,x1)",
        "c <- CNT x0; x1 ONCE [0,3] A(x0,x1)",
        "c <- MAX x0; x1 EVENTUALLY [1,4] A(x0,x1)",
        "c <- CNT x0; x1 (A(x0,x1) SINCE [0,4] B(x0,x1))",
        "c <- CNT x0; x1 (A(x0,x1) UNTIL [1,4] B(x0,x1))",
        "ONCE [0,4] (EVENTUALLY [1,3] A(x0,x1))",
        "EVENTUALLY [0,3] (ONCE [2,4] A(x0,x1))",
        "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)",
        "LETPAST rec(x0) = PREVIOUS [1,1] (C(x0) OR rec(x0)) IN rec(x0)",
        "LETPAST rec(x0) = ONCE [1,2] (C(x0) OR rec(x0)) IN rec(x0)",
    ];

    /// The tp = ts run under every feed and worker count against the dated run
    /// in order at one worker. Returns the dated runs under other feeds that
    /// disagree with that reference themselves, which is not this flag's doing.
    fn check(policy: &str, nonempty: &mut usize) -> Vec<String> {
        let mut dated_disagreements = Vec::new();
        for seed in 1..=3u64 {
            let rounds = trace(seed);
            let reference = run(policy, &rounds, 1, Feed::Together, false);
            *nonempty += !reference.is_empty() as usize;
            for workers in [1, 2] {
                for feed in [Feed::Together, Feed::DataThenTime, Feed::DataLeads, Feed::Shuffled(seed * 7)] {
                    let tp_eq_ts = run(policy, &rounds, workers, feed, true);
                    assert_eq!(
                        reference, tp_eq_ts,
                        "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: \
                         missing under --tp-eq-ts {:?}, extra {:?}",
                        reference.difference(&tp_eq_ts).collect::<Vec<_>>(),
                        tp_eq_ts.difference(&reference).collect::<Vec<_>>()
                    );
                    let dated = run(policy, &rounds, workers, feed, false);
                    if dated != reference {
                        dated_disagreements.push(format!(
                            "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: \
                             dated run misses {:?}, adds {:?}",
                            reference.difference(&dated).collect::<Vec<_>>(),
                            dated.difference(&reference).collect::<Vec<_>>()
                        ));
                    }
                }
            }
        }
        dated_disagreements
    }

    #[test]
    fn tp_eq_ts_keeps_every_verdict_of_the_dated_run() {
        let mut nonempty = 0;
        let mut dated = Vec::new();
        for policy in FORMULAS {
            dated.extend(check(policy, &mut nonempty));
        }
        for d in &dated {
            eprintln!("note: {d}");
        }
        // Not vacuous: most references hold verdicts.
        assert!(nonempty > FORMULAS.len() * 2, "only {nonempty} references had verdicts");
    }

    /// One line of a straggler fixture: a fact, or an ELAPSED claim.
    #[derive(Clone)]
    enum Line {
        Fact(usize, usize, Formula),
        Elapsed(usize, usize),
    }

    /// The fixture's lines and its last time point, followed by `PAD` claims of
    /// empty, dated time points (as the dense traces above), so every window
    /// that starts in the trace is dated in the dated run too. In `late` order
    /// the facts of the time point no claim elapses (the straggler) come after
    /// every other line, so its date arrives last too.
    fn fixture(name: &str, late: bool) -> (Vec<Line>, usize) {
        let path = format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"));
        let mut lines: Vec<Line> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .filter_map(|l| match parser_extended_wrapper(l) {
                ParserReturn::Data(tp, Some(ts), fact) => Some(Line::Fact(tp, ts, fact)),
                ParserReturn::Elapsed(tp, ts) => Some(Line::Elapsed(tp, ts)),
                _ => None,
            })
            .collect();
        let elapsed: BTreeSet<usize> = lines
            .iter()
            .filter_map(|l| if let Line::Elapsed(tp, _) = l { Some(*tp) } else { None })
            .collect();
        let last = lines
            .iter()
            .map(|l| match l {
                Line::Fact(tp, ..) | Line::Elapsed(tp, _) => *tp,
            })
            .max()
            .unwrap();
        lines.extend((last + 1..=last + PAD).map(|tp| Line::Elapsed(tp, tp)));
        if late {
            let (stragglers, others): (Vec<Line>, Vec<Line>) = lines
                .into_iter()
                .partition(|l| matches!(l, Line::Fact(tp, ..) if !elapsed.contains(tp)));
            assert!(!stragglers.is_empty(), "{name}: no straggler");
            lines = others.into_iter().chain(stragglers).collect();
        }
        (lines, last)
    }

    /// The input handles' capabilities as an island list, the complement of the
    /// elapsed time points (as the stdin reader holds them).
    struct Islands {
        held: [Vec<ActivateCapability<TDataTime>>; 2],
        elapsed: BTreeSet<usize>,
    }

    impl Islands {
        fn mint(&self, input: usize, tp: usize) -> ActivateCapability<TDataTime> {
            let c = self.held[input].iter().find(|c| c.time().less_equal(&TimePoint(tp)));
            c.expect("a fact or date at an elapsed time point").delayed(&TimePoint(tp))
        }

        fn elapse(&mut self, tp: usize) {
            self.elapsed.insert(tp);
            let mut live = Vec::new();
            let mut next = 0usize;
            for &t in &self.elapsed {
                if t > next {
                    live.push(TDataTime::covering(next, t - 1));
                }
                next = t + 1;
            }
            live.push(TDataTime::open(next));
            for held in self.held.iter_mut() {
                let old = std::mem::take(held);
                for island in &live {
                    let parent = old.iter().find(|c| c.time().less_equal(island)).unwrap();
                    held.push(parent.delayed(island));
                }
            }
        }
    }

    /// `policy` on the fixture lines at one worker, a step after every line and
    /// a short drain after every claim (as stdin input with `-S 1`), verdicts
    /// up to the trace's last time point.
    fn run_islands(policy: &str, lines: &[Line], last: usize, tp_eq_ts: bool) -> Verdicts {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let policy_owned = policy.to_string();
        let lines_owned = lines.to_vec();

        timely::execute(timely::Config::process(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let mut options = default_options();
                    options.set_tp_eq_ts(tp_eq_ts);
                    let (_attrs, output) =
                        create_dataflow::<TDataTime>(parse_formula(&policy_owned), stream, time_stream, options);
                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (input, input_cap, time_input, time_cap, probe)
                });

            let mut islands = Islands { held: [vec![cap], vec![time_cap]], elapsed: BTreeSet::new() };
            let mut dated: BTreeSet<usize> = BTreeSet::new();
            for line in &lines_owned {
                match line {
                    Line::Fact(tp, ts, fact) => {
                        if dated.insert(*tp) {
                            time_input.activate().session(&islands.mint(1, *tp)).give(*ts);
                        }
                        input.activate().session(&islands.mint(0, *tp)).give(fact.clone());
                        worker.step();
                    }
                    Line::Elapsed(tp, ts) => {
                        if dated.insert(*tp) {
                            time_input.activate().session(&islands.mint(1, *tp)).give(*ts);
                        }
                        islands.elapse(*tp);
                        for _ in 0..4 {
                            worker.step();
                        }
                    }
                }
            }
            drop(islands);
            worker.step();
        })
        .unwrap();

        let mut out: Verdicts = BTreeSet::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    let rendered = val.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(",");
                    for tp in flatten_transmission_ranges(tps) {
                        if tp <= last {
                            out.insert((rendered.clone(), tp));
                        }
                    }
                }
            }
        }
        out
    }

    /// Bounded ONCE and EVENTUALLY alone, nested and under the connectives on
    /// the fixtures' binary predicates, with a dated SINCE, a dated aggregation
    /// and a LETPAST over a bounded ONCE as controls.
    const ISLAND_FORMULAS: [&str; 14] = [
        "ONCE [0,3] A(x0,x1)",
        "ONCE [2,5] A(x0,x1)",
        "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)",
        "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [1,3] B(x0,x1))",
        "EVENTUALLY [0,3] A(x0,x1)",
        "EVENTUALLY [2,5] A(x0,x1)",
        "A(x0,x1) AND NOT (EVENTUALLY [0,3] B(x0,x1))",
        "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)",
        "ONCE [0,4] (EVENTUALLY [1,3] A(x0,x1))",
        "EVENTUALLY [0,3] (ONCE [2,4] A(x0,x1))",
        "A(x0,x1) AND NOT (B(x0,x1) SINCE [1,3] C(x0,x1))",
        "z <- CNT x; y (ONCE [0,4] A(x,y))",
        "LETPAST rec(x0,x1) = ONCE [1,2] (C(x0,x1) OR rec(x0,x1)) IN rec(x0,x1)",
    ];

    /// The tp = ts run on the straggler fixtures, in file order and with the
    /// straggler held back, against the dated run in file order. One worker:
    /// the islands' multi-worker runs are covered by the regression replays.
    #[test]
    fn tp_eq_ts_keeps_every_verdict_of_the_dated_run_under_elapsed_islands() {
        let mut nonempty = 0;
        let mut dated = Vec::new();
        for name in ["pf_straggler.csv", "pf_straggler_mid.csv"] {
            let (in_order, last) = fixture(name, false);
            let (held_back, _) = fixture(name, true);
            for policy in ISLAND_FORMULAS {
                let reference = run_islands(policy, &in_order, last, false);
                nonempty += !reference.is_empty() as usize;
                for (feed, lines) in [("in file order", &in_order), ("straggler held back", &held_back)] {
                    let tp_eq_ts = run_islands(policy, lines, last, true);
                    assert_eq!(
                        reference, tp_eq_ts,
                        "`{policy}` on {name}, {feed}: missing under --tp-eq-ts {:?}, extra {:?}",
                        reference.difference(&tp_eq_ts).collect::<Vec<_>>(),
                        tp_eq_ts.difference(&reference).collect::<Vec<_>>()
                    );
                    let other = run_islands(policy, lines, last, false);
                    if other != reference {
                        dated.push(format!(
                            "`{policy}` on {name}, {feed}: dated run misses {:?}, adds {:?}",
                            reference.difference(&other).collect::<Vec<_>>(),
                            other.difference(&reference).collect::<Vec<_>>()
                        ));
                    }
                }
            }
        }
        for d in &dated {
            eprintln!("note: {d}");
        }
        assert!(nonempty > ISLAND_FORMULAS.len(), "only {nonempty} references had verdicts");
    }
}
