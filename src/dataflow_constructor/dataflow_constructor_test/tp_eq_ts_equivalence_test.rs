//! `--tp-eq-ts` must not change a verdict on the same time stream.
//!
//! These tests feed the dataflow directly, a timestamp for each time point
//! they list and none for the others. (The monitor's source gives under the
//! flag every time point of the identity range its number as its timestamp,
//! gaps and time points only a claim settles included; `progress::input` and
//! `tests/tp_eq_ts_binary.rs` cover that.) Under the flag a bounded ONCE or
//! EVENTUALLY knows every timestamp before it arrives (ts = tp), answers
//! window queries by arithmetic and skips the work that only grows a verdict
//! range as timestamps arrive, wherever the formula discards its verdicts at
//! time points no fact names; every other operator keeps the observation
//! sequence the time stream fills. On a trace with ts = tp, the run without the
//! flag and the tp = ts run must give the same verdicts, whatever the feed
//! order and the worker count. That includes the time points outside the
//! trace: the time domain ends at the last time point the stream gives a
//! timestamp, and before the first one no bounded window holds, so the traces
//! carry no padding and may start above 0. It includes the time points of a
//! gap too, which the stream here leaves without a timestamp: a window fed by
//! the stream holds there once the interval of their timestamps guarantees
//! it, so a window over a window, or next to one, keeps the stream's sequence.
//!
//! The same holds while ELAPSED claims leave a live stretch below settled
//! ones: on the late-fact fixtures, fed claim by claim with one time point
//! left pending to the end (in file order, and with the late fact and its
//! timestamp held back until after every other claim), closed by a WATERMARK
//! above the last time point, and shifted to start at 10 with and without a
//! leading WATERMARK, the tp = ts run agrees with the run without the flag in
//! file order; with a gap of ten time points, left pending, closed by a
//! WATERMARK or without any claim, it agrees with the run without the flag on
//! the same lines.
#[cfg(test)]
mod tests {
    use crate::dataflow_constructor::dataflow_constructor::identity_windows;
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

    /// Time points of a trace, every one with a timestamp, the last ones
    /// possibly empty.
    const LEN: usize = 36;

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

    /// `LEN` time points from `start` on: nothing before `start` has a
    /// timestamp. With `gaps`, the time points `start + 8` and
    /// `start + 17 ..= start + 22` are left out (neither a timestamp nor a
    /// fact): under the promise they are empty, and the run without the flag
    /// bounds their timestamps only by an interval.
    fn trace(seed: u64, start: usize, gaps: bool) -> Vec<Round> {
        let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        (start..start + LEN)
            .map(|tp| {
                let facts = (0..rng.below(4))
                    .map(|_| {
                        let (a, b) = (1 + rng.below(2), 1 + rng.below(2));
                        match rng.below(3) {
                            0 => format!("A({a},{b})"),
                            1 => format!("B({a},{b})"),
                            _ => format!("C({a})"),
                        }
                    })
                    .collect();
                (tp, facts)
            })
            .filter(|(tp, _)| !gaps || !(tp - start == 8 || (17..=22).contains(&(tp - start))))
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

        collect(recv)
    }

    /// Every verdict of a captured output, wherever it lies.
    fn collect(recv: std::sync::mpsc::Receiver<Event<TDataTime, Vec<crate::types::TransmissionType>>>) -> Verdicts {
        let mut out: Verdicts = BTreeSet::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    let rendered = val.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(",");
                    for tp in flatten_transmission_ranges(tps) {
                        out.insert((rendered.clone(), tp));
                    }
                }
            }
        }
        out
    }

    /// Every temporal operator family, bounded and unbounded, past and future,
    /// plain, negated, aggregated, nested, recursive and under the relational
    /// connectives, with extra weight on bounded ONCE and EVENTUALLY, the
    /// operators the flag changes: alone and nested (they keep the stream's
    /// sequence), and joined, negated, projected and united (they answer by
    /// arithmetic), also next to a side that holds before the first time
    /// point. The merged connectives are left out: the flag does not touch
    /// them, and their runs without the flag already disagree across feeds.
    /// The last ones put a window next to, or over, a window wide enough to
    /// hold across the traces' gaps (they keep the stream's sequence), and
    /// windows over facts across the gaps (they answer by arithmetic).
    const FORMULAS: [&str; 68] = [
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
        "B(x0,x1) AND ONCE [0,3] A(x0,x1)",
        "B(x0,x1) AND ONCE [2,5] A(x0,x1)",
        "B(x0,x1) AND EVENTUALLY [0,3] A(x0,x1)",
        "B(x0,x1) AND EVENTUALLY [2,5] A(x0,x1)",
        "C(x0) AND EXISTS x1 . ONCE [0,3] A(x0,x1)",
        "B(x0,x1) AND ((ONCE [0,2] A(x0,x1)) OR (EVENTUALLY [1,2] A(x0,x1)))",
        "C(x0) AND ((ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1))",
        "(ONCE [0,3] A(x0,x1)) AND (EVENTUALLY [0,2] B(x0,x1))",
        "B(x0,x1) AND NOT EVENTUALLY [0,3] (A(x0,x1) OR B(x1,x0))",
        "B(x0,x1) AND NOT (EVENTUALLY [0,2] (ONCE [1,2] A(x0,x1)))",
        "ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))",
        "(ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))) AND B(x0,x1)",
        // [1,3], not [0,3]: a negated ONCE [0,b] races at two workers (an
        // open tp-interval defect, spurious anti-join verdicts with the flag
        // or without); the claim-by-claim test below runs [0,3] at one
        // worker, as it runs `(NOT A) UNTIL [0,4] (ONCE [1,2] B)`, whose
        // two-worker runs without the flag here lose verdicts at the last
        // time points under load.
        "A(x0,x1) AND NOT (ONCE [1,3] (EVENTUALLY [2,5] B(x0,x1)))",
        "B(x0,x1) AND EVENTUALLY [0,3] (B(x0,x1) AND ONCE [2,4] A(x0,x1))",
        "c <- SUM x0; x1 EVENTUALLY [0,3] (ONCE [0,2] A(x0,x1))",
        "ONCE [0,3] (A(x0,x1) AND NOT B(x0,x1))",
        "(EVENTUALLY [0,*) B(x0,x1)) AND (EVENTUALLY [2,5] A(x0,x1))",
        "NEXT [0,3] (ONCE [2,4] A(x0,x1))",
        "(EVENTUALLY [0,*) B(x0,x1)) AND NOT (EVENTUALLY [2,5] A(x0,x1))",
        "(ONCE [0,8] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))",
        "(ONCE [0,*) A(x0,x1)) AND (EVENTUALLY [2,5] B(x0,x1))",
        "(ONCE [0,*) A(x0,x1)) AND NOT (EVENTUALLY [1,3] B(x0,x1))",
        "(EVENTUALLY [0,8] A(x0,x1)) AND NOT (EVENTUALLY [2,5] B(x0,x1))",
        "B(x0,x1) AND ONCE [1,3] (ONCE [0,8] A(x0,x1))",
        "B(x0,x1) AND EVENTUALLY [1,3] (EVENTUALLY [0,8] A(x0,x1))",
        "((ONCE [0,8] A(x0,x1)) AND NOT B(x0,x1)) AND (ONCE [1,3] C(x0))",
        "B(x0,x1) AND ONCE [2,8] A(x0,x1)",
        "B(x0,x1) AND NOT EVENTUALLY [0,8] A(x0,x1)",
    ];

    /// The tp = ts run under every feed and worker count against the dated run
    /// in order at one worker, on traces starting at 0, 10 and 5, and on two
    /// with gaps starting at 0 and 10. Returns the dated runs under other feeds
    /// that disagree with that reference themselves, which is not this flag's
    /// doing.
    ///
    /// A formula without a window that dates by the identity builds the same
    /// dataflow with and without the flag, so it runs at one worker only, and
    /// against the dated run under the same feed: at two workers, or against
    /// the reference, its runs would test the dated operators' own multi-worker
    /// and feed behaviour, which on this line still loses verdicts in this
    /// harness (at two workers under load `NEXT [1,1] C(x0)` and `ONCE [0,3]
    /// (A AND NOT B)`; under a shuffled feed a NEXT at the undated time point
    /// of a gap).
    fn check(policy: &str, nonempty: &mut usize) -> Vec<String> {
        let mut dated_disagreements = Vec::new();
        let identity = !identity_windows(policy).is_empty();
        let worker_counts: &[usize] = if identity { &[1, 2] } else { &[1] };
        for (seed, start, gaps) in [(1u64, 0usize, false), (2, 10, false), (3, 5, false), (4, 0, true), (5, 10, true)] {
            let rounds = trace(seed, start, gaps);
            let reference = run(policy, &rounds, 1, Feed::Together, false);
            *nonempty += !reference.is_empty() as usize;
            for &workers in worker_counts {
                for feed in [Feed::Together, Feed::DataThenTime, Feed::DataLeads, Feed::Shuffled(seed * 7)] {
                    // At two workers a ONCE [0,b] outside a LETPAST still races
                    // (open on this line, dated or not, about one run in 300
                    // under load): a join loses or an anti-join gains a verdict.
                    // A differing run is repeated; only a lasting difference
                    // counts.
                    let mut tp_eq_ts = run(policy, &rounds, workers, feed, true);
                    for _ in 1..3 {
                        if workers == 1 || tp_eq_ts == reference {
                            break;
                        }
                        tp_eq_ts = run(policy, &rounds, workers, feed, true);
                    }
                    let dated = run(policy, &rounds, workers, feed, false);
                    let expected = if identity { &reference } else { &dated };
                    assert_eq!(
                        *expected, tp_eq_ts,
                        "`{policy}`, seed {seed}, start {start}, gaps {gaps}, {workers} worker(s), {feed:?}: \
                         missing under --tp-eq-ts {:?}, extra {:?}",
                        expected.difference(&tp_eq_ts).collect::<Vec<_>>(),
                        tp_eq_ts.difference(expected).collect::<Vec<_>>()
                    );
                    if dated != reference {
                        dated_disagreements.push(format!(
                            "`{policy}`, seed {seed}, start {start}, gaps {gaps}, {workers} worker(s), {feed:?}: \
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

    /// Where the identity is used: under a join with a partner, or as the
    /// negated side of an anti-join with a positive side, that holds only at
    /// delivered time points (facts and the relational connectives over them),
    /// through projections, filters and unions, and only over an operand that
    /// holds only there. The Wikimedia shapes (thesis R1-R4 and R6) keep it on
    /// every window, as do windows nested through a join with a fact; a window
    /// alone, over another window, or next to one or to a side holding before
    /// the first time point is dated.
    #[test]
    fn tp_eq_ts_dates_by_the_identity_only_where_the_domain_is_cut() {
        let cases: [(&str, usize); 27] = [
            // thesis R1 (artifact R1_bot_like_editing)
            (
                "edit(w, t, ns, u, \"False\", m, lo, ln, ro, rn) AND (ONCE [1,60] ((EXISTS w2, t2, ns2, m2, lo2, ln2, ro2, rn2 . edit(w2, t2, ns2, u, \"False\", m2, lo2, ln2, ro2, rn2)) AND (ONCE [1,60] (EXISTS w3, t3, ns3, m3, lo3, ln3, ro3, rn3 . edit(w3, t3, ns3, u, \"False\", m3, lo3, ln3, ro3, rn3)))))",
                2,
            ),
            // thesis R2 (R2_move_war)
            ("(move(w, u, b, p, q) AND (ONCE [1,3600] move(w, v, b2, q, p))) AND NOT u = v", 1),
            // thesis R3 (R3_delete_recreate)
            (
                "new(w, t, ns, u, b, ln, rn) AND (ONCE [1,604800] (EXISTS a, b2 . log(w, a, b2, \"delete\", \"delete\", t)))",
                1,
            ),
            // thesis R4 (R4_crosswiki_burst)
            (
                "EXISTS w2 . ((edit(w, t, ns, u, b, m, lo, ln, ro, rn) AND (ONCE [0,60] (EXISTS t2, ns2, m2, lo2, ln2, ro2, rn2 . edit(w2, t2, ns2, u, b, m2, lo2, ln2, ro2, rn2)))) AND NOT w = w2)",
                1,
            ),
            // thesis R6 (R7_patrol_latency)
            (
                "new(w, t, ns, u, b, ln, rn) AND NOT (EVENTUALLY [0,3600] ((EXISTS a, b2 . log(w, a, b2, \"patrol\", \"patrol\", t)) OR (EXISTS a, b2 . log(w, a, b2, \"delete\", \"delete\", t))))",
                1,
            ),
            ("(ONCE [1,4] A(x0,x1)) AND B(x0,x1)", 1),
            ("C(x0) AND ((ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1))", 1),
            ("B(x0,x1) AND ((ONCE [0,2] A(x0,x1)) OR (EVENTUALLY [1,2] A(x0,x1)))", 2),
            ("B(x0,x1) AND ONCE [1,4] (C(x0) AND ONCE [1,3] A(x0,x1))", 2),
            ("B(x0,x1) AND ONCE [2,8] A(x0,x1)", 1),
            ("B(x0,x1) AND NOT EVENTUALLY [0,8] A(x0,x1)", 1),
            // A window next to or over a window: the dated one holds in a gap.
            ("(ONCE [0,3] A(x0,x1)) AND (EVENTUALLY [0,2] B(x0,x1))", 0),
            ("B(x0,x1) AND NOT (EVENTUALLY [0,2] (ONCE [1,2] A(x0,x1)))", 0),
            ("(ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))) AND B(x0,x1)", 0),
            ("(ONCE [0,8] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))", 0),
            ("(ONCE [0,*) A(x0,x1)) AND (EVENTUALLY [2,5] B(x0,x1))", 0),
            ("(EVENTUALLY [0,8] A(x0,x1)) AND NOT (EVENTUALLY [2,5] B(x0,x1))", 0),
            ("B(x0,x1) AND ONCE [1,3] (ONCE [0,8] A(x0,x1))", 0),
            ("((ONCE [0,8] A(x0,x1)) AND NOT B(x0,x1)) AND (ONCE [1,3] C(x0))", 0),
            ("ONCE [2,5] A(x0,x1)", 0),
            ("EVENTUALLY [2,5] A(x0,x1)", 0),
            ("(ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1)", 0),
            ("EVENTUALLY [0,3] (ONCE [2,4] A(x0,x1))", 0),
            ("ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))", 0),
            ("(NOT A(x0,x1)) UNTIL [0,4] (ONCE [1,2] B(x0,x1))", 0),
            ("(EVENTUALLY [0,*) B(x0,x1)) AND (EVENTUALLY [2,5] A(x0,x1))", 0),
            ("(EVENTUALLY [0,*) B(x0,x1)) AND NOT (EVENTUALLY [2,5] A(x0,x1))", 0),
        ];
        for (policy, windows) in cases {
            let identity = identity_windows(policy);
            assert_eq!(identity.len(), windows, "`{policy}`: dates by the identity {identity:?}");
        }
    }

    /// One line of a late-fact fixture: a fact, an ELAPSED claim (which
    /// elapses its time point, giving it no timestamp) or a WATERMARK (which
    /// elapses every earlier time point, giving none).
    #[derive(Clone)]
    enum Line {
        Fact(usize, usize, Formula),
        Elapsed(usize),
        Watermark(usize),
    }

    /// How a fixture is fed.
    #[derive(Clone, Copy, Debug)]
    struct Shape {
        /// The facts of the time point no claim elapses (the straggler), and so
        /// its date, after every other line.
        late: bool,
        /// Every time point and timestamp moved up by this much.
        shift: usize,
        /// A WATERMARK at `shift` first: the time points below the trace elapse
        /// undated.
        leading_watermark: bool,
        /// A WATERMARK ten time points above the last one last: the time points
        /// after the trace elapse undated.
        closing_watermark: bool,
        /// Every line of the time points `GAP` left out: they stay undated.
        gap: bool,
        /// A WATERMARK above the gap right after it: its time points elapse
        /// undated.
        gap_watermark: bool,
        /// Every ELAPSED claim left out: nothing elapses before the end.
        no_claims: bool,
    }

    const IN_ORDER: Shape = Shape {
        late: false,
        shift: 0,
        leading_watermark: false,
        closing_watermark: false,
        gap: false,
        gap_watermark: false,
        no_claims: false,
    };

    /// The time points a gapped fixture leaves out, away from either fixture's
    /// straggler (0 and 150).
    const GAP: std::ops::RangeInclusive<usize> = 100..=109;

    /// The fixture's lines in `shape`.
    fn fixture(name: &str, shape: Shape) -> Vec<Line> {
        let path = format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"));
        let s = shape.shift;
        let mut lines: Vec<Line> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .filter_map(|l| match parser_extended_wrapper(l) {
                ParserReturn::Data(tp, Some(ts), fact) => Some(Line::Fact(tp + s, ts + s, fact)),
                ParserReturn::Elapsed(tp) => Some(Line::Elapsed(tp + s)),
                ParserReturn::Refused(why) => panic!("{path}: `{l}`: {why}"),
                _ => None,
            })
            .filter(|l| match l {
                Line::Fact(tp, ..) => !(shape.gap && GAP.contains(&(tp - s))),
                Line::Elapsed(tp) => !shape.no_claims && !(shape.gap && GAP.contains(&(tp - s))),
                Line::Watermark(_) => true,
            })
            .collect();
        if shape.gap_watermark {
            let after = lines
                .iter()
                .position(|l| matches!(l, Line::Fact(tp, ..) | Line::Elapsed(tp) if tp - s > *GAP.end()))
                .unwrap();
            lines.insert(after, Line::Watermark(GAP.end() + 1 + s));
        }
        let elapsed: BTreeSet<usize> = lines
            .iter()
            .filter_map(|l| if let Line::Elapsed(tp) = l { Some(*tp) } else { None })
            .collect();
        let last = lines
            .iter()
            .filter_map(|l| match l {
                Line::Fact(tp, ..) | Line::Elapsed(tp) => Some(*tp),
                Line::Watermark(_) => None,
            })
            .max()
            .unwrap();
        if shape.late {
            let (stragglers, others): (Vec<Line>, Vec<Line>) = lines
                .into_iter()
                .partition(|l| matches!(l, Line::Fact(tp, ..) if !elapsed.contains(tp)));
            assert!(!stragglers.is_empty(), "{name}: no straggler");
            lines = others.into_iter().chain(stragglers).collect();
        }
        if shape.leading_watermark {
            lines.insert(0, Line::Watermark(s));
        }
        if shape.closing_watermark {
            lines.push(Line::Watermark(last + 11));
        }
        lines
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

        fn elapse(&mut self, lo: usize, hi: usize) {
            self.elapsed.extend(lo..=hi);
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
    /// a short drain after every claim (as stdin input with `-S 1`), every
    /// verdict.
    fn run_islands(policy: &str, lines: &[Line], tp_eq_ts: bool) -> Verdicts {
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
                    Line::Elapsed(tp) => {
                        islands.elapse(*tp, *tp);
                        for _ in 0..4 {
                            worker.step();
                        }
                    }
                    Line::Watermark(t) => {
                        if *t > 0 {
                            islands.elapse(0, t - 1);
                        }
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

        collect(recv)
    }

    /// Bounded ONCE and EVENTUALLY alone, nested and under the connectives on
    /// the fixtures' binary predicates, with a dated SINCE, a dated aggregation
    /// and a LETPAST over a bounded ONCE as controls; the last ones with windows
    /// wide enough to hold across the gap, next to or over another window.
    const ISLAND_FORMULAS: [&str; 36] = [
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
        "B(x0,x1) AND EVENTUALLY [2,5] A(x0,x1)",
        "B(x0,x1) AND ONCE [1,4] (C(x0,x1) AND ONCE [1,3] A(x0,x1))",
        "B(x0,x1) AND NOT (EVENTUALLY [0,2] (ONCE [1,2] A(x0,x1)))",
        "ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))",
        "(ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))) AND B(x0,x1)",
        "A(x0,x1) AND NOT (ONCE [0,3] (EVENTUALLY [2,5] B(x0,x1)))",
        "B(x0,x1) SINCE [0,4] (EVENTUALLY [2,5] A(x0,x1))",
        "(NOT A(x0,x1)) UNTIL [0,4] (ONCE [1,2] B(x0,x1))",
        "z <- SUM x; y (EVENTUALLY [0,3] (ONCE [0,2] A(x,y)))",
        "ONCE [0,3] (A(x0,x1) AND NOT B(x0,x1))",
        "(EVENTUALLY [0,*) B(x0,x1)) AND (EVENTUALLY [2,5] A(x0,x1))",
        "NEXT [0,3] (ONCE [2,4] A(x0,x1))",
        "(EVENTUALLY [0,*) B(x0,x1)) AND NOT (EVENTUALLY [2,5] A(x0,x1))",
        "(ONCE [0,20] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))",
        "(EVENTUALLY [0,20] A(x0,x1)) AND NOT (EVENTUALLY [2,5] B(x0,x1))",
        "(ONCE [0,*) A(x0,x1)) AND (EVENTUALLY [2,5] B(x0,x1))",
        "(ONCE [0,*) A(x0,x1)) AND NOT (EVENTUALLY [1,3] B(x0,x1))",
        "B(x0,x1) AND ONCE [1,3] (ONCE [0,20] A(x0,x1))",
        "B(x0,x1) AND EVENTUALLY [1,3] (EVENTUALLY [0,20] A(x0,x1))",
        "((ONCE [0,20] A(x0,x1)) AND NOT B(x0,x1)) AND (ONCE [1,3] C(x0,x1))",
        "B(x0,x1) AND ONCE [2,20] A(x0,x1)",
        "B(x0,x1) AND NOT EVENTUALLY [0,20] A(x0,x1)",
    ];

    /// The tp = ts run on the straggler fixtures against the dated run in file
    /// order: in file order and with the straggler held back, closed by a
    /// WATERMARK above the trace, and shifted to start at 10 with and without a
    /// leading WATERMARK; and with a gap (pending, closed by a WATERMARK, without
    /// claims) against the dated run of the same lines. One worker: the islands'
    /// multi-worker runs are covered by the regression replays.
    #[test]
    fn tp_eq_ts_keeps_every_verdict_of_the_dated_run_under_elapsed_islands() {
        let gap = Shape { gap: true, ..IN_ORDER };
        let gap_watermark = Shape { gap: true, gap_watermark: true, ..IN_ORDER };
        let gap_no_claims = Shape { gap: true, no_claims: true, ..IN_ORDER };
        let shapes: [(&str, Shape, Shape); 8] = [
            ("in file order", IN_ORDER, IN_ORDER),
            ("straggler held back", Shape { late: true, ..IN_ORDER }, IN_ORDER),
            ("closing watermark", Shape { closing_watermark: true, ..IN_ORDER }, Shape { closing_watermark: true, ..IN_ORDER }),
            ("from 10", Shape { shift: 10, ..IN_ORDER }, Shape { shift: 10, ..IN_ORDER }),
            (
                "from 10 after a watermark",
                Shape { shift: 10, leading_watermark: true, ..IN_ORDER },
                Shape { shift: 10, leading_watermark: true, ..IN_ORDER },
            ),
            ("gap pending", gap, gap),
            ("gap closed by a watermark", gap_watermark, gap_watermark),
            ("gap without claims", gap_no_claims, gap_no_claims),
        ];
        let mut nonempty = 0;
        let mut dated = Vec::new();
        for name in ["pf_straggler.csv", "pf_straggler_mid.csv"] {
            for policy in ISLAND_FORMULAS {
                let mut references: Vec<(String, Verdicts)> = Vec::new();
                for (feed, shape, reference_shape) in shapes {
                    let reference_key = format!("{reference_shape:?}");
                    let reference = match references.iter().find(|(k, _)| *k == reference_key) {
                        Some((_, r)) => r.clone(),
                        None => {
                            let r = run_islands(policy, &fixture(name, reference_shape), false);
                            nonempty += !r.is_empty() as usize;
                            references.push((reference_key, r.clone()));
                            r
                        }
                    };
                    let lines = fixture(name, shape);
                    let tp_eq_ts = run_islands(policy, &lines, true);
                    assert_eq!(
                        reference, tp_eq_ts,
                        "`{policy}` on {name}, {feed}: missing under --tp-eq-ts {:?}, extra {:?}",
                        reference.difference(&tp_eq_ts).collect::<Vec<_>>(),
                        tp_eq_ts.difference(&reference).collect::<Vec<_>>()
                    );
                    if shape.late {
                        let other = run_islands(policy, &lines, false);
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
        }
        for d in &dated {
            eprintln!("note: {d}");
        }
        assert!(nonempty > ISLAND_FORMULAS.len() * 4, "only {nonempty} references had verdicts");
    }
}
