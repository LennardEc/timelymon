//! The lazy negated SINCE join (operators::past_temporal::lazy_neg_since_join)
//! must answer `B AND ((NOT A) SINCE_I C)` exactly as the negated SINCE joined
//! with B: on random traces (repeated timestamps, gaps), under every feed order,
//! watermarked or settled time point by time point, and worker count, against
//! the plain plan in order at one worker; and under `--tp-eq-ts` on traces
//! that keep its promise, empty time points included.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{run, trace, Feed, Round, Verdicts};
    use crate::dataflow_constructor::dataflow_constructor::lazy_neg_since_shape;
    use crate::dataflow_constructor::evaluation_plan_generator::Expr::{self, *};
    use crate::dataflow_constructor::evaluation_plan_generator::{
        generate_evaluation_plan, optimize_evaluation_plan,
    };
    use crate::parse_formula;

    /// Bounded and unbounded windows with a = 0 and a > 0, either operand
    /// order, C wider than the key, a two-column key, no key (A without
    /// variables reaches every worker), B filtered or a union, and the join
    /// under an aggregation and under a temporal operator.
    const FORMULAS: [&str; 17] = [
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,*) C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,0] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,5] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,*) C(x0))",
        "((NOT A(x0)) SINCE [0,4] C(x0)) AND B(x0,x1)",
        "((NOT A(x0)) SINCE [1,*) C(x0)) AND B(x0,x1)",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,4] C2(x0,x1))",
        "B(x0,x1) AND ((NOT A2(x0,x1)) SINCE [0,*) C2(x0,x1))",
        "B(x0,x1) AND ((NOT (EXISTS y. A(y))) SINCE [0,3] C(x0))",
        "B(x0,x1) AND ((NOT (EXISTS y. A(y))) SINCE [0,*) (EXISTS z. C(z)))",
        "(B(x0,x1) AND NOT x1 = 1) AND ((NOT A(x0)) SINCE [0,*) C(x0))",
        "(B(x0,x1) OR E(x0,x1)) AND ((NOT A(x0)) SINCE [1,4] C(x0))",
        "c <- CNT x1; x0 (B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0)))",
        "ONCE [0,2] (B(x0,x1) AND ((NOT A(x0)) SINCE [0,*) C(x0)))",
        "ONCE [1,2] (B(x0,x1) AND ((NOT A(x0)) SINCE [0,*) C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] (C(x0) AND NOT A(x0)))",
    ];

    /// A `[0,b]` ONCE outside a LETPAST keeps its data input off its owed
    /// tail, so at two workers a fact still in flight to it when its time
    /// input has passed that time point has its window emitted uncovered and
    /// lost (a known multi-worker defect of this line, the plain plan included,
    /// more often under the lazy join, whose verdicts come later than the time
    /// stream). One worker only; `ONCE [1,2]` covers a temporal operator over
    /// the join at two.
    const ONE_WORKER_ONLY: &str = FORMULAS[14];

    fn has_lazy_shape(plan: &Expr) -> bool {
        let here = matches!(plan, Join(l, r) if lazy_neg_since_shape(l, r).is_some());
        here || match plan {
            Join(l, r) | UnionJoin(l, r) | Antijoin(l, r) | Since(l, r, _) | NegSince(l, r, _) => {
                has_lazy_shape(l) || has_lazy_shape(r)
            }
            Once(e, _) | Eventually(e, _) | Not(e) | Project(_, e) | Aggregation(_, _, _, _, e) => {
                has_lazy_shape(e)
            }
            _ => false,
        }
    }

    #[test]
    fn every_formula_takes_the_lazy_join() {
        for policy in FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(has_lazy_shape(&plan), "`{policy}` is not routed to the lazy join: {plan:?}");
        }
    }

    fn check(policy: &str, nonempty: &mut usize, skipped: &mut usize) {
        for seed in 1..=3u64 {
            for ts_is_tp in [false, true] {
                let rounds = trace(seed, ts_is_tp);
                let reference = run(policy, &rounds, 1, Feed::Together, false, false);
                *nonempty += !reference.is_empty() as usize;
                let worker_counts: &[usize] = if policy == ONE_WORKER_ONLY { &[1] } else { &[1, 2] };
                for &workers in worker_counts {
                    for feed in [
                        Feed::Together,
                        Feed::DataThenTime,
                        Feed::DataLeads,
                        Feed::Shuffled(seed * 7),
                        Feed::Elapsed(seed * 11),
                    ] {
                        let mut modes = vec![false];
                        if ts_is_tp {
                            modes.push(true);
                        }
                        for flag in modes {
                            let lazy = run(policy, &rounds, workers, feed, true, flag);
                            assert_eq!(
                                reference, lazy,
                                "`{policy}`, seed {seed}, ts = tp {ts_is_tp}, --tp-eq-ts {flag}, \
                                 {workers} worker(s), {feed:?}: lazy misses {:?}, adds {:?}",
                                reference.difference(&lazy).collect::<Vec<_>>(),
                                lazy.difference(&reference).collect::<Vec<_>>()
                            );
                        }
                    }
                }
                if !ts_is_tp {
                    check_missing_timestamps(policy, &rounds, seed, skipped);
                }
            }
        }
    }

    /// The plain SINCE of FORMULAS' plain shapes, B(x0,x1) joined with it.
    const SINCE_ALONE: [(&str, &str); 9] = [
        (FORMULAS[0], "(NOT A(x0)) SINCE [0,*) C(x0)"),
        (FORMULAS[1], "(NOT A(x0)) SINCE [0,3] C(x0)"),
        (FORMULAS[2], "(NOT A(x0)) SINCE [0,0] C(x0)"),
        (FORMULAS[3], "(NOT A(x0)) SINCE [2,5] C(x0)"),
        (FORMULAS[4], "(NOT A(x0)) SINCE [2,*) C(x0)"),
        (FORMULAS[5], "(NOT A(x0)) SINCE [0,4] C(x0)"),
        (FORMULAS[6], "(NOT A(x0)) SINCE [1,*) C(x0)"),
        (FORMULAS[7], "(NOT A(x0)) SINCE [0,4] C2(x0,x1)"),
        (FORMULAS[8], "(NOT A2(x0,x1)) SINCE [0,*) C2(x0,x1)"),
    ];

    /// The plain plan, None where its negated SINCE panics: an unwrap in the
    /// [a,b] clean-up on a C without a timestamp (fixed on development in the
    /// plain operator by 7ac6301d, not on this line).
    fn plain_unless_it_panics(policy: &str, rounds: &[Round], workers: usize, feed: Feed) -> Option<Verdicts> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(policy, rounds, workers, feed, false, false))).ok()
    }

    /// Time points without a timestamp. The plain plan is no reference there
    /// on this line: its negated SINCE answers a bounded window at a time
    /// point without a timestamp once a later timestamp bounds it, after its
    /// owed set has passed that time point, so the verdict leaves relabelled
    /// upward (the waiver) and the join has closed the time point already, at
    /// one worker always, at two on some schedules; and its [a,b] clean-up
    /// panics (see `plain_unless_it_panics`). Development fixed both in the
    /// plain operator (7ac6301d). So the lazy join must give the same
    /// verdicts at one and two workers, and with the time points (timestamps
    /// included) in a random order, those of the plain SINCE alone (whose
    /// verdicts keep their time points through the relabelling) joined with B
    /// where the formula is a plain shape, and every verdict the plain plan
    /// keeps where the formula is monotone in them (not under CNT).
    fn check_missing_timestamps(policy: &str, rounds: &[Round], seed: u64, skipped: &mut usize) {
        let feed = Feed::MissingTimestamps(seed);
        let worker_counts: &[usize] = if policy == ONE_WORKER_ONLY { &[1] } else { &[1, 2] };
        let lazy = run(policy, rounds, 1, feed, true, false);
        if worker_counts.contains(&2) {
            let lazy2 = run(policy, rounds, 2, feed, true, false);
            assert_eq!(
                lazy, lazy2,
                "`{policy}`, seed {seed}, {feed:?}: lazy at 2 workers misses {:?}, adds {:?}",
                lazy.difference(&lazy2).collect::<Vec<_>>(),
                lazy2.difference(&lazy).collect::<Vec<_>>()
            );
        }
        // Timestamps out of order: a bounded window at a time point without a
        // timestamp is answered only once no nearer timestamp after it can
        // still come.
        for order in [seed * 7, seed * 13] {
            let shuffled = Feed::MissingTimestampsShuffled(seed, order);
            for &workers in worker_counts {
                let got = run(policy, rounds, workers, shuffled, true, false);
                assert_eq!(
                    lazy, got,
                    "`{policy}`, seed {seed}, {workers} worker(s), {shuffled:?}: against the timestamps in order, \
                     lazy misses {:?}, adds {:?}",
                    lazy.difference(&got).collect::<Vec<_>>(),
                    got.difference(&lazy).collect::<Vec<_>>()
                );
            }
        }
        if let Some((_, since)) = SINCE_ALONE.iter().find(|(f, _)| *f == policy) {
            match plain_unless_it_panics(since, rounds, 1, feed) {
                Some(holds) => {
                    let expected = joined_with_b(rounds, &holds);
                    assert_eq!(
                        expected, lazy,
                        "`{policy}`, seed {seed}, {feed:?}: against `{since}` joined with B, \
                         lazy misses {:?}, adds {:?}",
                        expected.difference(&lazy).collect::<Vec<_>>(),
                        lazy.difference(&expected).collect::<Vec<_>>()
                    );
                }
                None => *skipped += 1,
            }
        }
        if !policy.contains("CNT") {
            for &workers in worker_counts {
                match plain_unless_it_panics(policy, rounds, workers, feed) {
                    Some(plain) => assert!(
                        plain.is_subset(&lazy),
                        "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: lazy misses {:?}",
                        plain.difference(&lazy).collect::<Vec<_>>()
                    ),
                    None => *skipped += 1,
                }
            }
        }
    }

    /// The facts B(x0,x1) at the time points where the SINCE holds for their
    /// x0 (C over x0) or (x0,x1) (C over both).
    fn joined_with_b(rounds: &[Round], holds: &Verdicts) -> Verdicts {
        let mut out = Verdicts::new();
        for (tp, _, facts) in rounds {
            for fact in facts {
                let Some(args) = fact.strip_prefix("B(").and_then(|f| f.strip_suffix(')')) else {
                    continue;
                };
                let x0 = args.split(',').next().unwrap();
                if holds.contains(&(x0.to_string(), *tp)) || holds.contains(&(args.to_string(), *tp)) {
                    out.insert((args.to_string(), *tp));
                }
            }
        }
        out
    }

    #[test]
    fn lazy_join_keeps_every_verdict_of_the_plain_plan() {
        let mut nonempty = 0;
        let mut skipped = 0;
        for policy in FORMULAS {
            check(policy, &mut nonempty, &mut skipped);
        }
        eprintln!("note: the plain plan panicked on {skipped} runs with time points without a timestamp");
        // Not vacuous: most references hold verdicts.
        assert!(nonempty > FORMULAS.len() * 4, "only {nonempty} references had verdicts");
    }

    /// `--tp-eq-ts` across empty time points (time points without facts,
    /// between ones the input names): under the flag each is a time point of
    /// the trace with its number as timestamp, which the monitor's source
    /// gives it. B, C and the windows inside (ONCE, which keeps the time
    /// stream's sequence) hold only at time points of the trace, so the
    /// window is arithmetic. Windows inside have a lower bound a > 0: a
    /// `[0,b]` or `[0,*)` ONCE at two workers is a known multi-worker defect
    /// of this line.
    const GAP_FORMULAS: [&str; 10] = [
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,5] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [1,*) C(x0))",
        "B(x0,x1) AND ((NOT (ONCE [1,2] A(x0))) SINCE [2,5] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] (ONCE [1,*) C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,5] (ONCE [1,2] C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [1,3] (C(x0) OR (ONCE [1,1] C(x0))))",
        "B(x0,x1) AND ((NOT (ONCE [1,2] A(x0))) SINCE [1,4] (ONCE [1,*) C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,2] (ONCE [1,*) C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [1,1] (ONCE [1,3] C(x0)))",
    ];

    /// Under `--tp-eq-ts` the verdicts are those without it on the same time
    /// stream, every time point fed its timestamp, the empty ones included:
    /// the lazy join with the flag at one and two workers, in order, shuffled
    /// and settled time point by time point, against the lazy join without it
    /// in order at one, and that against the plain plan.
    #[test]
    fn tp_eq_ts_keeps_the_verdicts_across_empty_time_points() {
        let mut nonempty = 0;
        for policy in GAP_FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(has_lazy_shape(&plan), "`{policy}` is not routed to the lazy join: {plan:?}");
            for seed in 1..=4u64 {
                let rounds = trace(seed, true);
                assert!(rounds.iter().any(|(_, _, facts)| facts.is_empty()), "seed {seed}: no empty time point");
                let dated = run(policy, &rounds, 1, Feed::Together, true, false);
                nonempty += !dated.is_empty() as usize;
                let plain = run(policy, &rounds, 1, Feed::Together, false, false);
                assert_eq!(
                    plain, dated,
                    "`{policy}`, seed {seed}: lazy misses {:?}, adds {:?}",
                    plain.difference(&dated).collect::<Vec<_>>(),
                    dated.difference(&plain).collect::<Vec<_>>()
                );
                for workers in [1, 2] {
                    for feed in [Feed::Together, Feed::Shuffled(seed * 5), Feed::Elapsed(seed * 3)] {
                        let eq = run(policy, &rounds, workers, feed, true, true);
                        assert_eq!(
                            dated, eq,
                            "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: --tp-eq-ts misses {:?}, adds {:?}",
                            dated.difference(&eq).collect::<Vec<_>>(),
                            eq.difference(&dated).collect::<Vec<_>>()
                        );
                    }
                }
            }
        }
        assert!(nonempty > GAP_FORMULAS.len() * 3, "only {nonempty} references had verdicts");
    }
}
