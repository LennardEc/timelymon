//! The lazy negated SINCE join (operators::past_temporal::lazy_neg_since_join)
//! must answer `B AND ((NOT A) SINCE_I C)` exactly as the negated SINCE joined
//! with B: on random traces (repeated timestamps, gaps), under every feed order,
//! watermarked or settled time point by time point, with timestamps that come
//! late, and worker count, against the plain plan in order at one worker; and
//! under `--tp-eq-ts` on traces that keep its promise, empty time points
//! included.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{run, trace, Feed, Late, Round, Verdicts};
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

    fn check(policy: &str, nonempty: &mut usize) {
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
                    check_late_timestamps(policy, &rounds, seed, &reference);
                }
            }
        }
    }

    /// Time points whose timestamps come late (their facts in place, their
    /// timestamps after the time points above them), in order, with the
    /// time points delayed, and settled time point by time point in a random
    /// order, where the time points above a late one settle while it waits:
    /// the lazy join and the plain plan, at one worker and at two, give what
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
                for lazy in [false, true] {
                    let got = run(policy, rounds, workers, feed, lazy, false);
                    assert_eq!(
                        reference,
                        &got,
                        "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}, lazy {lazy}: misses {:?}, adds {:?}",
                        reference.difference(&got).collect::<Vec<_>>(),
                        got.difference(reference).collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    #[test]
    fn lazy_join_keeps_every_verdict_of_the_plain_plan() {
        let mut nonempty = 0;
        for policy in FORMULAS {
            check(policy, &mut nonempty);
        }
        // Not vacuous: most references hold verdicts.
        assert!(nonempty > FORMULAS.len() * 4, "only {nonempty} references had verdicts");
    }

    /// `--tp-eq-ts` across empty time points (time points without facts,
    /// between ones the input names): under the flag each is a time point of
    /// the trace with its number as timestamp, which the monitor's source
    /// gives it. B, C and the windows inside (ONCE, which keeps the time
    /// stream's sequence) hold only at time points of the trace, so the
    /// window is arithmetic. The windows inside start at 0 and above it.
    const GAP_FORMULAS: [&str; 13] = [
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
        "B(x0,x1) AND ((NOT (ONCE [0,2] A(x0))) SINCE [2,5] C(x0))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [2,5] (ONCE [0,2] C(x0)))",
        "B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] (ONCE [0,*) C(x0)))",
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
                let lazy = run(policy, &rounds, 1, Feed::Together, true, false);
                nonempty += !lazy.is_empty() as usize;
                let plain = run(policy, &rounds, 1, Feed::Together, false, false);
                assert_eq!(
                    plain, lazy,
                    "`{policy}`, seed {seed}: lazy misses {:?}, adds {:?}",
                    plain.difference(&lazy).collect::<Vec<_>>(),
                    lazy.difference(&plain).collect::<Vec<_>>()
                );
                for workers in [1, 2] {
                    for feed in [Feed::Together, Feed::Shuffled(seed * 5), Feed::Elapsed(seed * 3)] {
                        let eq = run(policy, &rounds, workers, feed, true, true);
                        assert_eq!(
                            lazy, eq,
                            "`{policy}`, seed {seed}, {workers} worker(s), {feed:?}: --tp-eq-ts misses {:?}, adds {:?}",
                            lazy.difference(&eq).collect::<Vec<_>>(),
                            eq.difference(&lazy).collect::<Vec<_>>()
                        );
                    }
                }
            }
        }
        assert!(nonempty > GAP_FORMULAS.len() * 3, "only {nonempty} references had verdicts");
    }
}
