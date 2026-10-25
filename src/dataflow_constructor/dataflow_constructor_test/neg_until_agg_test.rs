//! The aggregation over a negated UNTIL that follows where each valuation of C
//! holds (operators::future_temporal::neg_until_agg) must give the plain
//! plan's aggregates, an aggregation over the UNTIL's verdicts: on random
//! traces (repeated timestamps), under every feed order, settled time point by
//! time point or watermarked, and worker count, against the plain plan in
//! order at one worker. Every time point has its timestamp: the operator
//! reads the timestamps the timestamp contract gives.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{run, trace, Feed};
    use crate::dataflow_constructor::evaluation_plan_generator::Expr::{self, *};
    use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan};
    use crate::parse_formula;

    /// Bounded and unbounded windows with a = 0 and a > 0, a key narrower than
    /// C, a two-column key, an A without the group variable (it reaches every
    /// worker), an A without variables, A and C projected, and the aggregate
    /// under a join and under a temporal operator; every function over
    /// integers, floats (halves) and strings.
    const FORMULAS: [&str; 18] = [
        "c <- CNT x1; x0 ((NOT A(x0)) UNTIL [0,*) C2(x0,x1))",
        "c <- CNT x1; x0 ((NOT A(x0)) UNTIL [0,3] C2(x0,x1))",
        "c <- CNT x1; x0 ((NOT A(x0)) UNTIL [2,5] C2(x0,x1))",
        "c <- CNT x1; x0 ((NOT A(x0)) UNTIL [1,*) C2(x0,x1))",
        "c <- CNT x0; x1 ((NOT A(x0)) UNTIL [0,4] C2(x0,x1))",
        "c <- CNT x1; x0 ((NOT A2(x0,x1)) UNTIL [0,3] C2(x0,x1))",
        "c <- CNT x0; x1 ((NOT (EXISTS y. A(y))) UNTIL [0,2] C2(x0,x1))",
        "c <- CNT x1; x0 ((NOT (EXISTS y. A2(x0,y))) UNTIL [0,4] (EXISTS z. C3(x0,z,x1)))",
        "c <- CNT x1; x0 ((NOT A(x0)) UNTIL [0,0] C2(x0,x1))",
        "(c <- CNT x1; x0 ((NOT A(x0)) UNTIL [0,3] C2(x0,x1))) AND B(x0,c)",
        "ONCE [0,2] (c <- CNT x1; x0 ((NOT A(x0)) UNTIL [0,3] C2(x0,x1)))",
        "s <- SUM x0; x1 ((NOT A(x0)) UNTIL [0,4] C3(x0,y,x1))",
        "s <- MED x0; x1 ((NOT A(x0)) UNTIL [1,*) C3(x0,y,x1))",
        "s <- AVG x1; x0 ((NOT A(x0)) UNTIL [1,4] C2(x0,x1))",
        "s <- MAX x1; x0 ((NOT A(x0)) UNTIL [0,3] C2(x0,x1))",
        "s <- SUM v; x0 ((NOT A(x0)) UNTIL [0,3] F(x0,v))",
        "s <- MIN v; x0 ((NOT A(x0)) UNTIL [0,*) S(x0,v))",
        "s <- MAX v; x0 ((NOT A(x0)) UNTIL [1,5] S(x0,v))",
    ];

    fn fused(plan: &Expr) -> bool {
        let here = matches!(plan, Aggregation(_, _, _, g, sub) if !g.is_empty() && matches!(**sub, NegUntil(_, _, _)));
        here || match plan {
            Join(l, r) | UnionJoin(l, r) | Antijoin(l, r) | Until(l, r, _) | NegUntil(l, r, _) => fused(l) || fused(r),
            Once(e, _) | Eventually(e, _) | Not(e) | Project(_, e) | Aggregation(_, _, _, _, e) => fused(e),
            _ => false,
        }
    }

    #[test]
    fn every_formula_takes_the_fused_aggregation() {
        for policy in FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(fused(&plan), "`{policy}` does not aggregate over a negated UNTIL: {plan:?}");
        }
    }

    #[test]
    fn fused_aggregation_keeps_every_aggregate_of_the_plain_plan() {
        let mut nonempty = 0;
        for policy in FORMULAS {
            for seed in 1..=3u64 {
                for ts_is_tp in [false, true] {
                    let rounds = trace(seed, ts_is_tp);
                    let reference = run(policy, &rounds, 1, Feed::Together, false, false);
                    nonempty += !reference.is_empty() as usize;
                    for workers in [1, 2] {
                        for feed in [
                            Feed::Together,
                            Feed::DataThenTime,
                            Feed::DataLeads,
                            Feed::Shuffled(seed * 7),
                            Feed::Elapsed(seed * 11),
                        ] {
                            let got = run(policy, &rounds, workers, feed, true, false);
                            assert_eq!(
                                reference,
                                got,
                                "`{policy}`, seed {seed}, ts = tp {ts_is_tp}, {workers} worker(s), {feed:?}: \
                                 fused misses {:?}, adds {:?}",
                                reference.difference(&got).collect::<Vec<_>>(),
                                got.difference(&reference).collect::<Vec<_>>()
                            );
                        }
                    }
                }
            }
        }
        assert!(nonempty > FORMULAS.len() * 4, "only {nonempty} references had verdicts");
    }
}
