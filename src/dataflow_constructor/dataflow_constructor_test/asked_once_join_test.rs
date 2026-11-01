//! The asked ONCE join (`PastOperators::once_join`) must answer
//! `A AND NOT ONCE_I B` exactly as ONCE followed by the anti-join: on random
//! traces (repeated timestamps, gaps), under every feed order, watermarked or
//! settled time point by time point, with timestamps that come late, and at
//! one and two workers, against the plain plan in order at one worker; and
//! under `--tp-eq-ts` on traces that keep its promise, empty time points
//! included.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{
        asked_join_keeps_every_verdict_of_the_plain_plan, has_asked_shape, tp_eq_ts_keeps_the_verdicts_of, Asked,
    };
    use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan, route_merged};
    use crate::parse_formula;
    use crate::types::default_options;

    /// Bounded and unbounded windows with a = 0 and a > 0, a two-column key,
    /// no key (an operand without variables goes to one worker), the asker
    /// filtered or a union, a temporal operand, an operand a LETPAST binds
    /// (not covering, so the prefix alone), and the anti-join under an
    /// aggregation and under a temporal operator. The last three read the
    /// join's settledness where no question is: a count without groups gives
    /// its 0 at every time point the join settles, and an outer anti-join
    /// keeps its facts there.
    const FORMULAS: [&str; 18] = [
        "B(x0,x1) AND NOT ONCE [0,3] C(x0)",
        "B(x0,x1) AND NOT ONCE [0,0] C(x0)",
        "B(x0,x1) AND NOT ONCE [2,5] C(x0)",
        "B(x0,x1) AND NOT ONCE [1,1] C(x0)",
        "B(x0,x1) AND NOT ONCE [0,*) C(x0)",
        "B(x0,x1) AND NOT ONCE [2,*) C(x0)",
        "B(x0,x1) AND NOT ONCE [1,4] C2(x0,x1)",
        "B(x0,x1) AND NOT ONCE [0,3] (EXISTS y. A(y))",
        "B(x0,x1) AND NOT ONCE [1,*) (EXISTS y. A(y))",
        "(B(x0,x1) AND NOT x1 = 1) AND NOT ONCE [0,3] C(x0)",
        "(B(x0,x1) OR E(x0,x1)) AND NOT ONCE [1,4] C(x0)",
        "B(x0,x1) AND NOT ONCE [0,3] (ONCE [1,2] C(x0))",
        "LETPAST r(x0) = (C(x0) OR PREVIOUS r(x0)) IN (B(x0,x1) AND NOT ONCE [0,3] r(x0))",
        "c <- CNT x1; x0 (B(x0,x1) AND NOT ONCE [0,3] C(x0))",
        "ONCE [0,2] (B(x0,x1) AND NOT ONCE [1,3] C(x0))",
        "c <- CNT x1; (B(x0,x1) AND NOT ONCE [0,3] C(x0))",
        "E(x0,x1) AND NOT (B(x0,x1) AND NOT ONCE [0,3] C(x0))",
        "c <- CNT x1; (B(x0,x1) AND NOT ONCE [2,*) C(x0))",
    ];

    /// Every formula routes to the asked join, in the plain plan and in the
    /// fused one of `--merged-connectives`.
    #[test]
    fn every_formula_takes_the_asked_join() {
        let mut merged = default_options();
        merged.set_merged_connectives(true);
        for policy in FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(has_asked_shape(&plan, Asked::Once), "`{policy}` is not routed to the asked join: {plan:?}");
            let fused = route_merged(plan, &merged);
            assert!(has_asked_shape(&fused, Asked::Once), "`{policy}` fused is not routed to the asked join: {fused:?}");
        }
    }

    #[test]
    fn asked_join_keeps_every_verdict_of_the_plain_anti_join() {
        let mut nonempty = 0;
        for policy in FORMULAS {
            asked_join_keeps_every_verdict_of_the_plain_plan(policy, &mut nonempty, true);
        }
        // Not vacuous: most references hold verdicts.
        assert!(nonempty > FORMULAS.len() * 4, "only {nonempty} references had verdicts");
    }

    /// A future operand, whose verdicts at a time point come only once the
    /// time points after it are in: without `--tp-eq-ts`, where the plain
    /// plan's EVENTUALLY is checked against its skipped sweep only under the
    /// flag.
    #[test]
    fn asked_join_over_a_future_operand_keeps_every_verdict_of_the_plain_anti_join() {
        let mut nonempty = 0;
        for policy in ["B(x0,x1) AND NOT ONCE [0,3] (EVENTUALLY [1,2] C(x0))", "B(x0,x1) AND NOT ONCE [1,4] (EVENTUALLY [0,2] C2(x0,x1))"] {
            asked_join_keeps_every_verdict_of_the_plain_plan(policy, &mut nonempty, false);
        }
        assert!(nonempty > 4, "only {nonempty} references had verdicts");
    }

    /// `--tp-eq-ts` across empty time points: the window is arithmetic
    /// between the question, a fact's time point, and the witness.
    const GAP_FORMULAS: [&str; 6] = [
        "B(x0,x1) AND NOT ONCE [0,3] C(x0)",
        "B(x0,x1) AND NOT ONCE [2,5] C(x0)",
        "B(x0,x1) AND NOT ONCE [1,*) C(x0)",
        "B(x0,x1) AND NOT ONCE [0,*) C(x0)",
        "B(x0,x1) AND NOT ONCE [1,3] (ONCE [1,2] C(x0))",
        "B(x0,x1) AND NOT ONCE [0,2] (ONCE [0,*) C(x0))",
    ];

    #[test]
    fn tp_eq_ts_keeps_the_verdicts_across_empty_time_points() {
        let mut nonempty = 0;
        for policy in GAP_FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(has_asked_shape(&plan, Asked::Once), "`{policy}` is not routed to the asked join: {plan:?}");
            nonempty += tp_eq_ts_keeps_the_verdicts_of(policy);
        }
        assert!(nonempty > GAP_FORMULAS.len() * 3, "only {nonempty} references had verdicts");
    }
}
