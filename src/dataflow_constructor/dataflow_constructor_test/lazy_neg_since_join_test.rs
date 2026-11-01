//! The lazy negated SINCE join (`PastOperators::neg_since_join`)
//! must answer `B AND ((NOT A) SINCE_I C)` exactly as the negated SINCE joined
//! with B: on random traces (repeated timestamps, gaps), under every feed order,
//! watermarked or settled time point by time point, with timestamps that come
//! late, and worker count, against the plain plan in order at one worker; and
//! under `--tp-eq-ts` on traces that keep its promise, empty time points
//! included.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{
        asked_join_keeps_every_verdict_of_the_plain_plan, has_asked_shape, tp_eq_ts_keeps_the_verdicts_of, Asked,
    };
    use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan};
    use crate::parse_formula;

    /// Bounded and unbounded windows with a = 0 and a > 0, either operand
    /// order, C wider than the key, a two-column key, no key (A without
    /// variables reaches every worker), B filtered or a union, and the join
    /// under an aggregation and under a temporal operator. The last two read
    /// the join's settledness where no question is: a count without groups
    /// gives its 0 at every time point the join settles, and an outer
    /// anti-join keeps its facts there.
    const FORMULAS: [&str; 19] = [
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
        "c <- CNT x1; (B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0)))",
        "E(x0,x1) AND NOT (B(x0,x1) AND ((NOT A(x0)) SINCE [0,*) C(x0)))",
    ];

    #[test]
    fn every_formula_takes_the_lazy_join() {
        for policy in FORMULAS {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
            assert!(has_asked_shape(&plan, Asked::NegSince), "`{policy}` is not routed to the lazy join: {plan:?}");
        }
    }

    #[test]
    fn lazy_join_keeps_every_verdict_of_the_plain_plan() {
        let mut nonempty = 0;
        for policy in FORMULAS {
            asked_join_keeps_every_verdict_of_the_plain_plan(policy, &mut nonempty, true);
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
            assert!(has_asked_shape(&plan, Asked::NegSince), "`{policy}` is not routed to the lazy join: {plan:?}");
            nonempty += tp_eq_ts_keeps_the_verdicts_of(policy);
        }
        assert!(nonempty > GAP_FORMULAS.len() * 3, "only {nonempty} references had verdicts");
    }
}
