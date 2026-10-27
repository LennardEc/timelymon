//! Which facts the source must send at most once per time point.
//!
//! The source can drop a repeated fact at a time point while the time point
//! is open (`TpStash::insert_new`), per output. Most operators keep a set per
//! time point and pass nothing on for a tuple they hold already, so a fact
//! that only they read needs no such memory. The output prints a tuple as
//! often as it comes and an aggregation folds every tuple it receives, so
//! they need it, and so does every operator not shown to keep a set.
//!
//! The temporal operators keep a set in their family: no family emits a
//! position of a tuple twice, however often its beta or its alpha comes
//! (`range_insert_test::every_family_emits_a_repeated_input_once`). The plain
//! operators stage what their family emits; the temporal aggregations fold it
//! (`framework::Aggregate`), so they take repeats as well. The operators that
//! take NOT SINCE's or NOT UNTIL's operands themselves read where a tuple
//! holds, once per tuple (`framework::HoldingAggregate`), and ask about each
//! fact of B once per time point (`framework::HoldingProbe`). On LETPAST's
//! cycle the anti-join and the cross product keep the stores they keep off
//! it, and a use of the let passes each tuple on as it comes (`let_base`).

use crate::building_blocks::fast_hash::FastSet as HashSet;
use crate::dataflow_constructor::evaluation_plan_generator::Expr::{self, *};

/// The facts of `plan` that some operator reading them, or the output, must
/// receive at most once per time point.
pub fn facts_sent_once(plan: &Expr) -> HashSet<Expr> {
    let mut once = HashSet::default();
    visit(plan, true, &mut once);
    once
}

/// The facts below `plan` that must come at most once per time point, given
/// whether `plan`'s own tuples must (`once`).
fn visit(plan: &Expr, once: bool, out: &mut HashSet<Expr>) {
    match plan {
        Fact(..) => {
            if once {
                out.insert(plan.clone());
            }
        }
        // a set per time point: a repeat adds nothing (a join of B with NOT
        // SINCE too, which `lazy_neg_since_join` may build as one operator)
        Join(e1, e2)
        | UnionJoin(e1, e2)
        | Antijoin(e1, e2)
        | Since(e1, e2, _)
        | Until(e1, e2, _)
        | NegSince(e1, e2, _)
        | NegUntil(e1, e2, _)
        | SinceAgg(_, _, _, _, e1, e2, _)
        | UntilAgg(_, _, _, _, e1, e2, _) => {
            visit(e1, false, out);
            visit(e2, false, out);
        }
        Project(_, e)
        | Once(e, _)
        | Eventually(e, _)
        | Next(e, _)
        | Prev(e, _)
        | OnceAgg(_, _, _, _, e, _)
        | EventuallyAgg(_, _, _, _, e, _) => visit(e, false, out),
        // at most one tuple out per tuple in, at its time point: a repeat
        // goes on as a repeat
        ExtendVar(_, _, e) | ExtendVal(_, _, e) | Filter(_, _, e, _) | NegFilter(_, _, e) => visit(e, once, out),
        // the aggregation over NOT SINCE or NOT UNTIL, which `neg_since_agg`
        // and `neg_until_agg` may build as one operator, takes what NOT SINCE
        // or NOT UNTIL takes
        Aggregation(_, _, _, _, e) => visit(e, true, out),
        // the let's tuples are its body's, and the uses of its name there (in
        // LETPAST's definition too) read the let, not the source
        // (`extract_base_blue_prints`)
        LetSimple(name, args, alpha, beta) => {
            visit(alpha, true, out);
            let mut bound = HashSet::default();
            visit(beta, once, &mut bound);
            out.extend(unbound(bound, name, args.len()));
        }
        LetPast(name, args, alpha, beta) => {
            let mut bound = HashSet::default();
            visit(alpha, true, &mut bound);
            visit(beta, once, &mut bound);
            out.extend(unbound(bound, name, args.len()));
        }
        MultiTemporal(_, e) | Not(e) => visit(e, true, out),
        // the merged connectives are not shown to keep a set
        TemporalConnectiveJoin(_, _, e1, e2)
        | TemporalConnectiveUnion(_, _, e1, e2)
        | TemporalConnectiveAntiJoin(_, _, e1, e2) => {
            visit(e1, true, out);
            visit(e2, true, out);
        }
        FULL | EMPTY | VarEquals(..) | Equals(..) | Error(_) => {}
    }
}

/// The facts of `facts` other than the uses of the let `name` of `arity`.
fn unbound<'a>(facts: HashSet<Expr>, name: &'a str, arity: usize) -> impl Iterator<Item = Expr> + 'a {
    facts.into_iter().filter(move |fact| !matches!(fact, Fact(n, args) if n == name && args.len() == arity))
}

#[cfg(test)]
mod tests {
    use super::facts_sent_once;
    use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan, Expr};
    use crate::parse_formula;

    /// The names of the facts of `f`'s plan that must come once, sorted.
    fn sent_once(f: &str) -> Vec<String> {
        let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(f)));
        let mut names: Vec<String> = facts_sent_once(&plan)
            .into_iter()
            .map(|fact| match fact {
                Expr::Fact(name, _) => name,
                other => panic!("{other:?} is not a fact"),
            })
            .collect();
        names.sort();
        names
    }

    #[test]
    fn the_output_and_an_aggregation_need_a_fact_once() {
        for (f, once) in [
            ("A(x0,x1)", vec!["A"]),
            ("A(x0,x1) AND x0 > 3", vec!["A"]),
            ("z <- SUM x0; x1 A(x0,x1)", vec!["A"]),
            ("z <- CNT x0; x1 A(x0,x1)", vec!["A"]),
            ("z <- CNT x0; x1 (A(x0,x1) AND x0 > 3)", vec!["A"]),
        ] {
            assert_eq!(sent_once(f), once, "{f}");
        }
    }

    #[test]
    fn an_operator_that_keeps_a_set_takes_repeats() {
        for f in [
            "A(x0,x1) AND B(x0,x1)",
            "A(x0,x1) AND B(x1,x2)",
            "A(x0,x1) OR B(x0,x1)",
            "A(x0,x1) AND C(x2,x3)",
            "A(x0,x1) AND NOT B(x0,x1)",
            "EXISTS x1. A(x0,x1)",
            "ONCE [0,3] A(x0,x1)",
            "ONCE [2,*) A(x0,x1)",
            "EVENTUALLY [2,5] A(x0,x1)",
            "B(x0,x1) SINCE [1,4] A(x0,x1)",
            "(NOT B(x0,x1)) SINCE [0,3] A(x0,x1)",
            "B(x0,x1) UNTIL [1,4] A(x0,x1)",
            "(NOT B(x0,x1)) UNTIL [1,4] A(x0,x1)",
            "PREVIOUS [0,5] A(x0,x1)",
            "NEXT [0,5] A(x0,x1)",
            "z <- CNT x0; x1 (A(x0,x1) AND B(x0,x1))",
            "z <- SUM x0; x1 (PREVIOUS [0,5] A(x0,x1))",
            "(ONCE [0,3] A(x0,x1)) AND x0 > 3",
        ] {
            assert_eq!(sent_once(f), Vec::<String>::new(), "{f}");
        }
    }

    /// The temporal aggregations (the plan folds an aggregation over ONCE,
    /// EVENTUALLY, SINCE or UNTIL into one), the operators that take the
    /// operands of NOT SINCE or NOT UNTIL themselves, and LETPAST's cycle.
    #[test]
    fn the_temporal_aggregations_and_letpast_take_repeats() {
        for f in [
            "z <- SUM x0; x1 (ONCE [0,3] A(x0,x1))",
            "z <- CNT x0; x1 (ONCE [0,*) A(x0,x1))",
            "z <- CNT x0; x1 (EVENTUALLY [0,3] A(x0,x1))",
            "z <- MAX x0; x1 (B(x0,x1) SINCE [1,4] A(x0,x1))",
            "z <- MIN x0; x1 (B(x0,x1) UNTIL [1,4] A(x0,x1))",
            "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,3] C(x0,x1))",
            "z <- CNT x0; x1 ((NOT B(x0,x1)) SINCE [0,3] A(x0,x1))",
            "z <- CNT x0; x1 ((NOT B(x0,x1)) UNTIL [0,3] A(x0,x1))",
            "LETPAST r(x0,x1) = A(x0,x1) OR PREVIOUS [1,1] r(x0,x1) IN r(x0,x1)",
            "LETPAST r(x0,x1) = A(x0,x1) OR PREVIOUS [1,1] r(x0,x1) IN r(x0,x1) AND B(x0,x1)",
            "LETPAST r(x0,x1) = A(x0,x1) AND NOT PREVIOUS [1,1] r(x0,x1) IN r(x0,x1)",
        ] {
            assert_eq!(sent_once(f), Vec::<String>::new(), "{f}");
        }
    }
}
