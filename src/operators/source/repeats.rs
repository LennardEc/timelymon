//! Which facts the source must send at most once per time point.
//!
//! The source can drop a repeated fact at a time point while the time point
//! is open (`TpStash::insert_new`), per output. Most operators keep a set per
//! time point and pass nothing on for a tuple they hold already, so a fact
//! that only they read needs no such memory. The output prints a tuple as
//! often as it comes and an aggregation folds every tuple it receives, so
//! they need it, and so does every operator not shown to keep a set.

use crate::building_blocks::fast_hash::FastSet as HashSet;
use crate::dataflow_constructor::dataflow_constructor::lazy_neg_since_shape;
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
        // NOT SINCE's join operator takes B, A and C itself (`lazy_neg_since_join`)
        Join(e1, e2) => match lazy_neg_since_shape(e1, e2) {
            Some((b, alpha, beta, _, _)) => {
                for e in [b, alpha, beta] {
                    visit(e, true, out);
                }
            }
            None => {
                visit(e1, false, out);
                visit(e2, false, out);
            }
        },
        // a set per time point: a repeat adds nothing
        UnionJoin(e1, e2)
        | Antijoin(e1, e2)
        | Since(e1, e2, _)
        | Until(e1, e2, _)
        | NegSince(e1, e2, _)
        | NegUntil(e1, e2, _) => {
            visit(e1, false, out);
            visit(e2, false, out);
        }
        Project(_, e) | Once(e, _) | Eventually(e, _) | Next(e, _) | Prev(e, _) => visit(e, false, out),
        // at most one tuple out per tuple in, at its time point: a repeat
        // goes on as a repeat
        ExtendVar(_, _, e) | ExtendVal(_, _, e) | Filter(_, _, e, _) | NegFilter(_, _, e) => visit(e, once, out),
        Aggregation(_, _, _, _, e) => match &**e {
            // the aggregation operators of NOT SINCE and NOT UNTIL take A and
            // C themselves (`neg_since_agg`, `neg_until_agg`)
            NegSince(alpha, beta, _) | NegUntil(alpha, beta, _) => {
                visit(alpha, true, out);
                visit(beta, true, out);
            }
            e => visit(e, true, out),
        },
        // the let's tuples are its body's, and the uses of its name there (in
        // LETPAST's definition too) read the let, not the source
        // (`extract_base_blue_prints`); the operators on LETPAST's cycle are
        // not shown to keep a set
        LetSimple(name, args, alpha, beta) => {
            visit(alpha, true, out);
            let mut bound = HashSet::default();
            visit(beta, once, &mut bound);
            out.extend(unbound(bound, name, args.len()));
        }
        LetPast(name, args, alpha, beta) => {
            let mut bound = HashSet::default();
            every_fact(alpha, &mut bound);
            visit(beta, once, &mut bound);
            out.extend(unbound(bound, name, args.len()));
        }
        OnceAgg(_, _, _, _, e, _) | EventuallyAgg(_, _, _, _, e, _) | MultiTemporal(_, e) | Not(e) => visit(e, true, out),
        SinceAgg(_, _, _, _, e1, e2, _)
        | UntilAgg(_, _, _, _, e1, e2, _)
        | TemporalConnectiveJoin(_, _, e1, e2)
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

/// Every fact below `plan`.
fn every_fact(plan: &Expr, out: &mut HashSet<Expr>) {
    match plan {
        Fact(..) => {
            out.insert(plan.clone());
        }
        Join(e1, e2)
        | UnionJoin(e1, e2)
        | Antijoin(e1, e2)
        | Since(e1, e2, _)
        | Until(e1, e2, _)
        | NegSince(e1, e2, _)
        | NegUntil(e1, e2, _)
        | LetSimple(_, _, e1, e2)
        | LetPast(_, _, e1, e2)
        | SinceAgg(_, _, _, _, e1, e2, _)
        | UntilAgg(_, _, _, _, e1, e2, _)
        | TemporalConnectiveJoin(_, _, e1, e2)
        | TemporalConnectiveUnion(_, _, e1, e2)
        | TemporalConnectiveAntiJoin(_, _, e1, e2) => {
            every_fact(e1, out);
            every_fact(e2, out);
        }
        Project(_, e)
        | Once(e, _)
        | Eventually(e, _)
        | Next(e, _)
        | Prev(e, _)
        | ExtendVar(_, _, e)
        | ExtendVal(_, _, e)
        | Filter(_, _, e, _)
        | NegFilter(_, _, e)
        | Aggregation(_, _, _, _, e)
        | OnceAgg(_, _, _, _, e, _)
        | EventuallyAgg(_, _, _, _, e, _)
        | MultiTemporal(_, e)
        | Not(e) => every_fact(e, out),
        FULL | EMPTY | VarEquals(..) | Equals(..) | Error(_) => {}
    }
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

    /// The temporal aggregations (the plan folds an aggregation over ONCE or
    /// SINCE into one), the operators that take the operands of NOT SINCE or
    /// NOT UNTIL themselves, and LETPAST's cycle keep the source's dedup.
    #[test]
    fn the_operators_not_shown_to_keep_a_set_need_a_fact_once() {
        for (f, once) in [
            ("z <- SUM x0; x1 (ONCE [0,3] A(x0,x1))", vec!["A"]),
            ("z <- MAX x0; x1 (B(x0,x1) SINCE [1,4] A(x0,x1))", vec!["A", "B"]),
            ("B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,3] C(x0,x1))", vec!["A", "B", "C"]),
            ("z <- CNT x0; x1 ((NOT B(x0,x1)) SINCE [0,3] A(x0,x1))", vec!["A", "B"]),
            ("z <- CNT x0; x1 ((NOT B(x0,x1)) UNTIL [0,3] A(x0,x1))", vec!["A", "B"]),
            ("LETPAST r(x0,x1) = A(x0,x1) OR PREVIOUS [1,1] r(x0,x1) IN r(x0,x1)", vec!["A"]),
            ("LETPAST r(x0,x1) = A(x0,x1) OR PREVIOUS [1,1] r(x0,x1) IN r(x0,x1) AND B(x0,x1)", vec!["A"]),
        ] {
            assert_eq!(sent_once(f), once, "{f}");
        }
    }
}
