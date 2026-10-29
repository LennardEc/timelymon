//! A recursive LETPAST binding has the types the whole formula gives it, as
//! in VeriMon's type check: its definition, where each recursive use meets
//! what it is joined with, its body and the formula around it. A MED or AVG
//! over an Int column binds a Float, so `A(x,y) OR rec(x,y)` gives `x` two
//! types and the formula is refused when the plan is built (exit 2). Before,
//! MED aborted a worker on Int + Float and AVG ran on.
//!
//! The types are tracked per column, in the head's argument order. A
//! standalone equality, a join partner that binds some of the recursion's
//! columns, a LET alias, a head in another order than its definition and a
//! definition without a base case are typed, not a worker panic or a false
//! refusal. A column the definition does not ground, such as an ungrouped
//! SUM of the recursion itself, takes the type the rest of the formula gives
//! it, at each occurrence of the definition on its own. Every expected verdict
//! set here is VeriMon's on the same trace.

mod common;

use common::{run_typed, Verdicts};

const SIG: &str = "A(int,int)\nC(int,int)\n";
const LOG: &str = "A, tp=0, ts=0, x=1, y=2\nA, tp=1, ts=1, x=2, y=2\nC, tp=2, ts=2, x=1, y=2\n";

fn aggregated(agg: &str) -> String {
    format!("LETPAST rec(z,y) = (z <- {agg} x; y (ONCE [1,5] ((A(x,y) OR rec(x,y)) AND (NOT C(x,y))))) IN rec(z,y)")
}

fn verdicts(want: &[(usize, &str)]) -> Verdicts {
    want.iter().map(|(tp, v)| (*tp, v.to_string())).collect()
}

/// `policy` is monitored with the verdicts `want`.
fn monitored(sig: &str, log: &str, policy: &str, want: &[(usize, &str)]) {
    let (code, got, stderr) = run_typed(sig, log, policy);
    assert_eq!(code, Some(0), "{policy}: {stderr}");
    assert_eq!(got, verdicts(want), "{policy}");
}

/// `policy` is refused when the plan is built, naming `reason`, without a
/// panic.
fn refused(sig: &str, log: &str, policy: &str, reason: &str) {
    let (code, _, stderr) = run_typed(sig, log, policy);
    assert_eq!(code, Some(2), "{policy}: {stderr}");
    assert!(stderr.contains(reason), "{policy}: {stderr}");
    assert!(!stderr.contains("panicked"), "{policy}: {stderr}");
}

#[test]
fn a_float_aggregate_fed_back_into_an_int_column_is_refused() {
    // The head column z is the recursion's x, an Int, and the aggregate, a
    // Float.
    for agg in ["MED", "AVG"] {
        refused(SIG, LOG, &aggregated(agg), "'z' has the type INT on one side and FLOAT on the other");
    }
}

#[test]
fn an_aggregate_of_the_column_type_is_monitored() {
    for agg in ["SUM", "CNT", "MIN", "MAX"] {
        let policy = aggregated(agg);
        let (code, _, stderr) = run_typed(SIG, LOG, &policy);
        assert_eq!(code, Some(0), "{policy}: {stderr}");
    }
}

const P_SIG: &str = "P(int)\n";
const P_LOG: &str = "P, tp=0, ts=0, x=1\nP, tp=1, ts=1, x=2\nP, tp=2, ts=2, x=1\n";

#[test]
fn an_equality_in_a_definition_is_monitored() {
    monitored(
        P_SIG,
        P_LOG,
        "LETPAST rec(x) = (x = 1) OR (PREVIOUS [0,5] (rec(x) AND P(x))) IN rec(x)",
        &[(0, "(1)"), (1, "(1)"), (2, "(1)")],
    );
    monitored(
        P_SIG,
        P_LOG,
        "LETPAST rec(x) = (x = 2) OR (PREVIOUS [0,5] rec(x)) IN rec(x) AND P(x)",
        &[(1, "(2)")],
    );
}

const S_SIG: &str = "S(string)\nF(float)\n";
const S_LOG: &str = "S, tp=0, ts=0, x=a\nF, tp=0, ts=0, x=1.5\nS, tp=1, ts=1, x=b\n";

#[test]
fn an_equality_of_another_type_than_its_partner_is_refused() {
    refused(
        S_SIG,
        S_LOG,
        "LETPAST r(u) = (u = 1) OR (PREVIOUS [0,*) r(u)) IN r(u) AND S(u)",
        "'u' has the type",
    );
    refused(
        S_SIG,
        S_LOG,
        "LETPAST r(u) = (u = 1) OR (PREVIOUS [0,*) (r(u) AND F(u))) IN r(u)",
        "'u' has the type",
    );
}

#[test]
fn a_definition_without_base_case_is_monitored() {
    monitored(S_SIG, S_LOG, "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u) AND S(u)", &[]);
    // Inside a nested definition too, whose anti-join gives the outer
    // column its type.
    monitored(
        S_SIG,
        S_LOG,
        "LETPAST r(u) = PREVIOUS [0,*) r(u) IN (LETPAST q(v) = S(v) OR ((PREVIOUS [0,*) q(v)) AND NOT r(v)) IN q(v))",
        &[(0, "('a')"), (1, "('a')"), (1, "('b')")],
    );
}

const D_SIG: &str = "D(string,int)\nK(string)\n";
const D_LOG: &str = "D, tp=0, ts=0, x=a, y=1\nK, tp=0, ts=0, x=a\nD, tp=1, ts=1, x=b, y=2\nK, tp=1, ts=1, x=a\nD, tp=2, ts=2, x=a, y=3\n";

#[test]
fn a_join_partner_binding_a_subset_of_the_recursion_is_monitored() {
    monitored(
        D_SIG,
        D_LOG,
        "LETPAST r(u,a) = D(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND K(u)) IN r(u,a)",
        &[(0, "('a',1)"), (1, "('a',1)"), (1, "('b',2)"), (2, "('a',3)")],
    );
}

#[test]
fn a_head_in_another_order_than_its_definition_is_monitored() {
    monitored(
        D_SIG,
        D_LOG,
        "LETPAST r(a,u) = D(u,a) OR (PREVIOUS [0,*) r(a,u)) IN r(a,u)",
        &[
            (0, "(1,'a')"),
            (1, "(1,'a')"),
            (1, "(2,'b')"),
            (2, "(1,'a')"),
            (2, "(2,'b')"),
            (2, "(3,'a')"),
        ],
    );
}

#[test]
fn an_aggregation_joined_on_its_group_by_attribute_is_monitored() {
    monitored(
        D_SIG,
        D_LOG,
        "(s <- SUM y; x D(x,y)) AND D(x,y)",
        &[(0, "(1,'a',1)"), (1, "(2,'b',2)"), (2, "(3,'a',3)")],
    );
    monitored(
        D_SIG,
        D_LOG,
        "LETPAST r(s,x) = (s <- SUM y; x D(x,y)) OR (PREVIOUS [0,*) r(s,x)) IN r(s,x)",
        &[
            (0, "(1,'a')"),
            (1, "(1,'a')"),
            (1, "(2,'b')"),
            (2, "(1,'a')"),
            (2, "(2,'b')"),
            (2, "(3,'a')"),
        ],
    );
}

// A use site with a constant has fewer columns than the binding; each keeps
// its own type.
#[test]
fn a_let_bound_predicate_used_with_a_constant_is_monitored() {
    monitored(
        D_SIG,
        D_LOG,
        "LET r(x,y) = D(x,y) IN s <- SUM y r(\"a\", y)",
        &[(0, "(1)"), (1, "(0)"), (2, "(3)")],
    );
    monitored(
        D_SIG,
        D_LOG,
        "LETPAST r(x,y) = D(x,y) OR (PREVIOUS [0,*) r(x,y)) IN s <- SUM y r(\"a\", y)",
        &[(0, "(1)"), (1, "(1)"), (2, "(4)")],
    );
}

const G_SIG: &str = "F(float)\nI(int)\nS(string)\n";
const G_LOG: &str = "F, tp=0, ts=0, x=0.0\nI, tp=0, ts=0, x=0\nF, tp=1, ts=1, x=1.5\nI, tp=1, ts=1, x=3\n\
S, tp=1, ts=1, x=a\nF, tp=2, ts=2, x=0.0\nI, tp=2, ts=2, x=0\n";

/// Holds the SUM of nothing, 0, at every time point.
const SUM_OF_ITSELF: &str = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(s)";

// Nothing in the definition grounds the column, so it takes the type the
// rest of the formula gives it: the body, the formula around the LETPAST,
// a comparison. Before, it was an Int 0 that no float equals.
#[test]
fn a_default_aggregate_has_the_type_the_formula_gives_it() {
    for policy in [
        format!("{SUM_OF_ITSELF} AND F(s)"),
        format!("({SUM_OF_ITSELF}) AND F(s)"),
        format!("LET q(s) = ({SUM_OF_ITSELF}) IN q(s) AND F(s)"),
    ] {
        monitored(G_SIG, G_LOG, &policy, &[(0, "(0.0)"), (2, "(0.0)")]);
    }
    monitored(
        G_SIG,
        G_LOG,
        &format!("{SUM_OF_ITSELF} AND s = 0.0"),
        &[(0, "(0.0)"), (1, "(0.0)"), (2, "(0.0)")],
    );
}

#[test]
fn a_sum_the_formula_types_as_a_string_is_refused() {
    refused(G_SIG, G_LOG, &format!("{SUM_OF_ITSELF} AND S(s)"), "undefined on the string column");
}

// Equal definitions over LET bindings of different types are monitored
// apart.
#[test]
fn equal_definitions_over_differently_typed_bindings_are_monitored() {
    let let_past = "LETPAST r(x) = q(x) OR (PREVIOUS [0,*) r(x)) IN EXISTS x. r(x)";
    monitored(
        G_SIG,
        G_LOG,
        &format!("(LET q(x) = I(x) IN ({let_past})) AND (LET q(x) = S(x) IN ({let_past}))"),
        &[(1, "()"), (2, "()")],
    );
}

// Each of two equal definitions takes the type the formula around it gives
// it, also inside an equal subformula and when both read the same binding
// from outside. Before, the dataflow built them as one stream of one type,
// and the formula was refused.
#[test]
fn equal_definitions_grounded_with_two_types_are_monitored() {
    let reads_q = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN (r(s) AND (EXISTS y. q(y)))";
    for policy in [
        format!("(EXISTS s. (({SUM_OF_ITSELF}) AND F(s))) AND (EXISTS s. (({SUM_OF_ITSELF}) AND I(s)))"),
        format!(
            "(EXISTS s. ((ONCE [0,*) ({SUM_OF_ITSELF})) AND F(s))) AND (EXISTS s. ((ONCE [0,*) ({SUM_OF_ITSELF})) AND I(s)))"
        ),
        format!("LET q(x) = I(x) IN ((EXISTS s. (({reads_q}) AND F(s))) AND (EXISTS s. (({reads_q}) AND I(s))))"),
    ] {
        monitored(G_SIG, G_LOG, &policy, &[(0, "()"), (2, "()")]);
    }
    monitored(
        G_SIG,
        G_LOG,
        &format!("(EXISTS s. (({SUM_OF_ITSELF}) AND I(s))) AND (({SUM_OF_ITSELF}) AND F(s))"),
        &[(0, "(0.0)"), (2, "(0.0)")],
    );
}
