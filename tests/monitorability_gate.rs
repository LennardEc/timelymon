//! P6 — the formula rejection layer (monitorable-fragment gate).
//!
//! Fragment definition (agreed): JACM-2015 safe-range monitorable fragment as
//! formalized by VeriMon's `safe_formula` (Safety.thy), plus VeriMon's
//! `Rec_safety`/`safe_letpast <= PastRec` condition for LETPAST, MINUS
//! MonPoly's bounded-future-interval restriction (TimelyMon monitors [a,*)
//! future intervals via gap-based finality).
//!
//! Rejection tests assert the error message names the violated rule.
//! Acceptance tests pin ZERO false rejections on every baseline.py formula
//! and every verify preset (both AND-chain and SINCE forms).

extern crate ooomonitor;

use ooomonitor::{check_monitorable, parse_formula};

fn gate(f: &str) -> Result<(), String> {
    check_monitorable(&parse_formula(f))
}

fn assert_rejected(f: &str, expected_rule: &str) {
    match gate(f) {
        Ok(()) => panic!("expected `{f}` to be rejected ({expected_rule}), but it was accepted"),
        Err(msg) => assert!(
            msg.contains(expected_rule),
            "`{f}` was rejected, but the reason does not name `{expected_rule}`: {msg}"
        ),
    }
}

fn assert_accepted(f: &str) {
    if let Err(msg) = gate(f) {
        panic!("false rejection of `{f}`: {msg}");
    }
}

// -------------------------------------------------------------------------
// Rejections: one per rule, message must name the rule.
// -------------------------------------------------------------------------

#[test]
fn rejects_or_with_different_free_variables() {
    assert_rejected("A(x) OR B(y)", "OR rule");
}

#[test]
fn rejects_antijoin_with_new_variables_on_negated_side() {
    assert_rejected("A(x) AND (NOT B(x,y))", "AND NOT rule");
}

#[test]
fn rejects_since_lhs_variables_not_in_rhs() {
    assert_rejected("A(x,y) SINCE [0,5] B(y)", "SINCE/UNTIL rule");
}

#[test]
fn rejects_until_lhs_variables_not_in_rhs() {
    assert_rejected("A(x,y) UNTIL [0,5] B(y)", "SINCE/UNTIL rule");
}

#[test]
fn rejects_neg_since_lhs_variables_not_in_rhs() {
    assert_rejected("(NOT A(x,y)) SINCE [0,5] B(y)", "SINCE/UNTIL rule");
}

#[test]
fn rejects_bare_negation() {
    assert_rejected("NOT A(x)", "negation rule");
}

#[test]
fn rejects_implication_desugaring() {
    // pre-fix: worker panic "Unhandled Case in optimize cases", exit code 0
    assert_rejected("A(x) IMPLIES B(x)", "negation rule");
}

#[test]
fn rejects_always_desugaring() {
    assert_rejected("ALWAYS [0,5] A(x)", "negation rule");
}

#[test]
fn rejects_historically_desugaring() {
    assert_rejected("HISTORICALLY [0,5] A(x)", "negation rule");
}

#[test]
fn rejects_forall_desugaring() {
    assert_rejected("FORALL x. A(x)", "negation rule");
}

#[test]
fn rejects_equiv() {
    // EQUIV desugars to a conjunction of two negations, which the syntax
    // tree itself already flags (FormulaError); the gate must surface it
    // as a clean error, not a panic.
    assert!(gate("A(x) EQUIV B(x)").is_err());
}

#[test]
fn rejects_standalone_inequality() {
    assert_rejected("x < 5", "comparison rule");
}

#[test]
fn rejects_standalone_var_var_equality() {
    assert_rejected("x = y", "comparison rule");
}

#[test]
fn rejects_unbound_inequality_conjunct() {
    // pre-fix this silently monitored `A(x) AND y = 5` (the `<` was dropped
    // when the plan generator built an ExtendVal for the unbound variable)
    assert_rejected("A(x) AND y < 5", "comparison rule");
}

#[test]
fn accepts_bound_negated_inequality_as_complement_filter() {
    // Originally staged as a rejection, superseded during reconciliation: the
    // P4/P5 fix compiles a BOUND negated comparison to the complement-operator
    // filter (`NOT (x < 5)` == `x >= 5`), which MonPoly accepts and agrees
    // with (differential-verified). Only the UNBOUND case is rejected — see
    // rejects_unbound_negated_inequality below.
    assert_accepted("A(x) AND (NOT (x < 5))");
}

#[test]
fn rejects_unbound_negated_inequality() {
    // `y` is not bound by the positive conjunct: not safe-range.
    assert_rejected("A(x) AND (NOT (y < 5))", "comparison rule");
}

#[test]
fn rejects_unbound_negated_equality() {
    // pre-fix this panicked inside plan generation ("Variable of Negative
    // Filter must be in lhs")
    assert_rejected("A(x) AND (NOT (y = 5))", "comparison rule");
}

#[test]
fn accepts_unbound_equality_as_safe_range_assignment() {
    // Originally staged as a rejection, superseded during reconciliation: the
    // P5 fix compiles `A(y) AND x = y` (x unbound, y bound) to the safe-range
    // assignment ExtendVar(y, x), matching MonPoly's semantics
    // (differential-verified on data/Linear: 100 tps, 9864 verdicts agree).
    assert_accepted("A(y) AND x = y");
}

#[test]
fn rejects_exists_over_variable_not_free_in_body() {
    assert_rejected("EXISTS y. A(x)", "EXISTS rule");
}

#[test]
fn rejects_let_binder_not_matching_definition() {
    // VeriMon safe_formula (Let): binder args == fv(definition), exactly
    assert_rejected("LET P(x) = A(x,y) IN P(z)", "LET rule");
}

#[test]
fn rejects_letpast_current_timepoint_recursion() {
    // slp = NonFutuRec > PastRec: recursion not strictly past-guarded
    assert_rejected("LETPAST P(x) = A(x) OR P(x) IN P(y)", "LETPAST rule");
}

#[test]
fn rejects_letpast_future_recursion() {
    // slp = AnyRec: recursion under a future operator
    assert_rejected("LETPAST P(x) = NEXT [0,5] P(x) IN P(y)", "LETPAST rule");
}

#[test]
fn rejects_letpast_future_recursion_behind_filter() {
    // regression: the dormant slp() returned Unused for Filter conjuncts
    // without recursing, hiding the future recursion entirely
    assert_rejected(
        "LETPAST P(x) = (NEXT [0,5] P(x)) AND x = 5 IN P(y)",
        "LETPAST rule",
    );
}

#[test]
fn rejects_aggregation_with_unbound_term() {
    assert_rejected("z <- Sum t; y A(x,y)", "aggregation rule");
}

// -------------------------------------------------------------------------
// Acceptance: every baseline.py formula must pass the gate unchanged.
// (Keep in sync with the CASES table in baseline.py.)
// -------------------------------------------------------------------------

const BASELINE_FORMULAS: &[&str] = &[
    "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))",
    "((ONCE [3,10) A(a,b)) AND B(b,c)) AND (ONCE [3,10) C(c,d))",
    "((ONCE [0,*) A(a,b)) AND B(b,c)) AND (ONCE [0,*) C(c,d))",
    "((ONCE [5,*) A(a,b)) AND B(b,c)) AND (ONCE [5,*) C(c,d))",
    "((EVENTUALLY [0,10) A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,10) C(c,d))",
    "((EVENTUALLY [3,10) A(a,b)) AND B(b,c)) AND (EVENTUALLY [3,10) C(c,d))",
    "EXISTS b. (EXISTS a. A(a,b) SINCE [0,20) B(b,c)) SINCE [0,20) C(c,d)",
    "EXISTS b. (EXISTS a. A(a,b) SINCE [3,20) B(b,c)) SINCE [3,20) C(c,d)",
    "EXISTS b. (EXISTS a. A(a,b) SINCE [5,*) B(b,c)) SINCE [5,*) C(c,d)",
    "EXISTS b. (EXISTS a. A(a,b) UNTIL [0,20) B(b,c)) UNTIL [0,20) C(c,d)",
    "EXISTS b. (EXISTS a. A(a,b) UNTIL [3,20) B(b,c)) UNTIL [3,20) C(c,d)",
    "(NOT (EXISTS a. A(a,b))) SINCE [0,20) B(b,c)",
    "(NOT (EXISTS a. A(a,b))) SINCE [3,20) B(b,c)",
    "(NOT (EXISTS a. A(a,b))) UNTIL [0,20) B(b,c)",
    "(NOT (EXISTS a. A(a,b))) UNTIL [3,20) B(b,c)",
    "EXISTS b. (EXISTS a. A(a,b) UNTIL [2,*) B(b,c)) UNTIL [2,*) C(c,d)",
    "((EVENTUALLY [2,*) A(a,b)) AND B(b,c)) AND (EVENTUALLY [2,*) C(c,d))",
    "A(x0,x1) SINCE [0,7] B(x0,x1)",
    "A(x0,x1) SINCE [0,*) B(x0,x1)",
    "z <- SUM x; y (ONCE [2,6] A(x,y))",
    "z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))",
    "z <- CNT x; y (ONCE [2,6] A(x,y))",
    "z <- MIN x; y (B(x,y) SINCE [2,6] A(x,y))",
    "z <- SUM x; y (B(y,x) SINCE [2,6] A(x,y))",
    "z <- SUM y; x ((EXISTS w. B(w,y)) SINCE [2,6] A(x,y))",
    "z <- CNT x; y (B(x,y) SINCE [0,6] A(x,y))",
];

#[test]
fn accepts_every_baseline_formula() {
    for f in BASELINE_FORMULAS {
        assert_accepted(f);
    }
}

// -------------------------------------------------------------------------
// Acceptance: every verify preset (both AND-chain and SINCE forms),
// instantiated with representative intervals. Keep in sync with
// preset_formula() in src/bin/verify.rs.
// -------------------------------------------------------------------------

const PRESET_FORMULAS: &[&str] = &[
    "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))",
    "((ONCE [0,10) A(a,b)) AND B(a,c)) AND ONCE [0,10) C(a,d)",
    "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,a))",
    "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (NOT ONCE [0,10) C(c,a))",
    "EXISTS b. (EXISTS a. A(a,b) SINCE [0,10) B(b,c)) SINCE [0,10) C(c,d)",
    "(EXISTS b. ((EXISTS a. A(a,b)) SINCE [0,10) B(b,c))) SINCE [0,10) C(c,d)",
    "EXISTS b. ((EXISTS a. EXISTS b. A(a,b)) SINCE [0,10) B(b,c)) SINCE [0,10) C(c,a)",
    "EXISTS b. (EXISTS a. A(a,b) SINCE [0,10) B(b,c)) SINCE [0,10) C(c,a)",
];

#[test]
fn accepts_every_preset_formula() {
    for f in PRESET_FORMULAS {
        assert_accepted(f);
    }
}

// -------------------------------------------------------------------------
// Acceptance: assorted safe shapes, including regressions for the dormant
// checker's bugs.
// -------------------------------------------------------------------------

#[test]
fn accepts_safe_shapes() {
    for f in [
        "TRUE",
        "A(x) AND x = 5",
        "A(x,y) AND x = y",
        "A(x) AND x < 5",
        "A(x) AND (NOT (x = 5))",
        // safe assignments (fresh variable extended from a constant / a
        // bound variable) — MonPoly's safe_assignment shapes
        "A(x) AND y = 5",
        "A(x) AND x = z",
        // assignment-shaped standalone equality as a temporal operand
        "P0() SINCE [0,10] (x2 = 0)",
        // aggregations recurse into the sub-expression
        "z <- Sum x; y A(x,y)",
        // past-guarded LETPAST recursion is fine
        "LETPAST P(x) = A(x) OR (PREVIOUS [0,5] P(x)) IN P(y)",
        // regression: ONCE inside LETPAST must not poison an otherwise
        // past-guarded recursion (dormant slp used lub instead of times,
        // so an unused-name ONCE subformula wrongly forced NonFutuRec)
        "LETPAST P(x) = (ONCE [0,5] A(x)) OR (PREVIOUS [0,5] P(x)) IN P(y)",
        // LET with binder == fv(definition)
        "LET P(x,y) = A(x,y) IN P(a,b)",
    ] {
        assert_accepted(f);
    }
}
