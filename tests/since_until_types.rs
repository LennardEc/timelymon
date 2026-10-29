//! The left operand of SINCE and UNTIL is typed like the right one, as in
//! VeriMon's type check. A SUM over a string column or a MED over Int and
//! Float values inside it is refused when the plan is built (exit 2), and so
//! is a variable that both operands bind with different types. Before, the
//! first two aborted a worker under SINCE and the third ran on. Every
//! expected verdict set here is VeriMon's on the same trace.

mod common;

use common::run_typed;

const SIG: &str = "A(string)\nB(int)\nI(int)\nF(float)\n";
const LOG: &str = "A, tp=0, ts=0, x=a\nB, tp=0, ts=0, x=1\nI, tp=0, ts=0, x=1\nF, tp=0, ts=0, x=1.5\n\
A, tp=1, ts=1, x=b\nB, tp=1, ts=1, x=1\nI, tp=1, ts=1, x=2\nF, tp=1, ts=1, x=2.5\n\
B, tp=2, ts=2, x=2\n";

fn refused(policy: &str, reason: &str) {
    let (code, _, stderr) = run_typed(SIG, LOG, policy);
    assert_eq!(code, Some(2), "{policy}: {stderr}");
    assert!(stderr.contains(reason), "{policy}: {stderr}");
    assert!(!stderr.contains("panicked"), "{policy}: {stderr}");
}

#[test]
fn an_aggregation_undefined_on_its_column_in_a_left_operand_is_refused() {
    refused("(s <- SUM x A(x)) SINCE [0,3] A(s)", "undefined on the string column");
    refused("(s <- MED x (I(x) OR F(x))) SINCE [0,3] B(s)", "'x' has the type");
    refused("(s <- MED x (I(x) OR F(x))) UNTIL [0,3] B(s)", "'x' has the type");
}

#[test]
fn a_variable_of_two_types_across_the_operands_is_refused() {
    refused("A(x) SINCE [0,3] B(x)", "'x' has the type");
    // The SUM's result has its term's type.
    refused("(s <- SUM x A(x)) SINCE [0,3] B(s)", "'s' has the type");
    refused("(NOT A(x)) SINCE [0,3] B(x)", "'x' has the type");
    refused("B(x) UNTIL [0,3] A(x)", "'x' has the type");
}

#[test]
fn operands_of_one_type_are_monitored() {
    for (policy, want) in [
        ("(NOT I(x)) SINCE [0,3] B(x)", vec![(0, "(1)"), (1, "(1)"), (2, "(1)"), (2, "(2)")]),
        ("(s <- SUM x I(x)) SINCE [0,3] B(s)", vec![(0, "(1)"), (1, "(1)"), (2, "(2)")]),
    ] {
        let (code, got, stderr) = run_typed(SIG, LOG, policy);
        assert_eq!(code, Some(0), "{policy}: {stderr}");
        let want: common::Verdicts = want.into_iter().map(|(tp, v)| (tp, v.to_string())).collect();
        assert_eq!(got, want, "{policy}");
    }
}
