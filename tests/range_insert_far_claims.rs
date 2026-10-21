//! Far claims through the binary for the operators that take a range of
//! betas an alike run at a time: a claim ten billion time points away reaches
//! them as one range, and the run finishes under 256 MB within seconds, with
//! every verdict, the ones over the claimed stretch as one range. At one and
//! two workers, on the inputs of
//! `tp_eq_ts_binary_claims_ten_billion_time_points_away_in_constant_memory`:
//! a fact and a claim far above it closed by a WATERMARK; the same claim
//! before the fact; and a WATERMARK far below a fact. Under `--tp-eq-ts`, and
//! without it, where the time points the claim settles have no timestamp.
//! The expected verdicts are those of the per-point binary on the same inputs
//! with the claim 400 time points away, their ends near the claim moved up
//! with it.
//!
//! Here so far: PREVIOUS and NEXT; ONCE and EVENTUALLY with an interval
//! [0,b], with an interval [a,b] and with an interval that has no end;
//! SINCE, UNTIL, NOT SINCE and NOT UNTIL with an interval that starts at 0;
//! SINCE and UNTIL with an interval that starts above 0; the alphas of NOT
//! SINCE and NOT UNTIL; and the aggregations over ONCE, SINCE, UNTIL and
//! EVENTUALLY with an interval [0,b], and over ONCE, EVENTUALLY, SINCE and
//! UNTIL with an interval [a,b]. Not yet: the operators that still take
//! their betas one by one, NOT SINCE and NOT UNTIL with an interval that
//! starts above 0.

mod common;

use common::{capped_with, merged_ranges};

const FAR: usize = 10_000_000_000;

type Expected = Vec<(String, Vec<(usize, usize)>)>;

fn on(valuation: &str, ranges: &[(usize, usize)]) -> Expected {
    vec![(valuation.to_string(), ranges.to_vec())]
}

/// The verdicts of two valuations, in their order.
fn both(first: Expected, second: Expected) -> Expected {
    [first, second].concat()
}

/// The inputs: a fact and a claim far above it closed by a WATERMARK; the
/// claim before the fact; a fact far above and a WATERMARK below it.
fn inputs() -> [(&'static str, String); 3] {
    let fact = |p: &str, tp: usize| format!("{p}, tp={tp}, ts={tp}, x0=1, x1=1\n");
    let above = fact("A", 0) + &fact("B", 0) + &format!(">ELAPSED {FAR}<\n>WATERMARK {}<\n", FAR + 1);
    let before_the_fact = format!(">ELAPSED {FAR}<\n") + &fact("A", 0) + &fact("B", 0);
    let below = fact("B", FAR) + &fact("A", FAR) + ">WATERMARK 5<\n";
    [("above", above), ("before the fact", before_the_fact), ("below", below)]
}

/// Every case at one and two workers under memcap: it ends, stays under
/// 64 MB and gives the expected verdicts, (verdicts after the fact at 0,
/// verdicts with the fact at FAR).
fn far_claims(cases: Vec<(&str, Expected, Expected)>, flags: &[&str]) {
    // A debug build runs every operator's checks on every step.
    let seconds = if cfg!(debug_assertions) { "120" } else { "10" };
    let inputs = inputs();
    for (policy, at_zero, at_far) in cases {
        for (name, input) in &inputs {
            let expected = if *name == "below" { &at_far } else { &at_zero };
            for workers in ["1", "2"] {
                let (code, stdout, total) = capped_with(policy, input, workers, "1", seconds, flags);
                let ctx = format!("`{policy}` {name} -w {workers} {flags:?}");
                assert_eq!(code, Some(0), "{ctx}: exit code (124 is the time limit, {seconds} s; 123 the memory limit): {stdout}");
                assert!(total < 64, "{ctx}: {total} MB");
                assert_eq!(&merged_ranges(&stdout).into_iter().collect::<Vec<_>>(), expected, "{ctx}");
            }
        }
    }
}

#[test]
fn range_inserts_take_a_claim_ten_billion_time_points_away_in_constant_memory() {
    // (formula, verdicts after the fact at 0, verdicts with the fact at FAR)
    let cases: Vec<(&str, Expected, Expected)> = vec![
        ("PREVIOUS TRUE", on("()", &[(1, FAR)]), on("()", &[(5, FAR)])),
        ("ONCE [0,3] TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("ONCE [1,*) TRUE", on("()", &[(1, FAR)]), on("()", &[(5, FAR)])),
        ("ONCE [0,3] x0 = 1", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        ("PREVIOUS ONCE [0,*) A(x0,x1)", on("(1,1)", &[(1, FAR)]), vec![]),
        ("EVENTUALLY [0,3] TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("EVENTUALLY [0,*) TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("EVENTUALLY [2,*) TRUE", on("()", &[(0, FAR - 2)]), on("()", &[(4, FAR - 2)])),
        ("NEXT TRUE", on("()", &[(0, FAR - 1)]), on("()", &[(4, FAR - 1)])),
        ("A(1,1) SINCE [0,*) TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("A(1,1) SINCE [0,3] TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("(NOT A(1,1)) SINCE [0,*) TRUE", on("()", &[(0, FAR)]), on("()", &[(4, FAR)])),
        ("A(x0,x0) UNTIL [0,*) x0 = 1", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        ("(NOT A(x0,x0)) UNTIL [0,3] x0 = 1", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        ("(NOT (ONCE [0,*) A(x0,x1))) SINCE [0,*) B(x0,x1)", on("(1,1)", &[(0, 0)]), on("(1,1)", &[(FAR, FAR)])),
        ("(NOT x0 = 1) UNTIL [1,3] A(x0,x0)", vec![], vec![]),
        ("c <- CNT x0 ONCE [0,3] x0 = 1", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        ("c <- CNT x0 (A(x0,x0) SINCE [0,3] x0 = 1)", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        ("c <- CNT x0 (A(x0,x0) UNTIL [0,3] x0 = 1)", on("(1)", &[(0, FAR)]), on("(1)", &[(4, FAR)])),
        // By group, over betas that hold from their fact on: a record reaches
        // the aggregation as one range up to the claim. On 124b30c5, where the
        // aggregations still took a record one beta at a time, the inputs with
        // the fact at 0 stop these four at the memory limit (ONCE, EVENTUALLY)
        // or the time limit (SINCE, UNTIL); they pass since the aggregations
        // take a record whole.
        ("c <- CNT x0; x1 ONCE [0,3] (ONCE [0,*) A(x0,x1))", on("(1,1)", &[(0, FAR)]), on("(1,1)", &[(FAR, FAR)])),
        ("c <- CNT x0; x1 ((ONCE [0,*) A(x0,x1)) SINCE [0,3] (ONCE [0,*) B(x0,x1)))", on("(1,1)", &[(0, FAR)]), on("(1,1)", &[(FAR, FAR)])),
        ("c <- CNT x0; x1 (A(x0,x1) UNTIL [0,3] (ONCE [0,*) B(x0,x1)))", on("(1,1)", &[(0, FAR)]), on("(1,1)", &[(FAR, FAR)])),
        ("c <- CNT x0; x1 EVENTUALLY [0,3] (ONCE [0,*) A(x0,x1))", on("(1,1)", &[(0, FAR)]), on("(1,1)", &[(FAR - 3, FAR)])),
    ];
    far_claims(cases, &["--tp-eq-ts"]);
}

/// ONCE and EVENTUALLY with an interval [a,b]: a beta placed after a gap, or
/// parked until its window is placed, under `--tp-eq-ts`.
#[test]
fn windows_a_b_take_a_claim_ten_billion_time_points_away_in_constant_memory() {
    let cases: Vec<(&str, Expected, Expected)> = vec![
        ("ONCE [2,5] TRUE", on("()", &[(2, FAR)]), on("()", &[(6, FAR)])),
        ("EVENTUALLY [2,5] TRUE", on("()", &[(0, FAR - 2)]), on("()", &[(4, FAR - 2)])),
        ("ONCE [2,5] x0 = 1", on("(1)", &[(2, FAR)]), on("(1)", &[(6, FAR)])),
        ("EVENTUALLY [1,3] x0 = 1", on("(1)", &[(0, FAR - 1)]), on("(1)", &[(4, FAR - 1)])),
        ("PREVIOUS ONCE [1,2] TRUE", on("()", &[(2, FAR)]), on("()", &[(6, FAR)])),
        (
            "c <- CNT x0 ONCE [1,3] x0 = 1",
            both(on("(0)", &[(0, 0)]), on("(1)", &[(1, FAR)])),
            both(on("(0)", &[(4, 4)]), on("(1)", &[(5, FAR)])),
        ),
        (
            "c <- CNT x0 EVENTUALLY [1,3] x0 = 1",
            both(on("(0)", &[(FAR, FAR)]), on("(1)", &[(0, FAR - 1)])),
            both(on("(0)", &[(FAR, FAR)]), on("(1)", &[(4, FAR - 1)])),
        ),
    ];
    far_claims(cases, &["--tp-eq-ts"]);
}

/// SINCE and UNTIL with an interval [a,b] or [a,*): a beta placed by the
/// alphas next to it, or parked until they and its timestamps place it, under
/// `--tp-eq-ts`.
#[test]
fn windows_from_a_take_a_claim_ten_billion_time_points_away_in_constant_memory() {
    let cases: Vec<(&str, Expected, Expected)> = vec![
        ("A(1,1) SINCE [2,*) TRUE", vec![], vec![]),
        ("A(1,1) SINCE [2,5] TRUE", vec![], vec![]),
        ("(ONCE [0,*) A(x0,x1)) SINCE [1,*) B(x0,x1)", on("(1,1)", &[(1, FAR)]), vec![]),
        ("(ONCE [0,*) A(x0,x1)) SINCE [1,3] B(x0,x1)", on("(1,1)", &[(1, 3)]), vec![]),
        ("A(x0,x0) SINCE [1,3] x0 = 1", vec![], on("(1)", &[(FAR, FAR)])),
        ("A(x0,x0) SINCE [2,*) x0 = 1", vec![], vec![]),
        ("A(x0,x0) UNTIL [1,3] x0 = 1", on("(1)", &[(0, 0)]), vec![]),
        ("A(x0,x0) UNTIL [1,*) x0 = 1", on("(1)", &[(0, 0)]), vec![]),
        ("(EVENTUALLY [0,*) A(x0,x1)) UNTIL [1,3] B(x0,x1)", vec![], on("(1,1)", &[(FAR - 3, FAR - 1)])),
        (
            "c <- CNT x0 (A(x0,x0) SINCE [1,3] x0 = 1)",
            on("(0)", &[(0, FAR)]),
            both(on("(0)", &[(4, FAR - 1)]), on("(1)", &[(FAR, FAR)])),
        ),
        (
            "c <- CNT x0 (A(x0,x0) UNTIL [1,3] x0 = 1)",
            both(on("(0)", &[(1, FAR)]), on("(1)", &[(0, 0)])),
            on("(0)", &[(4, FAR)]),
        ),
    ];
    far_claims(cases, &["--tp-eq-ts"]);
}

/// Without the flag the time points a claim settles have no timestamp: the
/// betas over them go in as one timestamp span, and an interval that needs a
/// timestamp there gives no verdict.
#[test]
fn range_inserts_take_time_points_without_a_timestamp_in_constant_memory() {
    let cases: Vec<(&str, Expected, Expected)> = vec![
        ("PREVIOUS TRUE", vec![], on("()", &[(FAR, FAR)])),
        ("ONCE [0,3] TRUE", on("()", &[(0, 0)]), on("()", &[(0, FAR)])),
        ("EVENTUALLY [0,3] TRUE", on("()", &[(0, 0)]), on("()", &[(0, FAR)])),
        ("EVENTUALLY [0,*) TRUE", on("()", &[(0, 0)]), on("()", &[(0, FAR)])),
        ("EVENTUALLY [2,*) TRUE", vec![], vec![]),
        ("NEXT TRUE", vec![], on("()", &[(FAR - 1, FAR - 1)])),
        ("A(1,1) SINCE [0,3] TRUE", on("()", &[(0, 0)]), on("()", &[(0, FAR)])),
        ("A(x0,x0) UNTIL [0,3] x0 = 1", on("(1)", &[(0, 0)]), on("(1)", &[(0, FAR)])),
        ("ONCE [2,5] TRUE", vec![], vec![]),
        ("EVENTUALLY [2,5] TRUE", vec![], vec![]),
        ("A(1,1) SINCE [2,5] TRUE", vec![], vec![]),
        ("A(x0,x0) UNTIL [1,3] x0 = 1", vec![], vec![]),
    ];
    far_claims(cases, &[]);
}
