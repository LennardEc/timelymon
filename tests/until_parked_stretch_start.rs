//! Bounded UNTIL at a beta whose time point has no timestamp, through the
//! binary: the beta parks with the alpha stretch before it, and a due visit
//! that settles the stretch drops none of its alphas from the one the
//! stretch starts at, so the beta's timestamp places it, in that timestamp's
//! step. Before, the visit dropped the stretch's first alpha; when the
//! beta's timestamp came, the stretch before it started above the beta's own
//! start, and the beta stayed parked: plain UNTIL gave its verdicts only at
//! the end of the input, after the `SETTLED` lines covering them, and the
//! UNTIL aggregation gave none.
//!
//! The input keeps the timestamp contract: every time point gets its
//! timestamp before a watermark settles it. VeriMon gives (1,1) at 2..5 for
//! both formulas. Every verdict must come once, before the `SETTLED` line
//! that covers its time point, line by line (`-S 1 --progress`) and in one
//! step (`-S 1000`).

mod common;

use common::check_stepped;

/// Alphas at 0..5 with the timestamps 0..5, the beta at 6 before its
/// timestamp, a watermark that settles 0..5, then the timestamps of 6 (line
/// 9) and 7, and a watermark that settles them.
const INPUT: &str = "A, tp=0, ts=0, x0=1, x1=1
A, tp=1, ts=1, x0=1, x1=1
A, tp=2, ts=2, x0=1, x1=1
A, tp=3, ts=3, x0=1, x1=1
A, tp=4, ts=4, x0=1, x1=1
A, tp=5, ts=5, x0=1, x1=1
B, tp=6, x0=1, x1=1
>WATERMARK 6<
tp=6, ts=6
tp=7, ts=7
>WATERMARK 8<
";

/// The timestamp of the parked beta places it: its verdicts come in the
/// step of line 9, and those of the aggregation, which gives an aggregate
/// once its time point is settled, before the `SETTLED` lines.
#[test]
fn a_visit_leaves_a_parked_beta_its_alpha_stretch() {
    let want = [(2, "(1,1)"), (3, "(1,1)"), (4, "(1,1)"), (5, "(1,1)")];
    let by: Vec<(usize, &str, usize)> = want.iter().map(|&(tp, valuation)| (tp, valuation, 9)).collect();
    check_stepped("A(x0,x1) UNTIL [1,4] B(x0,x1)", INPUT, &want, &by);
    check_stepped("z <- SUM x0; x1 (A(x0,x1) UNTIL [1,4] B(x0,x1))", INPUT, &want, &[]);
}
