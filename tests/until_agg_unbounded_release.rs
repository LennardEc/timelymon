//! UNTIL aggregations with an unbounded window, through the binary: an
//! aggregate is released once every key's alpha runs have a gap at or above
//! its time point, read where every time point up to it is settled. A key
//! that stores no alpha has its last gap there: no alpha of it is still to
//! come, and a run the clean-up dropped is closed by holes that were settled
//! when it went. Before, such a key read as having no gap and held back every
//! release while it lived. Here the clean-up drops the key (1,1), a beta
//! brings it back at 5, and a beta at every time point after keeps it, so
//! every aggregate from 5 on came only at the end of the input.
//!
//! The input keeps the timestamp contract. VeriMon gives (2,1) at 3 and 6 for
//! [1,*), and (2,1) at 3 and 4, (1,1) at 5, (3,1) at 6 and 7 and (1,1) at
//! 8..10 for [0,*). Every aggregate must come once, before the `SETTLED` line
//! that covers its time point, line by line (`-S 1 --progress`) and in one
//! step (`-S 1000`), and in the step that makes it final.

mod common;

use common::check_stepped;

/// The alphas of (1,1) at 0..2, dropped once the watermark of line 6
/// settles its gap at 3; (2,1)'s alpha at 3 and beta at 4; (1,1) back with a
/// beta at 5 (line 7) and one at every time point after; (2,1)'s alpha at 6
/// and beta at 7 (line 12); a watermark after every time point.
const INPUT: &str = "A, tp=0, ts=0, x0=1, x1=1
A, tp=1, ts=1, x0=1, x1=1
A, tp=2, ts=2, x0=1, x1=1
A, tp=3, ts=3, x0=2, x1=1
B, tp=4, ts=4, x0=2, x1=1
>WATERMARK 5<
B, tp=5, ts=5, x0=1, x1=1
>WATERMARK 6<
A, tp=6, ts=6, x0=2, x1=1
B, tp=6, ts=6, x0=1, x1=1
>WATERMARK 7<
B, tp=7, ts=7, x0=2, x1=1
B, tp=7, ts=7, x0=1, x1=1
>WATERMARK 8<
B, tp=8, ts=8, x0=1, x1=1
>WATERMARK 9<
B, tp=9, ts=9, x0=1, x1=1
>WATERMARK 10<
B, tp=10, ts=10, x0=1, x1=1
>WATERMARK 11<
";

/// Each aggregate comes in the step of the watermark that settles the last
/// time point it reads: the alpha at 6 is read by the beta at 7, settled by
/// line 14; a beta alone is read at its own time point.
#[test]
fn a_key_without_an_alpha_holds_back_no_release() {
    let want = [(3, "(2,1)"), (6, "(2,1)")];
    let by = [(3, "(2,1)", 6), (6, "(2,1)", 14)];
    check_stepped("z <- SUM x0; x1 (A(x0,x1) UNTIL [1,*) B(x0,x1))", INPUT, &want, &by);

    let want = [
        (3, "(2,1)"),
        (4, "(2,1)"),
        (5, "(1,1)"),
        (6, "(3,1)"),
        (7, "(3,1)"),
        (8, "(1,1)"),
        (9, "(1,1)"),
        (10, "(1,1)"),
    ];
    let by = [
        (3, "(2,1)", 6),
        (4, "(2,1)", 6),
        (5, "(1,1)", 8),
        (6, "(3,1)", 14),
        (7, "(3,1)", 14),
        (8, "(1,1)", 16),
        (9, "(1,1)", 18),
        (10, "(1,1)", 20),
    ];
    check_stepped("z <- SUM x0; x1 (A(x0,x1) UNTIL [0,*) B(x0,x1))", INPUT, &want, &by);
}
