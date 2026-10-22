//! UNTIL with an unbounded window, through the binary: the operator holds one
//! capability and moves it up to the lowest gap in its keys' alpha runs, read
//! at the time points it was notified at. A notified time point can be
//! settled while one below it is still live, and a gap read above a live
//! time point is not final: a beta still to come there derives verdicts below
//! it. Before, the capability moved to such a gap, the `SETTLED` line passed
//! the alphas' time points, and their verdicts came after it, with the beta's
//! timestamp. A held capability never passes a time point whose verdict can
//! still be derived: the gap is read at the last time point below the lowest
//! live one, and the move is clamped to the settled floor in every
//! activation.
//!
//! The input keeps the timestamp contract. VeriMon gives (7,8) at 0..6. Every
//! verdict must come once, before the `SETTLED` line that covers its time
//! point, line by line (`-S 1 --progress`) and in one step (`-S 1000`).

mod common;

use common::check_stepped;

/// Alphas at 0..6 with the timestamps 0..6, the beta at 7 before its
/// timestamp, a watermark that settles 0..6, the timestamps of 8 and 9 and
/// the lines that settle them while 7 is live, then the timestamp of 7 (line
/// 14) and the line that settles it.
const INPUT: &str = "A, tp=0, ts=0, x0=7, x1=8
A, tp=1, ts=1, x0=7, x1=8
A, tp=2, ts=2, x0=7, x1=8
A, tp=3, ts=3, x0=7, x1=8
A, tp=4, ts=4, x0=7, x1=8
A, tp=5, ts=5, x0=7, x1=8
A, tp=6, ts=6, x0=7, x1=8
B, tp=7, x0=7, x1=8
>WATERMARK 7<
tp=8, ts=8
tp=9, ts=9
>ELAPSED 8<
>ELAPSED 9<
tp=7, ts=7
>ELAPSED 7<
";

/// The timestamp of the beta gives the verdicts, in the step of line 14,
/// before the `SETTLED` lines covering them.
#[test]
fn a_gap_above_a_live_time_point_holds_the_capability() {
    let want: Vec<(usize, &str)> = (0..=6).map(|tp| (tp, "(7,8)")).collect();
    let by: Vec<(usize, &str, usize)> = want.iter().map(|&(tp, valuation)| (tp, valuation, 14)).collect();
    check_stepped("A(x0,x1) UNTIL [1,*) B(x0,x1)", INPUT, &want, &by);
}
