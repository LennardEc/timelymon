//! NOT UNTIL with an unbounded window, through the binary. A beta at j
//! gives the verdict at every time point i at or below j whose timestamp
//! lies a or more below j's, back to the last alpha of its key below j.
//!
//! The window of a beta read while its timestamp is unknown ends at the
//! last time point a below the earliest timestamp the beta can have, and it
//! reaches up as the timestamps arrive. Before, it stayed where it was read,
//! and the verdicts between that end and the true one were lost.
//!
//! A key the operator has not seen holds no alpha, so its first beta
//! reaches back to the start of the trace: while a beta can still come,
//! every time point's verdict can still be derived, and the operator's held
//! capability stays where it is. Before, it moved up to the lowest last
//! alpha of the keys it held, and a new key's verdicts came after the
//! `SETTLED` lines covering them.
//!
//! Every verdict must come once, before the `SETTLED` line that covers its
//! time point, line by line (`-S 1 --progress`) and in one step (`-S 1000`).

mod common;

use common::check_stepped;

/// The timestamps of 0, 1 and 3 (0, 1 and 10), and the lines that settle 0
/// and 1; the beta of (7,8) at 2 before its timestamp, then that timestamp
/// (5, line 7) and the lines that settle 2 and 3.
const UNDATED_BETA: &str = "tp=0, ts=0
tp=1, ts=1
tp=3, ts=10
>ELAPSED 0<
>ELAPSED 1<
A, tp=2, x0=7, x1=8
tp=2, ts=5
>ELAPSED 2<
>ELAPSED 3<
";

/// The beta at 2 has a timestamp between 1 and 10 when it arrives, so its
/// window for [1,*) holds 0 at least, and once its timestamp is 5 (line 7)
/// it holds 1 too, whose timestamp lies 4 below: the verdict at 1 comes in
/// that step. Before, it never came. VeriMon gives (7,8) at 0 and 1.
#[test]
fn a_window_read_before_its_beta_is_dated_reaches_up_once_it_is() {
    check_stepped(
        "(NOT B(x0,x1)) UNTIL [1,*) A(x0,x1)",
        UNDATED_BETA,
        &[(0, "(7,8)"), (1, "(7,8)")],
        &[(1, "(7,8)", 7)],
    );
}

/// `UNDATED_BETA` with the beta of (7,8) at 1 too, dated from the start (line
/// 4). As the anti-join's right operand the NOT UNTIL holds at 0 and 1, so
/// of the two time points where A holds only 2 passes.
const ANTI_JOIN_OVER_UNDATED_BETA: &str = "tp=0, ts=0
tp=1, ts=1
tp=3, ts=10
A, tp=1, x0=7, x1=8
>ELAPSED 0<
>ELAPSED 1<
A, tp=2, x0=7, x1=8
tp=2, ts=5
>ELAPSED 2<
>ELAPSED 3<
";

/// The verdict at 1 that the right operand's window reaches only once the
/// beta at 2 is dated keeps (7,8) at 1 out. Before, the window stayed
/// short and the anti-join gave (7,8) at 1 as well. VeriMon gives (7,8) at
/// 2 only.
#[test]
fn an_anti_join_keeps_out_what_a_window_reaches_once_its_beta_is_dated() {
    check_stepped(
        "A(x0,x1) AND NOT ((NOT B(x0,x1)) UNTIL [1,*) A(x0,x1))",
        ANTI_JOIN_OVER_UNDATED_BETA,
        &[(2, "(7,8)")],
        &[],
    );
}

/// The alphas of (7,8) at 0 and 2 and its beta at 1, a watermark that
/// settles them (line 4), the timestamp of 3 and a watermark that settles it
/// (line 6); then the beta of (5,5) at 4, a key not seen before (line 7),
/// and a watermark above it.
const NEW_KEY: &str = "B, tp=0, ts=0, x0=7, x1=8
A, tp=1, ts=1, x0=7, x1=8
B, tp=2, ts=2, x0=7, x1=8
>WATERMARK 3<
tp=3, ts=3
>WATERMARK 4<
A, tp=4, ts=4, x0=5, x1=5
>WATERMARK 5<
";

/// The beta of (5,5) gives its verdicts down to 0, each before the
/// `SETTLED` line covering it. Before, the `SETTLED` line of 0 and 1 came in
/// the step of line 4, when the capability moved up to the alpha of (7,8)
/// at 2, and the verdicts of (5,5) there came after it. VeriMon gives (7,8)
/// at 1 and (5,5) at 0..4 for [0,*), and (5,5) at 0..2 for [2,*).
#[test]
fn a_key_not_seen_yet_holds_back_every_settled_line() {
    let new_key: Vec<(usize, &str)> = (0..=4).map(|tp| (tp, "(5,5)")).collect();
    let mut want = new_key.clone();
    want.push((1, "(7,8)"));
    check_stepped("(NOT B(x0,x1)) UNTIL [0,*) A(x0,x1)", NEW_KEY, &want, &[]);
    check_stepped("(NOT B(x0,x1)) UNTIL [2,*) A(x0,x1)", NEW_KEY, &new_key[..=2], &[]);
}
