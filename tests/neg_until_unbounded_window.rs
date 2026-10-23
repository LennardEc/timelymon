//! NOT UNTIL with an unbounded window, through the binary. A beta at j
//! gives the verdict at every time point i at or below j whose timestamp
//! lies a or more below j's, back to the last alpha of its key below j.
//!
//! The window of a beta read while its timestamp is unknown ends at the
//! last time point a below the earliest timestamp the beta can have, and it
//! reaches up as the timestamps arrive. Before, it stayed where it was read,
//! and the verdicts between that end and the true one were lost.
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
