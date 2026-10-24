//! NEXT through the binary, when time points above a live one settle first.
//! The verdict at i reads the timestamps of i and i + 1, so while i + 1 is
//! live the timestamp of i must stay. The history cut of a notification at
//! a settled time point above the lowest live one f stops at f - 1. Before,
//! it stopped at f and dropped f - 1's timestamp, and once f's data came the
//! verdict at f - 1 was lost.
//!
//! Every verdict must come once, before the `SETTLED` line that covers its
//! time point, line by line (`-S 1 --progress`) and in one step (`-S 1000`).

mod common;

use common::check_stepped;

/// The timestamps of 0 to 3 first; 0 and 2 settle while 1 is live (lines 5
/// and 6); then the fact at 1 (line 7) and the lines that settle 1 and 3.
const SETTLED_ABOVE_LIVE: &str = "tp=0, ts=0
tp=1, ts=1
tp=2, ts=2
tp=3, ts=3
>ELAPSED 0<
>ELAPSED 2<
A, tp=1, x0=7, x1=8
>ELAPSED 1<
>ELAPSED 3<
";

/// A at 1 lies one timestamp after 0, inside [0,2]: the verdict at 0 comes
/// once 1 is settled (line 8). Before, the notification at 2 dropped the
/// timestamp of 0 while 1 was live, and the verdict never came. VeriMon
/// gives (7,8) at 0.
#[test]
fn the_time_point_below_the_lowest_live_one_keeps_its_timestamp() {
    check_stepped("NEXT [0,2] A(x0,x1)", SETTLED_ABOVE_LIVE, &[(0, "(7,8)")], &[(0, "(7,8)", 9)]);
}
