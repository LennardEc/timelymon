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
//! A key that stores no alpha has its last gap at the time point read, which
//! is settled with everything below it. Before, such a key read as having no
//! gap, and while it lived the capability stayed where it was: a key whose
//! only beta lay far ahead held back every `SETTLED` line below it.
//!
//! The gaps are read at the highest notified time point, as far as the floor
//! allows, whenever that read point rises. Before, a notification read below
//! its own time point was used up, and the `SETTLED` lines above the read
//! waited for the next notification, or for the end of the input.
//!
//! The read looks up no timestamp: every time point up to it is settled, and
//! a key's gap reads only its alpha runs. Before, the read took the time
//! point's number for a timestamp and, where no time point carries that
//! timestamp, read nothing and was used up.
//!
//! The inputs keep the timestamp contract. Every verdict must come once,
//! before the `SETTLED` line that covers its time point, line by line
//! (`-S 1 --progress`) and in one step (`-S 1000`).

mod common;

use common::{capped_with, check_stepped};
use std::collections::BTreeMap;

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
/// before the `SETTLED` lines covering them. VeriMon gives (7,8) at 0..6.
#[test]
fn a_gap_above_a_live_time_point_holds_the_capability() {
    let want: Vec<(usize, &str)> = (0..=6).map(|tp| (tp, "(7,8)")).collect();
    let by: Vec<(usize, &str, usize)> = want.iter().map(|&(tp, valuation)| (tp, valuation, 14)).collect();
    check_stepped("A(x0,x1) UNTIL [1,*) B(x0,x1)", INPUT, &want, &by);
}

/// A beta at 9 of the key (5,5), which stores no alpha, comes first; then the
/// alpha and the beta of (7,8) at 0 and 1, and the timestamps of 2..8, each
/// followed by a watermark that settles it; the last watermark (line 18)
/// settles 8 and 9.
const BETA_AHEAD: &str = "B, tp=9, ts=9, x0=5, x1=5
A, tp=0, ts=0, x0=7, x1=8
B, tp=1, ts=1, x0=7, x1=8
>WATERMARK 2<
tp=2, ts=2
>WATERMARK 3<
tp=3, ts=3
>WATERMARK 4<
tp=4, ts=4
>WATERMARK 5<
tp=5, ts=5
>WATERMARK 6<
tp=6, ts=6
>WATERMARK 7<
tp=7, ts=7
>WATERMARK 8<
tp=8, ts=8
>WATERMARK 10<
";

/// The verdict comes with the beta that gives it (line 3), and the `SETTLED`
/// line of each time point t up to 7 in the step of the watermark that
/// settles t + 1 (line 2t + 4): the capability moves up to the gap it reads,
/// the last settled time point. Before, each waited for line 18, where the
/// beta at 9 settles and its key goes. VeriMon gives (7,8) at 0.
#[test]
fn a_key_without_an_alpha_holds_back_no_settled_line() {
    let policy = "A(x0,x1) UNTIL [1,*) B(x0,x1)";
    check_stepped(policy, BETA_AHEAD, &[(0, "(7,8)")], &[(0, "(7,8)", 3)]);
    let (code, stdout, _) = capped_with(policy, BETA_AHEAD, "1", "1", "30", &["--progress"]);
    assert_eq!(code, Some(0), "{stdout}");
    let settled = settled_after(&stdout);
    for tp in 0..=7 {
        let line = 2 * tp + 4;
        let read = settled.get(&tp).unwrap_or_else(|| panic!("no SETTLED line covers {tp}: {stdout}"));
        assert!(*read < line, "SETTLED {tp} after line {read}, not by line {line}: {stdout}");
    }
}

/// `INPUT`, then the timestamp of 10 (line 16), which stays live, and an
/// alpha of another key at 11.
fn input_with_ten_live() -> String {
    format!("{INPUT}tp=10, ts=10\nA, tp=11, ts=11, x0=1, x1=1\n")
}

/// The notifications for 8 and 9 come while 7 is live and are read at 6,
/// below the alpha run's end; once 7 settles (line 15) the read reaches 9,
/// whose gap is 9, and the `SETTLED` lines of 7 and 8 come in that step.
/// Before, they never came: no notification was left above 7. VeriMon gives
/// (7,8) at 0..6.
#[test]
fn a_notification_read_below_its_time_point_is_read_again() {
    let policy = "A(x0,x1) UNTIL [1,*) B(x0,x1)";
    let input = input_with_ten_live();
    let want: Vec<(usize, &str)> = (0..=6).map(|tp| (tp, "(7,8)")).collect();
    let by: Vec<(usize, &str, usize)> = want.iter().map(|&(tp, valuation)| (tp, valuation, 14)).collect();
    check_stepped(policy, &input, &want, &by);
    let (code, stdout, _) = capped_with(policy, &input, "1", "1", "30", &["--progress"]);
    assert_eq!(code, Some(0), "{stdout}");
    let settled = settled_after(&stdout);
    for tp in 7..=8 {
        let read = settled.get(&tp).unwrap_or_else(|| panic!("no SETTLED line covers {tp}: {stdout}"));
        assert!(*read < 15, "SETTLED {tp} after line {read}, not by line 15: {stdout}");
    }
}

/// The alpha and the beta of (7,8) at 0 and 1, the timestamps 2 of 2 and 10
/// of 3, the watermark that settles 0..3 (line 5), and the timestamp of 4,
/// which stays live. No time point carries the timestamp 3.
const MIXED: &str = "A, tp=0, ts=0, x0=7, x1=8
B, tp=1, ts=1, x0=7, x1=8
tp=2, ts=2
tp=3, ts=10
>WATERMARK 4<
tp=4, ts=20
";

/// The verdicts come with the beta (line 2), and the `SETTLED` lines of 0..2
/// in the step of the watermark (line 5): the read at 3, the last settled
/// time point, gives the key's gap 3. Before, that read found no time point
/// with the timestamp 3, and the `SETTLED` lines came at the end of the
/// input. VeriMon gives (7,8) at 0 for [1,*), and at 0 and 1 for [0,*).
#[test]
fn the_gap_read_looks_up_no_timestamp() {
    for (policy, want) in [
        ("A(x0,x1) UNTIL [1,*) B(x0,x1)", vec![(0, "(7,8)")]),
        ("A(x0,x1) UNTIL [0,*) B(x0,x1)", vec![(0, "(7,8)"), (1, "(7,8)")]),
    ] {
        let by: Vec<(usize, &str, usize)> = want.iter().map(|&(tp, valuation)| (tp, valuation, 2)).collect();
        check_stepped(policy, MIXED, &want, &by);
        let (code, stdout, _) = capped_with(policy, MIXED, "1", "1", "30", &["--progress"]);
        assert_eq!(code, Some(0), "{stdout}");
        let settled = settled_after(&stdout);
        for tp in 0..=2 {
            let read = settled.get(&tp).unwrap_or_else(|| panic!("{policy}: no SETTLED line covers {tp}: {stdout}"));
            assert!(*read < 5, "{policy}: SETTLED {tp} after line {read}, not by line 5: {stdout}");
        }
    }
}

/// The number of input lines read before the `SETTLED` line that covers each
/// time point, in `-S 1 --progress` output.
fn settled_after(stdout: &str) -> BTreeMap<usize, usize> {
    let mut read = 0;
    let mut settled = BTreeMap::new();
    for line in stdout.lines() {
        if let Some(n) = line.strip_prefix("#progress ") {
            read = n.trim().parse().unwrap();
        } else if let Some(tps) = line.strip_prefix("SETTLED: Time point(s) ") {
            let (lo, hi) = tps.split_once('-').unwrap_or((tps, tps));
            for tp in lo.parse::<usize>().unwrap()..=hi.parse().unwrap() {
                settled.entry(tp).or_insert(read);
            }
        }
    }
    settled
}
