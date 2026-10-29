//! Bounded EVENTUALLY at a beta whose time point has no timestamp, through the
//! binary: the timestamps of the time points next to it bound its timestamp,
//! and the timestamp that makes its window known places it (extends its run
//! down to the positions now inside the window), in that timestamp's step.
//! Before, a new timestamp updated only the betas whose window reaches it, and
//! such a beta waited for an update that happened to find its key: a later
//! timestamp whose range reached the key's band, as long as an older run of
//! the key kept that band low. Once due windows removed the older run, the
//! verdict came later or never (found by differential testing).
//!
//! The input is such a case, fed line by line (`-S 1 --progress`); every
//! verdict must come once, before the `SETTLED` line that covers its time
//! point, and no later than the step of the line whose timestamp places it,
//! before the beta's own timestamp. The batch run (`-S 1000`) must give the
//! same set.

mod common;

use common::check_stepped;

/// The timestamp lines `tp=<tp>, ts=<ts>` of `tps`.
fn timestamp_lines(tps: impl IntoIterator<Item = (usize, usize)>) -> String {
    tps.into_iter().map(|(tp, ts)| format!("tp={tp}, ts={ts}\n")).collect()
}

/// B(1,3) at 72 arrives without a timestamp after 71 has one (103); 73's
/// timestamp bounds it to [103, 104]: 70 (102) and 71 lie in its window.
/// 66's timestamp reached it only through the run at 60, which the
/// watermark's due windows remove. 72's own timestamp comes after both. The
/// time points the case left without a timestamp get theirs: 0 to 64 before
/// the watermark, 67 to 69 at the end.
#[test]
fn a_timestamp_above_a_beta_without_one_extends_its_run() {
    let head = timestamp_lines((0..60).map(|tp| (tp, tp)).chain((61..65).map(|tp| (tp, tp + 29))));
    let case = "C, tp=65, ts=96, x0=2, x1=1
B, tp=60, ts=89, x0=1, x1=3
A, tp=71, ts=103, x0=2, x1=3
>WATERMARK 65<
B, tp=72, x0=1, x1=3
B, tp=70, ts=102, x0=3, x1=2
A, tp=73, ts=104, x0=2, x1=2
A, tp=66, ts=96, x0=2, x1=1
tp=72, ts=104
";
    let tail = timestamp_lines([(67, 97), (68, 98), (69, 99)]);
    let input = format!("{head}{case}{tail}");
    // the line of 73's timestamp
    let placing = head.lines().count() + 7;
    let want = [(60, "(1,3)"), (70, "(1,3)"), (70, "(3,2)"), (71, "(1,3)"), (72, "(1,3)")];
    check_stepped("EVENTUALLY [0,2] B(x0,x1)", &input, &want, &[(70, "(1,3)", placing), (71, "(1,3)", placing)]);
}
