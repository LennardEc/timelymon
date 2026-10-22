//! A past window's claim on a live stretch reads which time points have
//! their timestamps off the delivered timestamps, and ends just before the
//! first time point whose timestamp lies beyond its reach, through the
//! binary. Before, the claim read off the time frontier which time points
//! had their timestamps (a live one whose timestamp had arrived counted as
//! without one, and nothing at or above the time input's open element had
//! one), and found its end by a search that, in a run of equal timestamps
//! holding a time point without one, landed now on the run's first time
//! point and now on its last. From the last, the walk to the next time
//! point with a timestamp met the time input's open element, the reach
//! counted as unbounded, the claim was folded into an open element from its
//! stretch's start, and the capability set clipped that to the open element
//! it held: the stretch's time points were given up while a late fact there
//! could still reach them, and a verdict came after the `SETTLED` line that
//! covered it.
//!
//! Both inputs keep the timestamp contract: every time point has its
//! timestamp before it is settled, by its claim or at the end of the input.
//! Every verdict must come once, before the `SETTLED` line that covers its
//! time point, line by line (`-S 1 --progress`) and in one step (`-S 1000`).

mod common;

use common::check_stepped;

/// From one-worker cell ooo-epoch/late/elapsed of `(ONCE[0,5] A(x0,x1)) OR
/// B(x0,x1)` on t11_rand, reduced: the late fact at 18 waits for its
/// timestamp (line 9) while 19 is claimed; 23 and 25 share the timestamp 28
/// with 24 between them without one, and 31 and 33 have theirs, above the
/// time input's open element at 26. The claim of the stretch ending at 18
/// reaches from 19's timestamp, 23, up to 28, and so up to 30. The verdicts
/// are those at 18 and 19 (timestamps 21 and 23): 20 to 22 get theirs, 27,
/// and 24 its 28 only at the end, and until then theirs can lie anywhere
/// from 23 to 28. The time points the input names nowhere else get theirs
/// last: 0 to 17 below 18's, 26 to 30 between 25's and 31's, and 32 between
/// 31's and 33's.
const ONCE_INPUT: &str = "tp=23, ts=28
tp=25, ts=28
>ELAPSED 25<
tp=31, ts=41
tp=19, ts=23
>ELAPSED 19<
A, tp=18, x0=7, x1=8
tp=33, ts=42
tp=18, ts=21
tp=20, ts=27
tp=21, ts=27
tp=22, ts=27
tp=24, ts=28
tp=0, ts=0
tp=1, ts=1
tp=2, ts=2
tp=3, ts=3
tp=4, ts=4
tp=5, ts=5
tp=6, ts=6
tp=7, ts=7
tp=8, ts=8
tp=9, ts=9
tp=10, ts=10
tp=11, ts=11
tp=12, ts=12
tp=13, ts=13
tp=14, ts=14
tp=15, ts=15
tp=16, ts=16
tp=17, ts=17
tp=26, ts=30
tp=27, ts=31
tp=28, ts=32
tp=29, ts=33
tp=30, ts=34
tp=32, ts=41
";

#[test]
fn a_once_claim_reaches_the_first_timestamp_beyond_its_bound() {
    check_stepped("(ONCE[0,5] A(x0,x1)) OR B(x0,x1)", ONCE_INPUT, &[(18, "(7,8)"), (19, "(7,8)")], &[]);
}

/// From one-worker cell ooo-epoch/with-facts/islands of `A(x0,x1) SINCE
/// [0,4] (EVENTUALLY [1,3] B(x0,x1))` on t11_rand, reduced and moved down by
/// 103: the stretch 0..6 is live while 11, 12 and 14 share the timestamp 150
/// and 13 has none yet (line 12 gives it), below the time input's open
/// element at 15; the right operand gives its betas at 2..5 only once B
/// arrives at 6 (line 18) and 5 has its timestamp (line 21), and the verdict
/// at 6 rests on the beta at 5. 3 and 4 get their timestamps only at the
/// end, 143 each, one of the 6 completions their neighbours allow; VeriMon
/// gives (7,8) at 2..6 in each of them.
const SINCE_INPUT: &str = "tp=9, ts=147
>ELAPSED 9<
tp=2, ts=142
tp=12, ts=150
tp=14, ts=150
>ELAPSED 14<
tp=11, ts=150
tp=8, ts=147
>ELAPSED 8<
tp=7, ts=146
>ELAPSED 7<
tp=13, ts=150
tp=1, ts=141
tp=10, ts=148
>ELAPSED 10<
tp=6, ts=145
A, tp=6, x0=7, x1=8
B, tp=6, x0=7, x1=8
>ELAPSED 6<
tp=0, ts=140
tp=5, ts=144
tp=3, ts=143
tp=4, ts=143
";

#[test]
fn a_since_claim_reaches_the_first_timestamp_beyond_its_bound() {
    let want = [(2, "(7,8)"), (3, "(7,8)"), (4, "(7,8)"), (5, "(7,8)"), (6, "(7,8)")];
    check_stepped("A(x0,x1) SINCE [0,4] (EVENTUALLY [1,3] B(x0,x1))", SINCE_INPUT, &want, &[]);
}
