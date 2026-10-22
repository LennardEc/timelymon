//! UNTIL with an unbounded window, through the binary: every verdict comes
//! before the `SETTLED` line that covers its time point. On this input the
//! beta at 88 once parked, a due visit converted it, and its verdict came at
//! the end of the input, after that line, until a verdict a visit converts
//! went out in the activation of the visit. Now the beta's own insert (line
//! 69) gives the verdict, and no visit converts a parked beta here: the
//! conversion path is pinned below the operator (`future_operators`'
//! `a_due_pass_hands_out_the_verdicts_its_visits_convert`).
//!
//! The input is verify's one-worker cell ooo-epoch/with-facts/watermark on
//! t11_rand (the facts shuffled, each with its timestamp, and one watermark at
//! the end), cut down to the facts and time points it needs, with the
//! timestamps of the time points without a fact on lines of their own. It
//! keeps the timestamp contract. VeriMon gives (7,8) at 23 and 24 and (3,4) at
//! 87 and 140. Every verdict must come once, before the `SETTLED` line that
//! covers its time point, line by line (`-S 1 --progress`) and in one step
//! (`-S 1000`).

mod common;

use common::check_stepped;

/// The alpha (3,4) at 87 (line 23) and the beta at 88 (line 69) come before
/// the timestamp of 86 (line 135), and the watermark that settles everything
/// comes last (line 164).
const INPUT: &str = "tp=143, ts=374
tp=136, ts=356
A, tp=132, ts=352, x0=3, x1=4
tp=111, ts=266
tp=139, ts=365
tp=162, ts=403
tp=85, ts=234
tp=42, ts=150
A, tp=25, ts=78, x0=7, x1=8
tp=5, ts=56
A, tp=128, ts=294, x0=7, x1=8
tp=33, ts=92
tp=90, ts=236
tp=35, ts=98
tp=16, ts=68
tp=28, ts=83
B, tp=123, ts=290, x0=3, x1=4
tp=73, ts=213
tp=1, ts=53
tp=116, ts=275
tp=69, ts=196
tp=135, ts=356
B, tp=87, ts=234, x0=3, x1=4
A, tp=127, ts=293, x0=7, x1=8
tp=89, ts=236
B, tp=76, ts=220, x0=7, x1=8
tp=64, ts=185
B, tp=150, ts=383, x0=7, x1=8
tp=157, ts=393
tp=53, ts=170
tp=102, ts=257
tp=56, ts=174
A, tp=58, ts=178, x0=7, x1=8
tp=65, ts=189
A, tp=21, ts=71, x0=7, x1=8
tp=95, ts=241
A, tp=32, ts=90, x0=7, x1=8
tp=149, ts=379
tp=57, ts=178
B, tp=14, ts=65, x0=3, x1=4
tp=13, ts=65
A, tp=141, ts=370, x0=3, x1=4
tp=45, ts=154
A, tp=50, ts=162, x0=7, x1=8
tp=7, ts=60
tp=9, ts=62
tp=54, ts=172
tp=105, ts=259
B, tp=23, ts=73, x0=7, x1=8
tp=131, ts=350
tp=82, ts=227
tp=18, ts=69
A, tp=74, ts=215, x0=7, x1=8
tp=94, ts=239
tp=30, ts=86
tp=39, ts=148
tp=137, ts=360
A, tp=121, ts=285, x0=7, x1=8
tp=104, ts=259
A, tp=36, ts=99, x0=3, x1=4
tp=120, ts=283
tp=133, ts=352
tp=68, ts=195
tp=75, ts=216
A, tp=158, ts=397, x0=7, x1=8
tp=10, ts=62
A, tp=148, ts=375, x0=3, x1=4
tp=124, ts=290
A, tp=88, ts=235, x0=3, x1=4
tp=152, ts=383
A, tp=156, ts=391, x0=7, x1=8
tp=142, ts=372
tp=0, ts=49
tp=138, ts=361
tp=47, ts=158
B, tp=129, ts=295, x0=3, x1=4
tp=38, ts=147
tp=125, ts=291
tp=51, ts=166
B, tp=27, ts=81, x0=7, x1=8
tp=59, ts=178
A, tp=109, ts=265, x0=7, x1=8
A, tp=107, ts=261, x0=7, x1=8
tp=52, ts=168
tp=83, ts=228
tp=43, ts=150
A, tp=11, ts=62, x0=3, x1=4
tp=153, ts=384
A, tp=101, ts=253, x0=7, x1=8
tp=66, ts=189
B, tp=63, ts=184, x0=3, x1=4
tp=71, ts=200
A, tp=119, ts=279, x0=7, x1=8
tp=144, ts=374
A, tp=79, ts=222, x0=7, x1=8
A, tp=67, ts=191, x0=3, x1=4
tp=22, ts=72
tp=48, ts=158
A, tp=19, ts=70, x0=7, x1=8
tp=115, ts=273
A, tp=146, ts=374, x0=7, x1=8
tp=41, ts=150
tp=145, ts=374
tp=134, ts=354
tp=60, ts=178
tp=103, ts=259
tp=118, ts=277
A, tp=46, ts=158, x0=7, x1=8
tp=29, ts=84
tp=81, ts=227
tp=12, ts=64
tp=160, ts=399
tp=151, ts=383
A, tp=159, ts=398, x0=3, x1=4
tp=91, ts=236
A, tp=113, ts=271, x0=7, x1=8
tp=98, ts=243
tp=154, ts=388
tp=15, ts=66
B, tp=24, ts=77, x0=7, x1=8
tp=84, ts=230
A, tp=108, ts=265, x0=7, x1=8
tp=77, ts=221
tp=55, ts=174
A, tp=80, ts=223, x0=3, x1=4
tp=70, ts=196
tp=126, ts=292
tp=78, ts=222
tp=6, ts=60
tp=3, ts=54
tp=155, ts=389
tp=72, ts=202
B, tp=140, ts=369, x0=3, x1=4
tp=114, ts=271
tp=86, ts=234
tp=99, ts=247
tp=122, ts=289
tp=26, ts=80
tp=31, ts=86
A, tp=147, ts=374, x0=7, x1=8
tp=62, ts=184
A, tp=130, ts=297, x0=7, x1=8
tp=93, ts=238
A, tp=117, ts=276, x0=3, x1=4
tp=161, ts=399
tp=49, ts=160
tp=112, ts=270
tp=106, ts=260
A, tp=8, ts=60, x0=7, x1=8
tp=92, ts=238
tp=17, ts=68
tp=40, ts=150
A, tp=37, ts=147, x0=3, x1=4
tp=20, ts=71
tp=61, ts=180
tp=110, ts=266
A, tp=44, ts=152, x0=7, x1=8
tp=100, ts=251
tp=97, ts=243
tp=2, ts=53
A, tp=96, ts=243, x0=7, x1=8
A, tp=34, ts=96, x0=7, x1=8
tp=4, ts=54
>WATERMARK 163<
";

/// The verdict (3,4) at 87 comes no later than the step of the watermark
/// that settles everything (line 164), and before the `SETTLED` line
/// covering 87.
#[test]
fn every_verdict_comes_before_its_settled_line() {
    let want = [(23, "(7,8)"), (24, "(7,8)"), (87, "(3,4)"), (140, "(3,4)")];
    check_stepped("B(x,y) UNTIL [1,*) A(x,y)", INPUT, &want, &[(87, "(3,4)", 164)]);
}
