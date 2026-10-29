//! The plain negated SINCE on traces where some time points get their
//! timestamps late: their facts come in place, their timestamps after the
//! time points above them have been delivered, and settled where the feed
//! settles time point by time point (`LateTimestampsElapsed`; the other late
//! feeds hold the time input at the first late time point until the late
//! timestamps come). Meanwhile a bounded window's verdict
//! at such a time point holds only if it holds for every timestamp the time
//! point can still have, which the next time point with one bounds. Every
//! verdict goes out under a capability that covers its time point (`run`
//! asserts it of every batch), and once every timestamp has come the
//! verdicts are those of the trace in order.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{run, trace, Feed, Late, Round, Verdicts, XorShift};

    /// C(1) at 0 (timestamp 0), time point 1 whose timestamp (1) comes last,
    /// 2 at timestamp 1 and 3 at timestamp 2: `(NOT A) SINCE [0,3] C` holds
    /// for 1 at 0 to 3, and at 1 for every timestamp 1 can have, which 2's
    /// bounds. The verdict at 1 goes out under a capability that covers 1,
    /// in order and with the time points settled one by one in another
    /// order, at one worker and at two.
    #[test]
    fn a_verdict_at_a_time_point_whose_timestamp_comes_late_goes_out_under_a_capability_that_covers_it() {
        let rounds: Vec<Round> = vec![(0, 0, vec!["C(1)".into()]), (1, 1, vec![]), (2, 1, vec![]), (3, 2, vec![])];
        let want: Verdicts = (0..4).map(|tp| ("1".to_string(), tp)).collect();
        let late = Late::Mask(0b10);
        for policy in ["(NOT A(x0)) SINCE [0,3] C(x0)", "(NOT A(x0)) SINCE [0,*) C(x0)"] {
            for workers in [1, 2] {
                for feed in [Feed::LateTimestamps(late), Feed::LateTimestampsElapsed(late, 3), Feed::LateTimestampsElapsed(late, 5)] {
                    assert_eq!(run(policy, &rounds, workers, feed, false, false), want, "`{policy}`, {workers} worker(s), {feed:?}");
                }
            }
        }
    }

    /// An aggregation over the join of the negated SINCE: B(1,2) at the time
    /// point 1 of the trace above, whose timestamp comes last, and CNT of x1
    /// per x0 over `B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0))` gives 1 at
    /// 1, in both plans, in order and settled one by one, at one worker and
    /// at two.
    #[test]
    fn an_aggregate_at_a_time_point_whose_timestamp_comes_late_is_released() {
        let rounds: Vec<Round> = vec![(0, 0, vec!["C(1)".into()]), (1, 1, vec!["B(1,2)".into()]), (2, 1, vec![]), (3, 2, vec![])];
        let policy = "c <- CNT x1; x0 (B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0)))";
        let want: Verdicts = [("1,1".to_string(), 1)].into_iter().collect();
        let late = Late::Mask(0b10);
        for lazy in [false, true] {
            for workers in [1, 2] {
                for feed in [Feed::LateTimestamps(late), Feed::LateTimestampsElapsed(late, 3), Feed::LateTimestampsElapsed(late, 5)] {
                    assert_eq!(run(policy, &rounds, workers, feed, lazy, false), want, "lazy {lazy}, {workers} worker(s), {feed:?}");
                }
            }
        }
    }

    /// The plain negated SINCE alone, windows from 0 and from above it,
    /// bounded and not, on random traces whose time points get their
    /// timestamps late, in order, settled one by one in a random order, and
    /// with the time points delayed: every batch is covered, and one worker
    /// and two give what the trace gives in order.
    #[test]
    fn the_plain_negated_since_keeps_every_verdict_when_timestamps_come_late() {
        let policies = [
            "(NOT A(x0)) SINCE [0,3] C(x0)",
            "(NOT A(x0)) SINCE [0,0] C(x0)",
            "(NOT A(x0)) SINCE [2,5] C(x0)",
            "(NOT A(x0)) SINCE [1,4] C(x0)",
            "(NOT A(x0)) SINCE [0,*) C(x0)",
            "(NOT A(x0)) SINCE [2,*) C(x0)",
            "(NOT A(x0)) SINCE [0,4] C2(x0,x1)",
            "(NOT A2(x0,x1)) SINCE [1,3] C2(x0,x1)",
        ];
        for policy in policies {
            for seed in 1..=6u64 {
                let rounds = trace(seed, false);
                let reference = run(policy, &rounds, 1, Feed::Together, false, false);
                let mut rng = XorShift(seed.wrapping_mul(0x5851_F42D_4C95_7F2D) | 1);
                let mask = Late::Mask((0..rounds.len()).filter(|_| rng.below(4) == 0).fold(0u64, |m, round| m | 1 << round));
                for feed in [
                    Feed::LateTimestamps(mask),
                    Feed::LateTimestampsElapsed(mask, seed * 5),
                    Feed::LateTimestamps(Late::Drawn(seed)),
                    Feed::LateTimestampsShuffled(Late::Drawn(seed), seed * 7),
                ] {
                    for workers in [1, 2] {
                        let got = run(policy, &rounds, workers, feed, false, false);
                        assert_eq!(
                            reference,
                            got,
                            "`{policy}`, seed {seed}, {feed:?}, {workers} worker(s): misses {:?}, adds {:?}",
                            reference.difference(&got).collect::<Vec<_>>(),
                            got.difference(&reference).collect::<Vec<_>>()
                        );
                    }
                }
            }
        }
    }

    /// C(1) at 0 and no alpha over the time points 0 to 4, timestamp = time
    /// point. Every fact comes first, so the alphas are settled while the
    /// timestamp of one time point trails the others, as a time message on
    /// another worker can. The beta at 0 starts its run at the lowest time
    /// point whose timestamp lies in the window; with the trailing one right
    /// below that, it must wait for it, since the run's start is never
    /// lowered: `[2,*)` lost 2 when 2's timestamp trailed, `[1,3]` and
    /// `[1,5]` lost 1 when 1's did, and so did the recursive forms.
    #[test]
    fn a_run_starts_at_a_time_point_whose_timestamp_trails_the_alphas() {
        let rounds: Vec<Round> = vec![(0, 0, vec!["C(1)".into()]), (1, 1, vec![]), (2, 2, vec![]), (3, 3, vec![]), (4, 4, vec![])];
        let cases: [(&str, &[usize]); 6] = [
            ("(NOT A(x0)) SINCE [2,*) C(x0)", &[2, 3, 4]),
            ("(NOT A(x0)) SINCE [2,5] C(x0)", &[2, 3, 4]),
            ("(NOT A(x0)) SINCE [1,3] C(x0)", &[1, 2, 3]),
            ("(NOT A(x0)) SINCE [1,5] C(x0)", &[1, 2, 3, 4]),
            ("LETPAST rec(x0) = ((C(x0)) OR ((NOT A(x0)) SINCE [1,5] rec(x0))) IN rec(x0)", &[0, 1, 2, 3, 4]),
            ("LETPAST rec(x0) = ((C(x0)) OR ((NOT A(x0)) SINCE [1,*) rec(x0))) IN rec(x0)", &[0, 1, 2, 3, 4]),
        ];
        for (policy, tps) in cases {
            let want: Verdicts = tps.iter().map(|&tp| ("1".to_string(), tp)).collect();
            for late in 1..=3 {
                for workers in [1, 2] {
                    let got = run(policy, &rounds, workers, Feed::TimeTrails(late), false, false);
                    assert_eq!(got, want, "`{policy}`, {workers} worker(s), timestamp of {late} last");
                }
            }
        }
    }
}
