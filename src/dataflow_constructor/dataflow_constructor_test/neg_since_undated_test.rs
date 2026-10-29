//! The plain negated SINCE on traces where some time points carry no
//! timestamp: a bounded window's verdict at such a time point holds only if
//! it holds for every timestamp the time point can still have, which the
//! next time point with one bounds, and that timestamp can come after the
//! time input has passed the time point. Every verdict goes out under a
//! capability that covers its time point (`run` asserts it of every batch),
//! and the clean-up never reads a timestamp a time point does not have.
#[cfg(test)]
mod tests {
    use super::super::neg_since_harness::{run, trace, Feed, Round, Verdicts, XorShift};

    /// C(1) at 0 (timestamp 0), time point 1 without a timestamp, 2 at
    /// timestamp 1 and 3 at timestamp 2: `(NOT A) SINCE [0,3] C` holds for 1
    /// at 0 to 3, and at 1 for every timestamp 1 can have, which 2's bounds.
    /// The verdict at 1 goes out once 2's timestamp has come, under a
    /// capability that covers 1, in order and with the time points settled
    /// one by one in another order, at one worker and at two. The operator
    /// had given 1 up with the time input, and the verdict at 1 went out
    /// relabelled to 2.
    #[test]
    fn a_verdict_at_a_time_point_without_a_timestamp_goes_out_under_a_capability_that_covers_it() {
        let rounds: Vec<Round> = vec![(0, 0, vec!["C(1)".into()]), (1, 1, vec![]), (2, 1, vec![]), (3, 2, vec![])];
        let want: Verdicts = (0..4).map(|tp| ("1".to_string(), tp)).collect();
        for policy in ["(NOT A(x0)) SINCE [0,3] C(x0)", "(NOT A(x0)) SINCE [0,*) C(x0)"] {
            for workers in [1, 2] {
                for feed in [Feed::Undated(0b10), Feed::UndatedElapsed(0b10, 3), Feed::UndatedElapsed(0b10, 5)] {
                    assert_eq!(run(policy, &rounds, workers, feed, false, false), want, "`{policy}`, {workers} worker(s), {feed:?}");
                }
            }
        }
    }

    /// An aggregation over the join of the negated SINCE: B(1,2) at the time
    /// point 1 without a timestamp of the trace above, and CNT of x1 per x0
    /// over `B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0))` gives 1 at 1, in
    /// both plans, in order and settled one by one, at one worker and at
    /// two. The plain plan's join sends that verdict under a stamp wider than
    /// the time point, and the aggregation, which releases a time point at a
    /// notification there, had none at 1 (no time message names it) and
    /// never released it.
    #[test]
    fn an_aggregate_at_a_time_point_without_a_timestamp_is_released() {
        let rounds: Vec<Round> = vec![(0, 0, vec!["C(1)".into()]), (1, 1, vec!["B(1,2)".into()]), (2, 1, vec![]), (3, 2, vec![])];
        let policy = "c <- CNT x1; x0 (B(x0,x1) AND ((NOT A(x0)) SINCE [0,3] C(x0)))";
        let want: Verdicts = [("1,1".to_string(), 1)].into_iter().collect();
        for lazy in [false, true] {
            for workers in [1, 2] {
                for feed in [Feed::Undated(0b10), Feed::UndatedElapsed(0b10, 3), Feed::UndatedElapsed(0b10, 5)] {
                    assert_eq!(run(policy, &rounds, workers, feed, lazy, false), want, "lazy {lazy}, {workers} worker(s), {feed:?}");
                }
            }
        }
    }

    /// The plain negated SINCE alone, windows from 0 and from above it,
    /// bounded and not, on random traces with time points without a
    /// timestamp, in order, settled one by one in a random order, and with
    /// the timestamps delayed: every batch is covered, and two workers give
    /// what one gives.
    #[test]
    fn the_plain_negated_since_covers_every_verdict_at_time_points_without_a_timestamp() {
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
                let mut rng = XorShift(seed.wrapping_mul(0x5851_F42D_4C95_7F2D) | 1);
                let mask = (0..rounds.len()).filter(|_| rng.below(4) == 0).fold(0u64, |m, round| m | 1 << round);
                for feed in [
                    Feed::Undated(mask),
                    Feed::UndatedElapsed(mask, seed * 5),
                    Feed::MissingTimestamps(seed),
                    Feed::MissingTimestampsShuffled(seed, seed * 7),
                ] {
                    let one = run(policy, &rounds, 1, feed, false, false);
                    let two = run(policy, &rounds, 2, feed, false, false);
                    assert_eq!(
                        one,
                        two,
                        "`{policy}`, seed {seed}, {feed:?}: two workers miss {:?}, add {:?}",
                        one.difference(&two).collect::<Vec<_>>(),
                        two.difference(&one).collect::<Vec<_>>()
                    );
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
