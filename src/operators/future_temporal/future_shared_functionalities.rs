use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::observation_sequence::{
    InfinityIntervalsReturn, ObservationSequence, TimeSeq,
};
use crate::operators::temporal_shared_functions::{build_range, message_selector, with_undated_neighbours};
use crate::progress::time_message::TimeMessage;
use crate::timeunits::TimeInterval;
use std::ops::Range;

pub(crate) fn mem_until(beta_ts: usize, alpha_ts: usize, time_interval: TimeInterval) -> bool {
    return if !time_interval.is_infinite() {
        alpha_ts + time_interval.get_start() <= beta_ts
            && alpha_ts + time_interval.get_raw_end() >= beta_ts
    } else {
        alpha_ts + time_interval.get_start() <= beta_ts
    };
}

pub(crate) fn eventually_relevant_range_0_b(
    lower: usize,
    upper: usize,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        Literal(a) => Some(a..a + 1),
        InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
        _ => None,
    }
}

pub(crate) fn eventually_relevant_range_a_b(
    lower: usize,
    upper: usize,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        Literal(a) => Some(build_range(a..a + 1, tp)),
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

pub(crate) fn eventually_relevant_range_a_inf(
    lower: usize,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    // [a,∞): every timepoint whose (already resolved) timestamp is >= `lower` is in
    // the window; timepoints with unresolved timestamps are repaired when theirs arrives.
    match obs_seq.associated_lower_bound_ts(lower) {
        Literal(a) => {
            let end = obs_seq.highest_resolved_tp().unwrap_or(a);
            Some(build_range(a..end + 1, tp))
        }
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

/// The selector of an UNTIL sweep over the time message `m` (UNTIL and its
/// aggregation): the time points whose alphas a timestamp of `m` can reach,
/// and under a bounded window those at the time points without a timestamp
/// next to one.
pub(crate) fn until_message_selector(
    m: &TimeMessage,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<Range<usize>> {
    let (lower, upper) = m.future_bounds(&interval);
    message_selector(m, |t| {
        if interval.is_infinite() {
            eventually_relevant_range_a_inf(lower, obs_seq, t)
        } else {
            let relevant_range =
                if interval.get_start() == 0 { eventually_relevant_range_0_b } else { eventually_relevant_range_a_b };
            relevant_range(lower, upper, obs_seq, t).map(|range| with_undated_neighbours(range, t, obs_seq))
        }
    })
}

/// The selector of an EVENTUALLY sweep over the time message `m` (EVENTUALLY
/// and its aggregation): the time points whose betas a timestamp of `m` can
/// reach, and under a bounded window those at the time points without a
/// timestamp next to one.
pub(crate) fn eventually_message_selector(
    m: &TimeMessage,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<Range<usize>> {
    let (lower, upper) = m.future_bounds(&interval);
    message_selector(m, |t| {
        if interval.is_infinite() {
            eventually_relevant_range_a_inf(lower, obs_seq, t)
        } else {
            let relevant_range =
                if interval.get_start() == 0 { eventually_relevant_range_0_b } else { eventually_relevant_range_a_b };
            relevant_range(lower, upper, obs_seq, t).map(|range| with_undated_neighbours(range, t, obs_seq))
        }
    })
}

pub(crate) fn eventually_relevant_range_0_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    _tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(
        ts + interval.get_start(),
        ts + interval.get_raw_end(),
        Future,
    ) {
        Literal(a) => Some(a..a + 1),
        InfinityIntervalsReturn::Interval(a, b) => Some(a..b + 1),
        _ => None,
    }
}

pub(crate) fn eventually_relevant_range_a_b_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    match obs_seq.associated_interval_ts_exact(
        ts + interval.get_start(),
        ts + interval.get_raw_end(),
        Future,
    ) {
        Literal(a) => Some(build_range(a..a + 1, tp)),
        InfinityIntervalsReturn::Interval(a, b) => Some(build_range(a..b + 1, tp)),
        _ => Some(tp..tp),
    }
}

pub(crate) fn eventually_relevant_range_a_inf_special(
    ts: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    tp: usize,
) -> Option<Range<usize>> {
    // Interval-carrying twin of eventually_relevant_range_a_inf for the merged
    // connectives' RelevantRangeFunction signature (covers [0,*) too). The
    // bounded *_special variants must NOT be used for infinite intervals:
    // get_raw_end() maps INFINITY to 0, inverting the queried window
    // [ts + a, ts + 0] so the fallback returned the empty tp..tp range and
    // out-of-order time repair never fired.
    eventually_relevant_range_a_inf(ts + interval.get_start(), obs_seq, tp)
}

/// `safe_cut_off` with the exact-carrier lookup relaxed to a SUCCESSOR lookup.
///
/// Both compute the release boundary for a probe `tp`: the lowest position
/// whose window is NOT closed by `tp`. `safe_cut_off` asks for a time-point
/// carrying EXACTLY `ts(tp) - b` and forfeits the whole region when none does,
/// which happens whenever the window edge falls between two observed
/// timestamps -- measured on t11_rand at 1015 (SUM EVENTUALLY [2,6]) and 461
/// (neg-UNTIL [0,4]) skips per run at one worker, 3367 and 1942 at four, and
/// ZERO on the dense fixtures. That is pure conservatism: every position whose
/// timestamp is strictly below the edge is decidable regardless of whether the
/// edge itself is carried.
///
/// `associated_lower_bound_ts(cut_off)` answers it directly -- the smallest
/// RESOLVED tp with `ts >= cut_off` -- and positions below it have
/// `ts(p) + b < ts(tp)`, so their window closes strictly below the probe. The
/// past family already uses this query for the same purpose
/// (past_operators.rs:3193).
///
/// SEPARATE from `safe_cut_off` on purpose: that function also drives GC
/// bounds, where `None` means "clean nothing" and handing back a bound instead
/// would drop state earlier -- the direction that has historically produced
/// missing verdicts. Only the release/promise pair calls this, and it calls it
/// on BOTH sides, so the identity that makes the floor sound is preserved.
pub(crate) fn safe_cut_off_succ(
    tp: usize,
    upper_bound: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    if let Some(exact) = safe_cut_off(tp, upper_bound, obs_seq) {
        return Some(exact);
    }
    let Literal(current_ts) = obs_seq.associated_interval_tp(tp) else {
        return None;
    };
    if upper_bound > current_ts {
        return None;
    }
    let cut_off = current_ts - upper_bound;
    match obs_seq.associated_lower_bound_ts(cut_off) {
        Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
            Some(a.min(tp))
        }
        _ => None,
    }
}

/// The release boundary of a settled stretch `[lo, hi]`: `safe_cut_off_succ`
/// probed at `hi + 1` when that time-point has a timestamp, and at `hi`
/// otherwise.
///
/// Probing at `hi` waits for the stretch's own top: a position `p` is released
/// once `ts(p) + b < ts(hi)`. But `hi + 1` is the first time-point above the
/// stretch and timestamps never decrease, so once its timestamp is known (a
/// fact line carried it), every time-point outside the stretch has a
/// timestamp of at least `ts(hi + 1)`. A position whose window ends
/// strictly below `ts(hi + 1)` then has its whole window inside `[p, hi]`,
/// which is settled, so it is final although `hi + 1` itself is still live.
/// This is the rule of the limit: closing a window needs the next
/// time-point's timestamp, not its completion. It removes the lag of one
/// claim on negated future windows.
///
/// The bound stays clamped at `hi + 1`, so nothing at or above the live
/// time-point is released, and it is never below the bound of the `hi` probe.
/// Release side only, like `safe_cut_off_succ`; GC bounds keep `safe_cut_off`.
pub(crate) fn release_cut_off(
    hi: usize,
    upper_bound: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let own = safe_cut_off_succ(hi, upper_bound, obs_seq);
    let Some(next) = hi.checked_add(1) else {
        return own;
    };
    if !matches!(obs_seq.associated_interval_tp(next), Literal(_)) {
        return own;
    }
    match (own, safe_cut_off_succ(next, upper_bound, obs_seq)) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

pub(crate) fn safe_cut_off(
    tp: usize,
    upper_bound: usize,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    // `tp` is a frontier TIMEPOINT: resolve its TIMESTAMP with the tp-indexed
    // query. The old code fed `tp` into the ts-indexed query ("which timepoints
    // have timestamp == tp") and read the returned TIMEPOINT back as a
    // timestamp; under partially resolved timestamp ties (tuple-granular
    // out-of-order delivery) the chained lookup produced a cleanup frontier far
    // beyond the true input frontier, and the future clean_up paths then
    // destroyed live parked betas and alpha-run evidence — deterministic
    // missing UNTIL verdicts (data/OpenBugs fail1..fail4 delay repros).
    if let Literal(current_ts) = obs_seq.associated_interval_tp(tp) {
        if upper_bound > current_ts {
            // DATED but the window reaches below timestamp 0: nothing at or
            // below `tp` can have a closed window yet, so forfeiting is CORRECT
            // rather than conservative, and no fallback probe can help.
            return None;
        }
        let cut_off = current_ts - upper_bound;
        match obs_seq.associated_interval_ts_exact(cut_off, cut_off, Future) {
            // First timepoint carrying the cut timestamp; clamp to the true
            // frontier so the tp-keyed drops (runs / parked entries below
            // frontier_tp) can never reach into the undelivered suffix even on
            // adversarial timestamp shapes.
            Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a.min(tp)),
            // NO CARRIER for the exact cut timestamp. This is the genuinely
            // conservative branch: the window edge ts(tp)-b falls between two
            // observed timestamps, so an exact-match lookup finds nothing and
            // the whole region is forfeited, even though every position whose
            // timestamp is strictly below the edge is decidable. A SUCCESSOR
            // lookup (first tp with ts >= cut_off) answers it, which is what
            // the past family already does.
            _ => {
                None
            }
        }
    } else {
        // UNDATED probe: the only case a fallback to a lower dated position in
        // the same region could rescue.
        None
    }
}

#[cfg(test)]
mod safe_cut_off_tests {
    use super::*;

    fn obs(pairs: &[(usize, usize)]) -> ObservationSequence {
        let mut o = ObservationSequence::init();
        for &(tp, ts) in pairs {
            o.insert(tp, ts);
        }
        o
    }

    // Regression for the 2026-07-15 delay/--step-batch 1 missing-verdict bug
    // (data/OpenBugs fail1..fail4): safe_cut_off fed the frontier TIMEPOINT to
    // the ts-indexed query and read the returned TIMEPOINT back as a
    // timestamp; under partially resolved timestamp ties the cleanup frontier
    // landed beyond the true input frontier and clean_up destroyed live state.

    // FAIL1 shape (t3_ties, ts = tp/2, window [1,7]): ts=7 tie class {14,15}
    // half resolved. Old code chained ts-query(7) -> tp14 -> "current_ts"=14
    // -> Some(14), wiping state to tp13 while the true frontier was 8. Fixed
    // code resolves ts(7)=3 and the upper_bound > current_ts guard defers.
    #[test]
    fn half_resolved_tie_class_defers_cleanup() {
        let mut o = obs(&[
            (0, 0), (1, 0), (2, 1), (3, 1), (4, 2), (6, 3), (7, 3), (8, 4),
            (14, 7), // ts(15)=7 not yet delivered: tie class half resolved
        ]);
        assert_eq!(safe_cut_off(7, 7, &mut o), None);
    }

    // Frontier timepoint whose timestamp is unresolved: defer, never guess.
    #[test]
    fn unresolved_frontier_ts_defers_cleanup() {
        let mut o = obs(&[(0, 0), (1, 1), (2, 2)]);
        assert_eq!(safe_cut_off(10, 1, &mut o), None);
    }

    // In-order steady state: the frontier equals the designed value (first tp
    // whose ts == ts(frontier) - upper_bound), pinning that the domain fix
    // changes nothing on fully resolved ts==tp prefixes (the in-order suites).
    #[test]
    fn steady_state_frontier_unchanged() {
        let pairs: Vec<(usize, usize)> = (0..=20).map(|i| (i, i)).collect();
        let mut o = obs(&pairs);
        assert_eq!(safe_cut_off(10, 7, &mut o), Some(3));
    }

    // FAIL2 shape ([1,*) => upper_bound 0, q0/min2): old code returned
    // Some(15) while the true frontier was 5. The fixed frontier can never
    // exceed the queried frontier timepoint.
    #[test]
    fn infinite_window_frontier_capped_by_true_frontier() {
        let mut o = obs(&[(2, 2), (4, 3), (7, 4), (13, 6), (15, 7)]);
        let res = safe_cut_off(4, 0, &mut o);
        assert!(res.unwrap_or(0) <= 4, "frontier {res:?} beyond queried frontier tp 4");
    }

    // R1 emission legality (t3_ties, ts = tp/2, window [1,7]): once the ts=7
    // tie class is fully resolved at tp=14, the capability bound is the first
    // carrier of ts 0 — timepoint 0 — so the late verdicts at tps 6..13 emit
    // at/above the capability instead of panicking delayed().
    #[test]
    fn full_resolution_bound_is_first_cut_carrier() {
        let pairs: Vec<(usize, usize)> = (0..=15).map(|i| (i, i / 2)).collect();
        let mut o = obs(&pairs);
        assert_eq!(safe_cut_off(14, 7, &mut o), Some(0));
    }

    // release_cut_off: a dated time-point right above the region releases
    // every position whose window ends strictly below its timestamp.
    #[test]
    fn dated_next_time_point_releases_the_region() {
        let mut o = obs(&[(0, 0), (1, 10), (2, 20), (3, 30), (4, 50)]);
        // The top alone (ts 30) releases below the first ts >= 15: tps 0, 1.
        assert_eq!(safe_cut_off_succ(3, 15, &mut o), Some(2));
        // ts(4) = 50: every window of tps 0..3 ends at 45 or earlier.
        assert_eq!(release_cut_off(3, 15, &mut o), Some(4));
    }

    #[test]
    fn undated_next_time_point_keeps_the_own_bound() {
        let mut o = obs(&[(0, 0), (1, 10), (2, 20), (3, 30)]);
        assert_eq!(release_cut_off(3, 15, &mut o), safe_cut_off_succ(3, 15, &mut o));
        assert_eq!(release_cut_off(3, 15, &mut o), Some(2));
    }

    // A window that ends exactly at the next timestamp can still receive a
    // fact at that time-point: it stays unreleased.
    #[test]
    fn window_ending_at_the_next_timestamp_stays_open() {
        let mut o = obs(&[(0, 0), (1, 10), (2, 25)]);
        assert_eq!(safe_cut_off_succ(1, 15, &mut o), None);
        assert_eq!(release_cut_off(1, 15, &mut o), Some(1));
    }

    #[test]
    fn release_never_reaches_the_live_time_point() {
        let mut o = obs(&[(0, 0), (1, 1000)]);
        assert_eq!(release_cut_off(0, 10, &mut o), Some(1));
    }
}
