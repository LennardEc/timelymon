use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_a, negated_beta_a, negated_record_updates};
use crate::operators::data_structures::runs::fold::{fold_extend, insert_run};
use crate::operators::data_structures::runs::parked::{one_by_one, Probe, StretchBound};
use crate::operators::data_structures::runs::rules::{NotUntil, Until};
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;

/// Every beta parks (`negated_beta_a`).
impl SubscriberKey for NegativeBetaAlphaSequenceAInf {
    type Entry = FutureSatsA;
    type Rules = Until;
    type Shared<'a> = ();

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSatsA>) {
        ((), &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<FutureSatA, StretchBound> {
        negated_beta_a(tp)
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    let mut emptied = false;
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut dropped = false;
        // Evidence below the record only (see compute_beta_neg_0). A beta
        // that can witness nothing leaves first, settled below it or not: no
        // run reaches it when an alpha lies right below it (or it is time
        // point 0 and holds one), and then it could witness only its own
        // position, which lies 0 < a before it; otherwise see
        // `parked_is_dead`. Alphas are never removed, so either stays so.
        let placed = beta.parked.within(0, usize::MAX).map_or_else(Vec::new, |members| {
            beta.parked.release(
                members,
                one_by_one(|tp, bound: &mut StretchBound| {
                    let Some(intervals) = betas.satisfactions.future_from_to(tp) else {
                        dropped = true;
                        return Probe::Dead;
                    };
                    if parked_is_dead(obs_seq, betas.interval, tp, intervals.low()) {
                        dropped = true;
                        return Probe::Dead;
                    }
                    let low = cut.settled_down_from(tp);
                    if low >= tp {
                        return Probe::Waiting;
                    }
                    match compute_sats(obs_seq, betas.interval, tp, intervals.clamp_lower(low)) {
                        Some((new_low, new_up)) => Probe::Placed(FutureSatA {
                            prev_tp: tp,
                            current_tp: tp,
                            seq: bound.at(tp),
                            lowest_out: new_low,
                            highest_out: new_up,
                        }),
                        None => Probe::Waiting,
                    }
                }),
            )
        });

        // The placed betas leave the list first and go in ascending; inserting
        // a run only touches beta.satisfactions, never beta.parked.
        for (_, sat) in placed {
            result.push((tuple.clone(), insert_run::<_, Until>(&mut beta.satisfactions, sat)));
        }

        // The window of a beta ends at the last time point whose timestamp
        // lies a or more below the beta's.
        let updates =
            negated_record_updates(&beta.satisfactions, &mut betas.satisfactions, betas.interval, cut, obs_seq, compute_sats);

        // process updates
        let res = fold_extend::<_, NotUntil>(&mut beta.satisfactions, &updates).emitted;
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }

        // Finished runs leave (see `sat_is_final`): their verdicts went out
        // through the operator's dedup records, which also hold back what a
        // later beta derives again. Kept, an idle key would hold its runs and
        // be visited at every activation for the rest of the stream.
        let runs = beta.satisfactions.len();
        beta.satisfactions.retain(|s| !sat_is_final(obs_seq, &mut betas.satisfactions, betas.interval, s));
        if dropped || beta.satisfactions.len() != runs {
            beta.min_tp = beta.exact_min_tp();
            emptied |= beta.satisfactions.is_empty() && beta.parked.is_empty();
        }
    }
    // A subscriber left with nothing goes, and with the last one the key's
    // slot: the walk no longer visits it.
    if emptied {
        betas.subscribers.retain(|_, s| !s.satisfactions.is_empty() || !s.parked.is_empty());
    }
    result
}

/// Whether the record `sat` is final: neither end can move. Its lowest output
/// is the start of its NOT-alpha run, which a stored alpha (or time point 0)
/// bounds for good, so no stretch below it that settles later extends it
/// down. The position after its highest output lies past its latest beta, or
/// is known to lie less than a before it: timestamps never decrease, so no
/// timestamp that arrives later extends it up.
pub(crate) fn sat_is_final(
    obs_seq: &mut ObservationSequence,
    alphas: &mut AntiPartialSequence,
    interval: TimeInterval,
    sat: &FutureSatA,
) -> bool {
    let lower = sat.prev_tp.min(sat.lowest_out);
    if alphas.future_from_to(lower).is_some_and(|run| run.low() < sat.lowest_out) {
        return false;
    }
    let next = sat.highest_out + 1;
    if next > sat.current_tp {
        return true;
    }
    let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(sat.current_tp) else {
        return false;
    };
    let Some(latest) = beta_ts.checked_sub(interval.get_start()) else {
        return true;
    };
    matches!(obs_seq.associated_interval_tp(next), InfinityIntervalsReturn::Literal(next_ts) if next_ts > latest)
}

/// Whether a parked beta at `beta_tp` can witness nothing, for good. It can
/// witness only the positions from `low`, the start of the NOT-alpha run it
/// closes, up to itself, and only those at least a before its timestamp.
/// After consecutive alphas the run the evidence answers can start above the
/// beta, and then nothing is in reach. Timestamps never decrease, so once
/// ts(low) is known, or bounded from below, past ts(beta_tp) - a, no such
/// position exists (nor when ts(beta_tp) < a). Later input only raises `low`
/// (an alpha arriving late cuts the run) and never changes a known
/// timestamp, so the beta stays dead: dropping it changes no verdict. Kept,
/// every such beta was tried again at every activation (a beta right after
/// an alpha is dead on arrival), which made the operator quadratic in the
/// stream's length.
pub(crate) fn parked_is_dead(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    beta_tp: usize,
    low: usize,
) -> bool {
    if low > beta_tp {
        return true;
    }
    let InfinityIntervalsReturn::Literal(beta_ts) = obs_seq.associated_interval_tp(beta_tp) else {
        return false;
    };
    let Some(latest) = beta_ts.checked_sub(interval.get_start()) else {
        return true;
    };
    match obs_seq.associated_interval_tp(low) {
        // an Interval answer bounds ts(low) from below
        InfinityIntervalsReturn::Literal(low_ts) | InfinityIntervalsReturn::Interval(low_ts, _) => low_ts > latest,
        InfinityIntervalsReturn::Empty => false,
    }
}

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let tmp_res = match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            if beta_ts >= interval.get_start() {
                match obs_seq.associated_upper_bound_ts(beta_ts - interval.get_start()) {
                    InfinityIntervalsReturn::Literal(b)
                    | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                    _ => None,
                }
            } else {
                None
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
            if low_ts >= interval.get_start() {
                match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                    InfinityIntervalsReturn::Literal(b)
                    | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                    _ => None,
                }
            } else {
                None
            }
        }
        _ => None,
    };

    if let Some((new_low, new_high)) = tmp_res {
        match intervals {
            AntiIntervals::Literal(low) => {
                //println!("      1");
                if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                    Some((low, low))
                } else {
                    None
                }
            }
            AntiIntervals::Interval(low, up) => {
                //println!("      2");
                if new_low > up {
                    None
                } else {
                    let lower = if new_low >= low { new_low } else { low };
                    let upper = if new_high > up { up } else { new_high };
                    // Empty intersection (the alpha-free run starts above the
                    // window's upper output bound, lower > upper): reject like
                    // the a_b sibling's `(lower <= upper)` guard instead of
                    // handing an inverted pair to the insert or the fold, and
                    // keep the parked beta retriable.
                    (lower <= upper).then_some((lower, upper))
                }
            }
            _ => None,
        }
    } else {
        None
    }
}

pub fn clean_up_a_inf(
    beta_alpha: &mut NegativeBetaAlphaSequenceAInf,
    frontier_tp: usize,
    dead_below: Option<usize>,
) -> CleanUp {
    clean_up_neg_future_a(
        &mut beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        frontier_tp,
        dead_below,
    )
}

#[cfg(test)]
mod dead_parked_tests {
    use super::*;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{open, view_of};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::settled::SettledView;
    use crate::timeunits::TS;

    fn seq(a: usize) -> NegativeBetaAlphaSequenceAInf {
        NegativeBetaAlphaSequenceAInf {
            satisfactions: AntiPartialSequence::empty(),
            subscribers: HashMap::default(),
            interval: TimeInterval::new(a, TS::INFINITY),
            evidence_low: 0,
        }
    }

    fn parked(s: &NegativeBetaAlphaSequenceAInf) -> usize {
        s.subscribers.values().map(|v| v.parked.len()).sum()
    }

    fn positions(out: Vec<(Valuation, Vec<Range<usize>>)>) -> Vec<usize> {
        out.into_iter().flat_map(|(_, r)| r).flatten().collect()
    }

    /// Timestamps equal to the time points `tps`.
    fn identity(tps: impl IntoIterator<Item = usize>) -> ObservationSequence {
        let mut obs = ObservationSequence::init();
        for tp in tps {
            obs.insert(tp, tp);
        }
        obs
    }

    // (NOT A) UNTIL [2,*) B with A and B at every time point: a beta right
    // after an alpha can witness nothing and must not accumulate (it did: one
    // parked beta per time point, each tried again at every activation).
    #[test]
    fn beta_right_after_alpha_is_dropped() {
        let mut s = seq(2);
        let mut obs = ObservationSequence::init();
        let t = vec![Int(1), Int(1)];
        for tp in 0..200 {
            obs.insert(tp, tp);
            s.insert_alpha(tp, &mut obs);
            assert!(s.insert_beta(&t, tp, &mut obs).is_empty());
            let view = SettledView::scalar(tp + 1);
            assert!(compute_beta(&mut s, &view.cut(tp + 1), &mut obs).is_empty());
            assert_eq!(parked(&s), 0, "a parked beta stays at tp {tp}");
        }
        assert!(s.subscribers.is_empty());
    }

    // The run's first position decides, not the alpha: A at 0 (ts 0), then a
    // position at ts 10, then B at ts 11 with a = 5. The alpha lies 11 before
    // the beta, but every position the beta could witness has ts >= 10 > 6.
    #[test]
    fn gap_after_alpha_still_dead() {
        let mut s = seq(5);
        let mut obs = ObservationSequence::init();
        let t = vec![Int(1), Int(1)];
        obs.insert(0, 0);
        obs.insert(1, 10);
        obs.insert(2, 11);
        s.insert_alpha(0, &mut obs);
        s.insert_beta(&t, 2, &mut obs);
        assert!(compute_beta(&mut s, &SettledView::scalar(3).cut(3), &mut obs).is_empty());
        assert_eq!(parked(&s), 0);
        assert!(s.subscribers.is_empty());
    }

    // A late timestamp: A at 1 (ts 10) and B at 3 (ts 11) with a = 5, and no
    // timestamp at 2 yet. The run starts at 2, whose timestamp lies between
    // 10 and 11, past ts 6 whatever it is: the beta goes while ts(2) is still
    // unknown.
    #[test]
    fn late_timestamp_bounded_past_the_reach_still_dead() {
        let mut s = seq(5);
        let mut obs = ObservationSequence::init();
        obs.insert(0, 0);
        obs.insert(1, 10);
        obs.insert(3, 11);
        s.insert_alpha(1, &mut obs);
        s.insert_beta(&vec![Int(1), Int(1)], 3, &mut obs);
        let late = view_of(&[(2, 2), open(4)]);
        assert!(compute_beta(&mut s, &late.cut(4), &mut obs).is_empty());
        assert_eq!(parked(&s), 0);
        assert!(s.subscribers.is_empty());
    }

    // As above with ts(1) = 3: ts(2) lies between 3 and 11, so position 2
    // may still lie 5 or more before the beta (ts 6 or less). The lower end
    // decides, and the beta waits for ts(2).
    #[test]
    fn late_timestamp_that_can_lie_in_reach_keeps_the_beta() {
        let mut s = seq(5);
        let mut obs = ObservationSequence::init();
        obs.insert(0, 0);
        obs.insert(1, 3);
        obs.insert(3, 11);
        s.insert_alpha(1, &mut obs);
        s.insert_beta(&vec![Int(1), Int(1)], 3, &mut obs);
        let late = view_of(&[(2, 2), open(4)]);
        assert!(compute_beta(&mut s, &late.cut(4), &mut obs).is_empty());
        assert_eq!(parked(&s), 1, "position 2 may still be witnessed");
    }

    // A beta at time point 0 can witness only its own position: it goes
    // although nothing lies below it to settle.
    #[test]
    fn beta_at_zero_is_dropped() {
        let mut s = seq(2);
        let mut obs = identity(0..3);
        s.insert_beta(&vec![Int(1), Int(1)], 0, &mut obs);
        assert!(compute_beta(&mut s, &SettledView::scalar(3).cut(3), &mut obs).is_empty());
        assert!(s.subscribers.is_empty());
    }

    // A beta with a long NOT-alpha run before it is live: it is placed and
    // emits the positions at least a before it, as before.
    #[test]
    fn live_beta_still_emits() {
        let mut s = seq(2);
        let mut obs = identity(0..10);
        s.insert_beta(&vec![Int(1), Int(1)], 9, &mut obs);
        let out = compute_beta(&mut s, &SettledView::scalar(10).cut(10), &mut obs);
        assert_eq!(positions(out), (0..=7).collect::<Vec<_>>());
        assert_eq!(parked(&s), 0);
        // position 8 (ts 8) lies less than 2 before the beta (ts 9), and the
        // run starts at 0: the run is final and the key holds nothing to
        // revisit
        assert!(s.subscribers.is_empty());
    }

    // A run whose next position's timestamp is not known yet stays: that
    // timestamp may still extend it (out-of-order time input).
    #[test]
    fn run_waits_for_unknown_timestamp() {
        let mut s = seq(2);
        let mut obs = identity((0..8).chain([9]));
        s.insert_beta(&vec![Int(1), Int(1)], 9, &mut obs);
        assert_eq!(positions(compute_beta(&mut s, &SettledView::scalar(10).cut(10), &mut obs)), (0..=7).collect::<Vec<_>>());
        let runs: usize = s.subscribers.values().map(|v| v.satisfactions.len()).sum();
        assert!(runs + parked(&s) > 0, "the beta must wait for ts(8)");
    }

    // A run placed above a live stretch reaches down once the stretch
    // settles: it stays until its lowest output is the start of its NOT-alpha
    // run, then goes.
    #[test]
    fn run_waits_for_the_stretch_below_it() {
        let mut s = seq(2);
        let mut obs = identity(0..10);
        s.insert_beta(&vec![Int(1), Int(1)], 9, &mut obs);
        let live_below = view_of(&[(2, 2), open(10)]);
        assert_eq!(positions(compute_beta(&mut s, &live_below.cut(10), &mut obs)), (3..=7).collect::<Vec<_>>());
        assert_eq!(s.subscribers.values().map(|v| v.satisfactions.len()).sum::<usize>(), 1, "the run reaches down later");
        assert_eq!(positions(compute_beta(&mut s, &SettledView::scalar(10).cut(10), &mut obs)), (0..=2).collect::<Vec<_>>());
        assert!(s.subscribers.is_empty());
    }
}
