use std::cmp::{min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAB};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_a, negated_beta_a};
use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
use crate::operators::data_structures::runs::parked::{one_by_one, Probe, StretchBound};
use crate::operators::data_structures::runs::rules::{NotUntil, Until};
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;

pub fn insert_alpha_variant_a_b(betas: &mut NegativeBetaAlphaSequenceAB, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

/// Every beta parks (`negated_beta_a`).
impl SubscriberKey for NegativeBetaAlphaSequenceAB {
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
    betas: &mut NegativeBetaAlphaSequenceAB,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        // The scan reads the parked betas up to `cut.scan_end()` (the parked
        // list ascends by tp). Evidence below the record only (see
        // compute_beta_neg_0): the beta's own position may still be live, a
        // live stretch below it bounds the run.
        let placed = beta.parked.within(0, cut.scan_end()).map_or_else(Vec::new, |members| {
            beta.parked.release(
                members,
                one_by_one(|tp, bound: &mut StretchBound| {
                    let low = cut.settled_down_from(tp);
                    if low >= tp {
                        return Probe::Waiting;
                    }
                    let Some(intervals) = betas.satisfactions.future_from_to(tp) else {
                        return Probe::Waiting;
                    };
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

        // The placed betas leave the list first and go in DESCENDING: this
        // variant deliberately unparks nearest-first (matching the merge-loop
        // .rev() convention); inserting a run never reads beta.parked.
        for (_, sat) in placed.into_iter().rev() {
            result.push((tuple.clone(), insert_run::<_, Until>(&mut beta.satisfactions, sat)));
        }

        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions.iter().enumerate() {
            let lower = min(b.prev_tp, b.lowest_out);
            if lower > cut.scan_end() {
                break;
            }
            let low = cut.settled_down_from(lower);
            if low >= lower {
                continue;
            }
            let Some(intervals) = betas.satisfactions.future_from_to(lower) else {
                continue;
            };
            if let Some((new_low, new_high)) = time_update_neg(
                b.prev_tp,
                b.current_tp,
                intervals.clamp_lower(low),
                betas.interval,
                obs_seq,
                compute_sats,
            ) {
                updates.push(Pending::both(index, new_low, new_high));
            }
        }

        let res = fold_extend::<_, NotUntil>(&mut beta.satisfactions, &updates).emitted;
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
    }
    result
}

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let lower = up_ts.saturating_sub(interval.get_raw_end());
    let upper = low_ts.saturating_sub(interval.get_start());
    let valid = (lower < upper) || (up_ts == low_ts && up_ts >= interval.get_start());
    if !valid {
        return None;
    }

    let tmp_res = match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        InfinityIntervalsReturn::Literal(b) => Some((b, b)),
        InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
        _ => None,
    };

    let (new_low, new_high) = tmp_res?;
    let (low, up) = match intervals {
        AntiIntervals::Literal(l) => (l, l),
        AntiIntervals::Interval(l, u) => (l, u),
        _ => return None,
    };

    let lower = new_low.max(low);
    let upper = new_high.min(up);

    (lower <= upper).then_some((lower, upper))
}

pub fn clean_up_a_b(
    beta_alpha: &mut NegativeBetaAlphaSequenceAB,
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
