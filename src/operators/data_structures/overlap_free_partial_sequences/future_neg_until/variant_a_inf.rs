use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAInf};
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
    for (tuple, beta) in betas.subscribers.iter_mut() {
        // Evidence below the record only (see compute_beta_neg_0).
        let placed = beta.parked.within(0, usize::MAX).map_or_else(Vec::new, |members| {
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

        // The placed betas leave the list first and go in ascending; inserting
        // a run only touches beta.satisfactions, never beta.parked.
        for (_, sat) in placed {
            result.push((tuple.clone(), insert_run::<_, Until>(&mut beta.satisfactions, sat)));
        }

        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions.iter().enumerate() {
            let lower = if b.prev_tp < b.lowest_out {
                b.prev_tp
            } else {
                b.lowest_out
            };
            if lower > cut.scan_end() {
                break;
            }
            // Below: the record reaches down as the stretch below it settles.
            let low = cut.settled_down_from(lower);
            let down = if low < lower {
                betas.satisfactions.future_from_to(lower).and_then(|intervals| {
                    time_update_neg(b.prev_tp, b.current_tp, intervals.clamp_lower(low), betas.interval, obs_seq, compute_sats)
                })
            } else {
                None
            };
            // Above: the window of the record's last beta ends at the last
            // time point whose timestamp lies a or more below the beta's. While
            // the beta's timestamp, or the next time point's after that end,
            // is unknown, the window is read to end as early as they allow;
            // it reaches up as they arrive.
            let up = betas
                .satisfactions
                .future_from_to(b.current_tp)
                .and_then(|intervals| {
                    let low = cut.settled_down_from(b.current_tp);
                    compute_sats(obs_seq, betas.interval, b.current_tp, intervals.clamp_lower(low))
                })
                .map(|(_, high)| high)
                .filter(|&high| high > b.highest_out);
            match (down, up) {
                (Some((new_low, new_high)), up) => {
                    updates.push(Pending::both(index, new_low, up.map_or(new_high, |up| up.max(new_high))))
                }
                (None, Some(high)) => updates.push(Pending::both(index, b.lowest_out, high)),
                (None, None) => {}
            }
        }

        // process updates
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
