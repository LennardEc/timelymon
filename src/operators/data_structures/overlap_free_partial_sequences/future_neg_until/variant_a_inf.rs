use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_a, insert_beta_neg_a, update_loop_neg_a};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::insert_into_satisfactions_a;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_inf(betas: &mut NegativeBetaAlphaSequenceAInf, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_a_inf(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    insert_beta_neg_a(&mut betas.subscribers, tuple, tp, stats)
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    cut: &crate::types::SettledCut,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            // Evidence below the record only (see compute_beta_neg_0).
            let low = cut.settled_down_from(b.tp);
            if low >= b.tp {
                continue;
            }
            if let Some(intervals) = betas.satisfactions.future_from_to(b.tp) {
                if let Some((new_low, new_up)) =
                    compute_sats(obs_seq, betas.interval, b.tp, intervals.clamp_lower(low))
                {
                    remove.push((index, new_low, new_up))
                }
            }
        }

        // Single-pass drain: `remove` holds strictly ascending parked
        // indices, so one retain pass extracts the matched entries
        // (FutureSeqA is Copy) and compacts the vec in O(n) — same removed
        // set, same survivor order, same ascending emission order as the old
        // remove(index - offset) loop. insert_into_satisfactions_a only
        // touches beta.satisfactions, never beta.parked, so extracting first
        // is behaviorally identical to the old interleaving.
        let mut extracted = Vec::with_capacity(remove.len());
        let mut hit = 0;
        let mut pos = 0;
        beta.parked.retain(|p| {
            let matched = hit < remove.len() && remove[hit].0 == pos;
            if matched {
                hit += 1;
                extracted.push(*p);
            }
            pos += 1;
            !matched
        });
        for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted) {
            let sat = FutureSatA {
                prev_tp: seq.tp,
                current_tp: seq.tp,
                seq: seq.seq,
                lowest_out: new_low,
                highest_out: new_high,
            };

            result.push((tuple.clone(), insert_into_satisfactions_a(beta, sat)));
        }

        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions.iter().enumerate() {
            let lower = if b.prev_tp < b.lowest_out {
                b.prev_tp
            } else {
                b.lowest_out
            };
            if lower > cut.ceiling() {
                break;
            }
            let low = cut.settled_down_from(lower);
            if low < lower {
                if let Some(intervals) = betas.satisfactions.future_from_to(lower) {
                    if let Some((new_low, new_high)) = time_update_neg(
                        b.prev_tp,
                        b.current_tp,
                        intervals.clamp_lower(low),
                        betas.interval,
                        obs_seq,
                        compute_sats,
                    ) {
                        updates.push((index, new_low, new_high));
                    }
                }
            }
        }

        // process updates
        let res = update_loop_neg_a(beta, updates);
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
        let (new_min, new_max, new_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        stats.update_range_general(
            old_min as f64,
            old_max as f64,
            new_min as f64,
            new_max as f64,
            old_len,
            new_len,
        );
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
                    // handing an inverted pair to insert_into_satisfactions_a /
                    // update_loop_neg_a, and keep the parked beta retriable.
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
    stats: &mut RangeStats,
) -> CleanUp {
    clean_up_neg_future_a(
        &mut beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        frontier_tp,
        dead_below,
        stats,
    )
}
