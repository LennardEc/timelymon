use std::cmp::{min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAB};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_a, insert_beta_neg_a, insert_into_satisfactions_a, update_loop_neg_a};
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_b(betas: &mut NegativeBetaAlphaSequenceAB, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_a_b(
    betas: &mut NegativeBetaAlphaSequenceAB,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    insert_beta_neg_a(&mut betas.subscribers, tuple, tp, stats)
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAB,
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
            // Evidence below the record only (see compute_beta_neg_0): the
            // beta's own position may still be live, a live island below it
            // bounds the run.
            if b.tp > cut.ceiling() {
                break;
            }
            let low = cut.settled_down_from(b.tp);
            if low >= b.tp {
                continue;
            }
            let Some(intervals) = betas.satisfactions.future_from_to(b.tp) else {
                continue;
            };
            if let Some((new_low, new_up)) =
                compute_sats(obs_seq, betas.interval, b.tp, intervals.clamp_lower(low))
            {
                remove.push((index, new_low, new_up))
            }
        }

        // Single-pass extraction (ascending retain), then replay in the
        // original DESCENDING emission order: this variant deliberately
        // unparks nearest-first (matching the merge-loop .rev() convention),
        // so the zip is reversed. Removing descending indices one by one
        // leaves exactly the same survivors in the same order as one
        // ascending retain pass; insert_into_satisfactions_a never reads
        // beta.parked, so extract-then-insert matches the old interleaving.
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
        for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted).rev() {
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
            let lower = min(b.prev_tp, b.lowest_out);
            if lower > cut.ceiling() {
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
                updates.push((index, new_low, new_high));
            }
        }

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
