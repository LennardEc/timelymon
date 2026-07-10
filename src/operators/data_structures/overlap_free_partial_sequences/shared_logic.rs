use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::timeunits::TimeInterval;
use crate::operators::data_structures::shared_functionalities::min_tp;
use crate::operators::data_structures::types::CompressedUpdateVariantab;
use crate::operators::data_structures::types::CompressedUpdateVariantab::{
    Compressed, Uncompressed,
};
use std::cmp::{max, min};
use std::collections::HashMap;
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::Interval;

pub fn collect_compressed_intervals_ab(
    input: Vec<(usize, usize, usize)>,
) -> Vec<CompressedUpdateVariantab> {
    if input.is_empty() {
        return vec![];
    }
    let mut compressed = Vec::new();

    let mut current_segment = vec![input[0].0];
    let mut current_start = input[0].1;
    let mut current_end = input[0].2;

    for (start, start_range, end) in input.iter().skip(1) {
        if current_end >= *start_range || current_end + 1 == *start_range {
            current_segment.push(*start);
            current_start = min(current_start, *start_range);
            current_end = *end;
        } else {
            compressed.push((current_segment, current_start..current_end));
            current_segment = vec![*start];
            current_start = *start_range;
            current_end = *end;
        }
    }
    compressed.push((current_segment, current_start..current_end));

    let mut res = Vec::new();
    for (tps, val) in compressed {
        if tps.len() == 1 {
            res.push(CompressedUpdateVariantab::Uncompressed(tps[0], val))
        } else {
            let first = *tps.first().unwrap();
            let last = *tps.last().unwrap();

            res.push(CompressedUpdateVariantab::Compressed(first..last, val))
        }
    }
    res
}

pub fn compressed_updates_past_ab(
    pending_updates_raw: Vec<(usize, usize, usize)>,
    betas: &mut PastSatsA,
) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0usize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();

    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indices, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = indices.start.saturating_sub(off_set_decompressed);
            let count = indices.end - indices.start;
            let remove_stack: Vec<_> = betas
                .satisfactions
                .drain(final_ind..final_ind + count)
                .collect();
            off_set_decompressed += count;

            if let Some(succ) = betas.satisfactions.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    decompression_results.push(first.highest_out + 1..sat.lowest_out);
                    first.current_tp = sat.current_tp;
                    first.highest_out = sat.highest_out;
                    first.seq = sat.seq;
                }

                decompression_results.push(first.highest_out + 1..succ.lowest_out);
                succ.prev_tp = first.prev_tp;
                succ.lowest_out = first.lowest_out;
            }

            pending_updates.push((final_ind, new_highest));
        } else {
            if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
            }
        }
    }

    (pending_updates, decompression_results)
}

pub fn compressed_updates_future_ab(
    pending_updates_raw: Vec<(usize, usize, usize)>,
    betas: &mut FutureSatsA,
) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0usize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();

    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indices, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = indices.start.saturating_sub(off_set_decompressed);
            let count = indices.end - indices.start;
            let remove_stack: Vec<_> = betas
                .satisfactions
                .drain(final_ind..final_ind + count)
                .collect();
            off_set_decompressed += count;

            if let Some(succ) = betas.satisfactions.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    decompression_results.push(first.highest_out + 1..sat.lowest_out);
                    first.current_tp = sat.current_tp;
                    first.highest_out = sat.highest_out;
                }

                decompression_results.push(first.highest_out + 1..succ.lowest_out);
                succ.prev_tp = first.prev_tp;
                succ.lowest_out = first.lowest_out;
                succ.seq = first.seq;
            }

            pending_updates.push((final_ind, new_highest));
        } else {
            if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
            }
        }
    }

    (pending_updates, decompression_results)
}

pub fn _minimum(_min: &mut Option<usize>, val: usize) {
    let new = match _min {
        None => val,
        Some(x) => min(*x, val),
    };
    *_min = Some(new);
}

pub fn _maximum(_max: &mut Option<usize>, val: usize) {
    let new = match _max {
        None => val,
        Some(x) => max(*x, val),
    };
    *_max = Some(new);
}

/// Shared core of every variant's `clean_up`: scan the (tp-ordered) prefix of
/// `satisfactions` for entries that are expired according to `expired`, drop that
/// prefix, and register the outcome on `stats` (remove / modified+add_range /
/// nothing) exactly like the sixteen former per-variant copies did.
///
/// `expired` is the per-variant cut condition; `new_min_src` selects the field a
/// variant uses to recompute `min_tp` from the new first entry (`.tp` for the
/// 0-variants, `.prev_tp` for the A-variants).
#[inline]
pub fn drain_expired_sats_prefix<S>(
    satisfactions: &mut Vec<S>,
    min_tp_field: &mut Option<usize>,
    max_tp_field: Option<usize>,
    stats: &mut RangeStats,
    mut expired: impl FnMut(&S) -> bool,
    new_min_src: impl Fn(&S) -> usize,
) {
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(sat) = satisfactions.get(running_index) {
            if expired(sat) {
                up_opt = Some(running_index);
            } else {
                break;
            }
        } else {
            break;
        }
        if running_index < satisfactions.len() {
            running_index += 1
        } else {
            break;
        }
    }

    if let Some(up) = up_opt {
        if up + 1 == satisfactions.len() {
            satisfactions.clear();
            *min_tp_field = None;
            stats.register_remove();
        } else {
            let _ = satisfactions.drain(..=up);
            stats.register_modified();
            if let Some(first) = satisfactions.first() {
                *min_tp_field = min_tp(*min_tp_field, new_min_src(first));
            }
            let (n_min, n_max, n_n) = (
                min_tp_field.unwrap_or(0),
                max_tp_field.unwrap_or(0),
                satisfactions.len(),
            );
            stats.add_range(n_min as f64, n_max as f64, n_n);
        }
    } else {
        stats.register_nothing();
    }
}

/// Shared subscriber loop of the positive-family `insert_alpha_variant`s.
///
/// For every freshly inserted alpha interval, visits every subscriber, skips it
/// when `relevant` returns `None`, and otherwise brackets `update` with the
/// `stats.update_range_general` bookkeeping. The order of operations is identical
/// to the former per-variant copies: relevance check, old stats snapshot,
/// `valuation.clone()`, update, new stats snapshot, stats call.
#[inline]
pub fn insert_alpha_subscribers_generic<S, G>(
    subscribers: &mut HashMap<Valuation, S>,
    new_intervals: Vec<Intervals>,
    stats: &mut RangeStats,
    mut min_max_len: impl FnMut(&S) -> (usize, usize, usize),
    mut relevant: impl FnMut(&S, Intervals) -> Option<G>,
    mut update: impl FnMut(&mut S, G, Intervals) -> Vec<Range<usize>>,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in subscribers.iter_mut() {
            let Some(guard) = relevant(sats, new_interval) else {
                continue;
            };
            let (old_min, old_max, old_len) = min_max_len(sats);
            results.push((valuation.clone(), update(sats, guard, new_interval)));
            let (new_min, new_max, new_len) = min_max_len(sats);
            stats.update_range_general(
                old_min as f64,
                old_max as f64,
                new_min as f64,
                new_max as f64,
                old_len,
                new_len,
            );
        }
    }
    results
}

/// Shared negative-family (NegSince/NegUntil) `time_update`: evaluates the
/// variant-specific `compute_sats` on `prev_tp` then on `current_tp` and merges
/// the resulting bounds. Consolidates 4 byte-identical local copies
/// (past_neg_since / future_neg_until x variant_a_b / variant_a_inf).
#[inline]
pub fn time_update_neg<F>(
    prev_tp: usize,
    current_tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    mut compute_sats: F,
) -> Option<(usize, usize)>
where
    F: FnMut(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
{
    let lower = compute_sats(obs_seq, interval, prev_tp, extension.clone());
    let higher = compute_sats(obs_seq, interval, current_tp, extension);

    match (lower, higher) {
        (Some((ll, _)), Some((_, rr))) => Some((ll, rr)),
        (None, Some((l, r))) | (Some((l, r)), None) => Some((l, r)),
        (None, None) => None,
    }
}

/// Overlap of a satisfaction's sequence span with its output span (0-variants).
#[inline]
pub fn overlap_0(seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> Range<usize> {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper {
        lower..upper
    } else {
        seq_low..seq_low
    }
}

/// Shared subscriber loop of `update_time_variant` (all positive variants):
/// iterates all subscriber satisfaction sets, applies `update` to each,
/// collects non-empty results per valuation and reports range statistics
/// exactly as every variant did.
#[inline]
pub fn update_time_subscribers<Sats>(
    subscribers: &mut HashMap<Valuation, Sats>,
    stats: &mut RangeStats,
    skip: impl Fn(&Sats) -> bool,
    stat_view: impl Fn(&Sats) -> (usize, usize, usize),
    mut update: impl FnMut(&mut Sats) -> Vec<Range<usize>>,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (valuation, sats) in subscribers.iter_mut() {
        if skip(sats) {
            continue;
        }
        let (old_min, old_max, old_len) = stat_view(sats);
        let res = update(sats);
        if !res.is_empty() {
            result.push((valuation.clone(), res));
        }
        let (new_min, new_max, new_len) = stat_view(sats);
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

/// Shared skeleton of the four a-variant `update_time_sats` implementations
/// (past/future x a_b/a_inf). All mode/shape-specific behavior is injected:
/// the relevance queries (`select_sats`, `select_parked` -- the latter gets
/// both the caller's relevant interval and the alpha suffix/prefix interval
/// and picks the one its variant used), unparking, the per-index time update,
/// the compression pass and the final insert of unparked satisfactions.
#[inline]
pub fn update_time_sats_a_skeleton<Sats, Sat>(
    sats: &mut Sats,
    new_interval_op: Option<Intervals>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
    select_sats: impl Fn(&Sats, Intervals) -> Option<(usize, usize)>,
    select_parked: impl Fn(&Sats, Intervals, Intervals) -> Option<(usize, usize)>,
    unpark: impl Fn(&mut Sats, usize, usize, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<Sat>,
    time_update: impl Fn(&mut Sats, TimeInterval, &mut ObservationSequence, usize) -> Option<(usize, usize)>,
    compress: impl Fn(Vec<(usize, usize, usize)>, &mut Sats) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>),
    perform: impl Fn(&mut Sats, Vec<(usize, Range<usize>)>) -> Vec<Range<usize>>,
    insert_sat: impl Fn(&mut Sats, Sat) -> Vec<Range<usize>>,
) -> Vec<Range<usize>> {
    let Some(new_interval) = new_interval_op else {
        return Vec::new();
    };
    let relevant_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = select_sats(sats, relevant_interval);
    let parked_opt = select_parked(sats, relevant_interval, new_interval);

    if range_opt.is_none() && parked_opt.is_none() {
        return vec![];
    }

    // unpark and insert
    let mut delayed_updates = Vec::new();
    if let Some((lower_ind, upper_ind)) = parked_opt {
        for sat in unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            delayed_updates.push(sat);
        }
    }

    let (lower_ind, upper_ind) = range_opt.unwrap_or((1, 0));
    let mut pending_updates_raw = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some((new_lower, new_upper)) = time_update(sats, interval, obs_seq, index) {
            pending_updates_raw.push((index, new_lower, new_upper));
        }
    }

    if pending_updates_raw.is_empty() && delayed_updates.is_empty() {
        return vec![];
    }
    let (pending_updates, mut decompression_results) = compress(pending_updates_raw, sats);
    if pending_updates.is_empty() && delayed_updates.is_empty() {
        return decompression_results;
    }

    let mut results = if !pending_updates.is_empty() {
        perform(sats, pending_updates)
    } else {
        vec![]
    };
    for update in delayed_updates {
        results.append(&mut insert_sat(sats, update));
    }

    results.append(&mut decompression_results);
    results
}
