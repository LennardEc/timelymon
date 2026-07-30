use crate::operators::data_structures::overlap_free_sequences::types::{SatBounds0, SatBoundsA, SatBoundsCommon};
use crate::operators::data_structures::types::CompressedUpdateVariant0b::{
    Compressed as Compressed0b, Uncompressed as Uncompressed0b,
};
use crate::operators::data_structures::types::CompressedUpdateVariantab::{
    Compressed as CompressedAb, Uncompressed as UncompressedAb,
};
use crate::operators::data_structures::types::{
    CompressedUpdateVariant0b, CompressedUpdateVariantab,
};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use std::cmp::min;
use std::ops::Range;

pub fn compress_updates_0b<T: SatBounds0>(
    pending_updates_raw: Vec<(usize, usize)>,
    satisfactions: &mut Vec<T>,
) -> (Vec<(usize, usize)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0usize;
    let pending_updates_decompress = collect_compressed_intervals_0b(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();

    for ind in 0..pending_updates_decompress.len() {
        if let Compressed0b(indices, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = indices.start.saturating_sub(off_set_decompressed);
            let count = indices.end - indices.start;
            let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
            off_set_decompressed += count;

            if let Some(succ) = satisfactions.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                // Which tp the merged run keeps depends on the reach direction, so
                // ask the element rather than assigning: a plain
                // `set_tp(first.tp())` is right only for the backward-reaching
                // future variant, and on the past ONCE it drags the run's tp back
                // below every later time event's relevant window, so
                // `range_generic` stops selecting the run and its remaining reach
                // is never emitted.
                //
                // Folded over EVERY drained run, not just the first. `min`/`max`
                // over the whole group is right by definition, where absorbing
                // only `remove_stack[0]` would be right only while index order
                // matches tp order -- an invariant nothing here states or checks.
                // Under that invariant this is the same answer, so the fold costs
                // nothing and stops the result depending on it.
                succ.merge_tp(first.tp());
                let lowest = first.lowest();
                for sat in remove_stack.iter().skip(1) {
                    decompression_results.push(first.highest() + 1..sat.lowest());
                    succ.merge_tp(sat.tp());
                    first.set_highest(sat.highest());
                }
                decompression_results.push(first.highest() + 1..succ.lowest());
                succ.set_lowest(lowest);
            }

            pending_updates.push((final_ind, new_highest));
        } else if let Uncompressed0b(index, new_highest) = pending_updates_decompress[ind].clone() {
            pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
        }
    }
    (pending_updates, decompression_results)
}

pub fn compress_updates_ab<T: SatBoundsA>(
    pending_updates_raw: Vec<(usize, Range<usize>)>,
    satisfactions: &mut Vec<T>,
) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0usize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();

    for ind in 0..pending_updates_decompress.len() {
        if let CompressedAb(indices, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = indices.start.saturating_sub(off_set_decompressed);
            let count = indices.end - indices.start;
            let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
            off_set_decompressed += count;

            if let Some(succ) = satisfactions.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    decompression_results.push(first.highest() + 1..sat.lowest());
                    first.set_highest_tp(sat.highest_tp());
                    first.set_highest(sat.highest());
                }
                decompression_results.push(first.highest() + 1..succ.lowest());
                succ.set_lowest_tp(first.lowest_tp());
                succ.set_lowest(first.lowest());
            }

            pending_updates.push((final_ind, new_highest));
        } else if let UncompressedAb(index, new_highest) = pending_updates_decompress[ind].clone() {
            pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
        }
    }
    (pending_updates, decompression_results)
}

pub fn collect_compressed_intervals_0b(
    input: Vec<(usize, usize)>,
) -> Vec<CompressedUpdateVariant0b> {
    if input.is_empty() {
        return vec![];
    }
    let mut compressed = Vec::new();

    let mut current_segment = vec![input[0].0];
    let mut current_end = input[0].1;

    for &(start, end) in input.iter().skip(1) {
        if end == current_end {
            current_segment.push(start);
        } else {
            compressed.push((current_segment, current_end));
            current_segment = vec![start];
            current_end = end;
        }
    }
    compressed.push((current_segment, current_end));

    let mut res = Vec::new();
    for (tps, val) in compressed {
        if tps.len() == 1 {
            res.push(CompressedUpdateVariant0b::Uncompressed(tps[0], val))
        } else {
            let first = *tps.first().unwrap();
            let last = *tps.last().unwrap();

            res.push(CompressedUpdateVariant0b::Compressed(first..last, val))
        }
    }
    res
}

pub fn collect_compressed_intervals_ab(
    input: Vec<(usize, Range<usize>)>,
) -> Vec<CompressedUpdateVariantab> {
    if input.is_empty() {
        return vec![];
    }
    let mut compressed = Vec::new();

    let mut current_segment = vec![input[0].0];
    let mut current_start = input[0].1.start;
    let mut current_end = input[0].1.end;

    for (start, val_range) in input.iter().skip(1) {
        if current_end >= val_range.start || current_end + 1 == val_range.start {
            current_segment.push(*start);
            current_start = min(current_start, val_range.start);
            current_end = val_range.end;
        } else {
            compressed.push((current_segment, current_start..current_end));
            current_segment = vec![*start];
            current_start = val_range.start;
            current_end = val_range.end;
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

#[inline]
pub fn find_index_generic<T: SatBoundsCommon>(v: &Vec<T>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (v.len() - 1) as i64;

    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 {
            return None;
        }

        match v[mid as usize].compare_tp(k) {
            0 => return Some(mid as usize),
            1 => start = mid + 1,
            _ => end = mid - 1,
        }
    }
    Some((end + 1) as usize)
}

#[inline]
pub fn park_a_b_generic<T: SatBoundsCommon>(
    parked: &mut Vec<T>,
    min_tp_parked: &mut Option<usize>,
    max_tp_parked: &mut Option<usize>,
    tp: usize,
    new_elem: T,
) -> Vec<Range<usize>> {
    *min_tp_parked = min_tp(*min_tp_parked, tp);
    *max_tp_parked = max_tp(*max_tp_parked, tp);
    if parked.is_empty() {
        parked.push(new_elem);
    } else {
        // find index and insert sorted
        let index = find_index_generic(parked, tp).unwrap();
        parked.insert(index, new_elem);
    }
    vec![]
}

#[inline]
pub fn process_unpark_a_b_generic<T: SatBoundsA>(
    parked: &mut Vec<T>,
    min_tp_parked: &mut Option<usize>,
    max_tp_parked: &mut Option<usize>,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
    handle_time: fn(usize, &mut ObservationSequence, TimeInterval) -> Option<Range<usize>>,
) -> Vec<(usize, Range<usize>)> {
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        if let Some(new_upper) = handle_time(parked[index].highest_tp(), obs_seq, time_interval) {
            pending_updates.push((parked[index].highest_tp(), new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        parked.remove(index - offset);
        offset += 1;
    }

    if parked.is_empty() {
        *min_tp_parked = None;
        *max_tp_parked = None;
    }

    pending_updates
}

/// Recomputes a cached `min_tp` from the first live satisfaction, shared tail
/// of the `clean_up_*` helpers in the unary trait files (0-based variants).
/// Exact recompute: satisfactions are sorted by the anchor and clean-up drains
/// a prefix, so the first survivor's anchor IS the live minimum — min-ing with
/// the stale pre-drain value meant `min_tp` could never rise after GC (S19).
/// Unary parked entries are tracked separately via `min_tp_parked`, so no
/// parked fold is needed here. Consumers of the unary `min_tp` are stats-only
/// (min_max_len / cleaner range brackets).
#[inline]
pub fn new_min_tp_0<T: SatBounds0>(fst: Option<&T>, prev_min: Option<usize>) -> Option<usize> {
    if let Some(fs) = fst {
        Some(fs.tp())
    } else {
        prev_min
    }
}

/// Same as [`new_min_tp_0`], for the a-based variants keyed on `lowest_tp`.
#[inline]
pub fn new_min_tp_a<T: SatBoundsA>(fst: Option<&T>, prev_min: Option<usize>) -> Option<usize> {
    if let Some(fs) = fst {
        Some(fs.lowest_tp())
    } else {
        prev_min
    }
}

/// Implements the `MultiTemporal` boilerplate for a unary temporal structure by
/// delegating to the family trait's `insert_beta`/`update`/`set_max_tp`
/// (`OverlapFreeSequencesPast`/`OverlapFreeSequencesFuture` must be in scope at
/// the expansion site).
macro_rules! impl_multi_temporal_delegate {
    ($t:ty) => {
        impl $crate::types::MultiTemporal for $t {
            fn wrapper_insert(
                self: &mut Self,
                tp: usize,
                obs_seq: &mut $crate::operators::data_structures::observation_sequence::ObservationSequence,
            ) -> Vec<::std::ops::Range<usize>> {
                self.insert_beta(tp, obs_seq)
            }

            fn wrapper_update(
                self: &mut Self,
                obs_seq: &mut $crate::operators::data_structures::observation_sequence::ObservationSequence,
                relevant_tp: ::std::ops::Range<usize>,
            ) -> Vec<::std::ops::Range<usize>> {
                self.update(obs_seq, relevant_tp)
            }

            fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
                self.set_max_tp(max_tp)
            }
        }
    };
}
pub(crate) use impl_multi_temporal_delegate;
