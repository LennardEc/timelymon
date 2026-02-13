use std::cmp::min;
use std::ops::Range;
use crate::operators::data_structures::types::{CompressedUpdateVariant0b, CompressedUpdateVariantab};
use crate::operators::data_structures::types::CompressedUpdateVariant0b::{Compressed as Compressed0b, Uncompressed as Uncompressed0b};
use crate::operators::data_structures::types::CompressedUpdateVariantab::{Compressed as CompressedAb, Uncompressed as UncompressedAb};
use crate::operators::data_structures::overlap_free_sequences::types::{SatBounds0, SatBoundsA};

/// Generic compress_updates for 0_b variants (FutureSat0, PastSat0)
/// Works with types that have a single `tp` field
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
                succ.set_tp(first.tp());
                let lowest = first.lowest();
                for sat in remove_stack.iter().skip(1) {
                    decompression_results.push(first.highest() + 1..sat.lowest());
                    first.set_tp(sat.tp());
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

/// Generic compress_updates for a_b variants (FutureSatA, PastSatA)
/// Works with types that have `lowest_tp` and `highest_tp` fields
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

pub fn collect_compressed_intervals_0b(input: Vec<(usize, usize)>) -> Vec<CompressedUpdateVariant0b> {
    if input.is_empty() { return vec![]; }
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

pub fn collect_compressed_intervals_ab(input: Vec<(usize, Range<usize>)>) -> Vec<CompressedUpdateVariantab> {
    if input.is_empty() { return vec![]; }
    let mut compressed = Vec::new();

    let mut current_segment = vec![input[0].0];
    let mut current_start = input[0].1.start;
    let mut current_end = input[0].1.end;

    for (start, val_range) in input.iter().skip(1) {
        if current_end >= val_range.start || current_end+1 == val_range.start {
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