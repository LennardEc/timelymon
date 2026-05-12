use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::types::CompressedUpdateVariantab;
use crate::operators::data_structures::types::CompressedUpdateVariantab::{
    Compressed, Uncompressed,
};
use std::cmp::{max, min};
use std::ops::Range;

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
