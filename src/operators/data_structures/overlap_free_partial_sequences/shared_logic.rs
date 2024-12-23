use std::cmp::min;
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::future::overlap_free_partial_sequence::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::PastSatsA;
use crate::operators::data_structures::types::{CompressedUpdateVariant0b, CompressedUpdateVariantab};
use crate::operators::data_structures::types::CompressedUpdateVariantab::{Compressed, Uncompressed};

pub fn collect_compressed_intervals_0b(input: Vec<(usize, usize)>) -> Vec<CompressedUpdateVariant0b> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_end = input[0].1;

    for &(start, end) in input.iter().skip(1) {
        if end == current_end {
            // If the second value is equal, add the start value to the current segment
            current_segment.push(start);
        } else {
            // Push the collected segment and the current_end to the result
            compressed.push((current_segment, current_end));
            // Start a new segment
            current_segment = vec![start];
            current_end = end;
        }
    }
    // Push the last segment into the result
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

pub fn collect_compressed_intervals_ab(input: Vec<(usize, usize, usize)>) -> Vec<CompressedUpdateVariantab> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_start = input[0].1;
    let mut current_end = input[0].2;

    for (start, start_range, end) in input.iter().skip(1) {
        if current_end >= *start_range || current_end+1 == *start_range {
            //println!("    1");
            // If the second value is equal, add the start value to the current segment
            current_segment.push(*start);
            current_start = min(current_start, *start_range);
            current_end = *end;
        } else {
            compressed.push((current_segment, current_start..current_end));
            // Start a new segment
            current_segment = vec![*start];
            current_start = *start_range;
            current_end = *end;
        }
    }
    // Push the last segment into the result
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

pub fn compressed_updates_past_ab(pending_updates_raw: Vec<(usize, usize, usize)>, betas: &mut PastSatsA) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.beta_satisfactions_sat_a.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.beta_satisfactions_sat_a.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest_out+1..sat.lowest_out);
                    first.current_tp  = sat.current_tp;
                    first.highest_out = sat.highest_out;
                    first.highest_seq = sat.highest_seq;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest_out+1..succ.lowest_out);
                succ.prev_tp    = first.prev_tp;
                succ.lowest_out = first.lowest_out;
                succ.lowest_seq = first.lowest_seq;
            }

            pending_updates.push((final_ind, new_highest));
        } else {
            if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                let new_index = if off_set_decompressed == 0 { index } else {
                    if index < off_set_decompressed as usize { 0 } else { index - off_set_decompressed as usize }
                };
                pending_updates.push((new_index, new_highest));
            }
        }
    }

    (pending_updates, decompression_results)
}

pub fn compressed_updates_future_ab(pending_updates_raw: Vec<(usize, usize, usize)>, betas: &mut FutureSatsA) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
    let mut off_set_decompressed = 0isize;
    let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
    let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
    let mut decompression_results = Vec::new();
    for ind in 0..pending_updates_decompress.len() {
        if let Compressed(indicies, new_highest) = pending_updates_decompress[ind].clone() {
            let final_ind = if indicies.start < off_set_decompressed as usize {0} else {indicies.start - off_set_decompressed as usize};
            let mut remove_stack = Vec::new();
            for _ in indicies.start..indicies.end {
                remove_stack.push(betas.satisfactions_sat_a.remove(final_ind));
                off_set_decompressed += 1;
            }

            if let Some(succ) = betas.satisfactions_sat_a.get_mut(final_ind) {
                let mut first = remove_stack[0].clone();
                for sat in remove_stack.iter().skip(1) {
                    //merge following updates into temporary collector first
                    decompression_results.push(first.highest_out+1..sat.lowest_out);
                    first.current_tp  = sat.current_tp;
                    first.highest_out = sat.highest_out;
                    first.highest_seq = sat.highest_seq;
                }

                // merge first into the highest element with the same new highest
                decompression_results.push(first.highest_out+1..succ.lowest_out);
                succ.prev_tp    = first.prev_tp;
                succ.lowest_out = first.lowest_out;
                succ.lowest_seq = first.lowest_seq;
            }

            pending_updates.push((final_ind, new_highest));
        } else {
            if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                let new_index = if off_set_decompressed == 0 { index } else {
                    if index < off_set_decompressed as usize { 0 } else { index - off_set_decompressed as usize }
                };
                pending_updates.push((new_index, new_highest));
            }
        }
    }

    (pending_updates, decompression_results)
}

