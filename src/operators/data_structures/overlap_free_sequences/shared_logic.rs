use std::cmp::min;
use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::types::{CompressedUpdateVariant0b, CompressedUpdateVariantab};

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

pub fn collect_compressed_intervals(input: Vec<(usize, Range<usize>)>) -> Vec<CompressedUpdateVariantab> {
    let mut compressed = Vec::new();
    if input.is_empty() {
        return vec![]; // Return an empty vector if the input is empty.
    }

    // Initialize the first interval
    let mut current_segment = vec![input[0].0]; // Collecting the first element of the segment
    let mut current_start = input[0].1.start;
    let mut current_end = input[0].1.end;

    for (start, val_range) in input.iter().skip(1) {
        if current_end >= val_range.start || current_end+1 == val_range.start {
            //println!("    1");
            // If the second value is equal, add the start value to the current segment
            current_segment.push(*start);
            current_start = min(current_start, val_range.start);
            current_end = val_range.end;
        } else {
            compressed.push((current_segment, current_start..current_end));
            // Start a new segment
            current_segment = vec![*start];
            current_start = val_range.start;
            current_end = val_range.end;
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