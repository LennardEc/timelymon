use std::cmp::min;
use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{find_join_index, join_full, join_left, join_right, JoinPlacing, overlap, OverlapType};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::types::{CompressedUpdateVariant0b, CompressedUpdateVariantab};
use crate::types::{transmission_range_to_interval, TransmissionRange};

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