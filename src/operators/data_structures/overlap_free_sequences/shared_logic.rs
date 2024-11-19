use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariant0b;
use crate::operators::data_structures::overlap_free_sequences::types::CompressedUpdateVariant0b::{Compressed, Uncompressed};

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
            res.push(Uncompressed(tps[0], val))
        } else {
            let first = *tps.first().unwrap();
            let last = *tps.last().unwrap();

            res.push(Compressed(first..last, val))
        }
    }
    res
}