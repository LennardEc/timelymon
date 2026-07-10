use crate::operators::data_structures::overlap_free_sequences::types::{
    FutureSatBounds, PastSatBounds,
};
use std::cmp::{max, min};

#[inline]
pub fn overlaps_or_adjacent(high: usize, low: usize) -> bool {
    high >= low || high.wrapping_add(1) == low
}

pub fn remove_loop_past_generic<T: PastSatBounds>(
    satisfactions: &mut Vec<T>,
    index: usize,
    highest: usize,
) -> (Vec<T>, usize, usize) {
    let mut end_index = index;
    for succ in satisfactions.iter().skip(index) {
        if overlaps_or_adjacent(highest, succ.lowest()) {
            end_index += 1;
            if highest <= succ.highest() {
                break;
            }
        } else {
            break;
        }
    }

    let count = end_index - index;
    if count == 0 {
        return (Vec::new(), 0, 0);
    }
    let remove_stack: Vec<T> = satisfactions.drain(index..end_index).collect();
    (remove_stack, count, count)
}

pub fn remove_loop_future_generic<T: FutureSatBounds>(
    satisfactions: &mut Vec<T>,
    pred_index: usize,
    lowest: usize,
) -> (Vec<T>, usize, usize) {
    if pred_index == 0 {
        return (vec![], 0, 1);
    }

    let mut start_index = pred_index;
    for i in (0..pred_index).rev() {
        let pred = &satisfactions[i];
        let overlap = overlaps_or_adjacent(pred.highest(), lowest);
        if !overlap {
            break;
        }
        start_index = i;
        if lowest >= pred.lowest() {
            break;
        }
    }

    let count = pred_index - start_index;
    if count == 0 {
        return (vec![], 0, 1);
    }

    let remove_stack: Vec<_> = satisfactions.drain(start_index..pred_index).collect();
    // Removed PREDECESSORS were already processed by the ascending update loop, so
    // the pending-update cursor always advances by exactly one entry.
    (remove_stack, count, 1)
}

pub fn max_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => Some(tp),
        Some(x) => Some(max(x, tp)),
    }
}

pub fn new_max_tp(opt: Option<usize>, tp: usize) -> (bool, Option<usize>) {
    match opt {
        None => (true, Some(tp)),
        Some(x) => (tp > x, Some(max(x, tp))),
    }
}

pub fn min_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => Some(tp),
        Some(x) => Some(min(x, tp)),
    }
}
