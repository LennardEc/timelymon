use std::cmp::Ordering;
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatBounds, SatBoundsCommon};

#[inline]
fn overlaps_or_adjacent(high: usize, low: usize) -> bool { high >= low || high.wrapping_add(1) == low }

pub fn remove_loop_generic<T: FutureSatBounds>(satisfactions: &mut Vec<T>, pred_index: usize, lowest: usize) -> (Vec<T>, usize, usize) {
    if pred_index == 0 { return (vec![], 0, 1) }

    let mut start_index = pred_index;
    for i in (0..pred_index).rev() {
        let pred = &satisfactions[i];
        let overlap = overlaps_or_adjacent(pred.highest(), lowest);
        if !overlap { break }
        start_index = i;
        if lowest >= pred.lowest() { break }
    }

    let count = pred_index - start_index;
    if count == 0 { return (vec![], 0, 1) }

    let remove_stack: Vec<_> = satisfactions.drain(start_index..pred_index).collect();
    (remove_stack, count, count)
}

pub fn range_generic<T: SatBoundsCommon>(lower: usize, upper: usize, betas: &Vec<T>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() { return (None, None) }

    if let (Some(min_val), Some(max_val)) = (min_opt, max_opt) {
        if upper < min_val || lower > max_val { return (None, None) }
    }

    if T::use_binary_search_range() {
        let lower_index = match betas.binary_search_by(|x| if !x.matches_lower(lower) { Ordering::Less } else { Ordering::Greater }) {
            Ok(idx) | Err(idx) => idx
        };
        let upper_index = match betas.binary_search_by(|x| if x.matches_upper(upper) { Ordering::Less } else { Ordering::Greater }) {
            Ok(idx) | Err(idx) => idx
        };

        if lower_index >= betas.len() || lower_index > upper_index {
            (None, None)
        } else if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index - 1))
        }
    } else {
        let mut lower_ind_opt = None;
        let mut upper_ind_opt = None;

        for (index, x) in betas.iter().enumerate() {
            if x.low_tp() >= lower || x.high_tp() >= lower  {
                lower_ind_opt = Some(index);
                break
            }
        }

        for (index, x) in betas.iter().enumerate().rev() {
            if upper >= x.high_tp() || upper >= x.low_tp() {
                upper_ind_opt = Some(index);
                break
            }
        }

        match (lower_ind_opt, upper_ind_opt) {
            (None, None) => (None, None),
            (None, x) | (x, None) => (x, x),
            (Some(lower_index), Some(upper_index)) => {
                if !(lower_index >= betas.len() || lower_index > upper_index) {
                    (Some(lower_index), Some(upper_index))
                } else {
                    (None, None)
                }
            }
        }

    }
}

pub fn find_index_generic<T: SatBoundsCommon>(v: &Vec<T>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (v.len() - 1) as i64;

    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 { return None; }

        match v[mid as usize].compare_tp(k) {
            0 => return Some(mid as usize),
            1 => start = mid + 1,
            _ => end = mid - 1,
        }
    }
    Some((end + 1) as usize)
}

pub fn find_neighbours_generic<T: SatBoundsCommon>(v: &Vec<T>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        if v[0].is_succ_of(tp) { (None, Some(0)) } else { (Some(0), None) }
    } else {
        match find_index_generic(v, tp) {
            None => (Some(v.len() - 1), None),
            Some(0) => (None, Some(0)),
            Some(ind) if ind == v.len() => (Some(ind - 1), None),
            Some(ind) => (Some(ind - 1), Some(ind)),
        }
    }
}
