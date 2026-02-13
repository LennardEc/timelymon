use std::cmp::{Ordering};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA, PastSatBounds};

#[inline]
fn overlaps_or_adjacent(high: usize, low: usize) -> bool { high >= low || high.wrapping_add(1) == low }

/// Generic remove_loop for past operators that works with any type implementing PastSatBounds
/// Scans forward from index to find overlapping elements, then drains them in one operation
pub fn remove_loop_past_generic<T: PastSatBounds>(satisfactions: &mut Vec<T>, index: usize, highest: usize) -> (Vec<T>, usize, usize) {
    let mut end_index = index;
    for succ in satisfactions.iter().skip(index) {
        if overlaps_or_adjacent(highest, succ.lowest()) {
            end_index += 1;
            if highest <= succ.highest() { break; }
        } else { break; }
    }

    let count = end_index - index;
    if count == 0 { return (Vec::new(), 0, 0); }
    let remove_stack: Vec<T> = satisfactions.drain(index..end_index).collect();
    (remove_stack, count, count)
}

pub fn range_0_b(lower: usize, upper: usize, betas: &Vec<PastSat0>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        //println!("  is empty");
        return (None, None)
    }

    if min_opt.is_some() && max_opt.is_some() {
        if (upper < min_opt.unwrap()) || (lower > max_opt.unwrap()) {
            //println!("  out of range");
            return (None, None)
        }
    }

    let lower_index = match betas.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
        Ok(idx) | Err(idx) => idx
    };

    // Binary search for the upper bound
    let upper_index = match betas.binary_search_by(|x| { if x.tp > upper { Ordering::Greater } else { Ordering::Less } }) {
        Ok(idx) | Err(idx) => idx
    };

    // Check if indices are within bounds and valid
    if !(lower_index >= betas.len() || lower_index > upper_index) {
        if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index-1))
        }
    } else {
        (None, None)
    }
}

pub fn range_a_b(lower: usize, upper: usize, betas: &Vec<PastSatA>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        return (None, None)
    }

    if min_opt.is_some() && max_opt.is_some() {
        if (upper < min_opt.unwrap()) || (lower > max_opt.unwrap()) {
            return (None, None)
        }
    }

    let mut lower_ind_opt = None;
    let mut upper_ind_opt = None;

    for (index, x) in betas.iter().enumerate() {
        if x.lowest_tp >= lower || x.highest_tp >= lower  {
            lower_ind_opt = Some(index);
            break
        }
    }

    for (index, x) in betas.iter().enumerate().rev() {
        if upper >= x.highest_tp || upper >= x.lowest_tp {
            upper_ind_opt = Some(index);
            break
        }
    }

    match (lower_ind_opt, upper_ind_opt) {
        (None, None) => (None, None),
        (None, x) => (x, x),
        (x, None) => (x, x),
        (x, y) => {
            let lower_index = x.unwrap();
            let upper_index = y.unwrap();

            if !(lower_index >= betas.len() || lower_index > upper_index) {
                (Some(lower_index), Some(upper_index))
            } else {
                (None, None)
            }
        }
    }
}


pub fn find_neighbours(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].lowest > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat0(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}

pub fn find_index_sat0(tmp : &Vec<PastSat0>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat0(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat0(tup : &PastSat0, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp { 1 } else if time_point < tup_tp { -1 } else { 0 }
}


pub fn find_neighbours_a_b(v: &Vec<PastSatA>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].highest_tp > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat_a(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}



pub fn find_index_sat_a(tmp : &Vec<PastSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 { return None; }

        let comp = compare_sat_a(&tmp[mid as usize], k);
        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat_a(tup : &PastSatA, time_point : usize) -> i8 {
    let tup_tp = tup.highest_tp;
    let prev_tp = tup.lowest_tp;
    if time_point > tup_tp { 1 } else if time_point < prev_tp { -1 } else { 0 }
}
