use std::cmp::{Ordering};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA, FutureSatBounds};

#[inline]
fn overlaps_or_adjacent(high: usize, low: usize) -> bool { high >= low || high.wrapping_add(1) == low }

/// Generic remove_loop that works with any type implementing FutureSatBounds
/// Scans backwards from pred_index to find overlapping elements, then drains them in one operation
pub fn remove_loop_generic<T: FutureSatBounds>(satisfactions: &mut Vec<T>, pred_index: usize, lowest: usize) -> (Vec<T>, usize, usize) {
    if pred_index == 0 { return (vec![], 0, 1) }

    // First pass: scan backwards to find the start of the range to remove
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

    // Single drain call removes the entire range efficiently
    let remove_stack: Vec<_> = satisfactions.drain(start_index..pred_index).collect();
    (remove_stack, count, count)
}

pub fn range_0_b(lower: usize, upper: usize, betas: &Vec<FutureSat0>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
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

pub fn range_a_b(lower: usize, upper: usize, betas: &Vec<FutureSatA>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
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

pub fn find_neighbours(v: &Vec<FutureSat0>, tp: usize) -> (Option<usize>, Option<usize>){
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

pub fn find_index_sat0(tmp : &Vec<FutureSat0>, k: usize) -> Option<usize> {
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

fn compare_sat0(tup : &FutureSat0, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp {
        1
    } else if time_point < tup_tp {
        -1
    } else {
        0
    }
}


pub fn find_neighbours_a_b(v: &Vec<FutureSatA>, tp: usize) -> (Option<usize>, Option<usize>){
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



pub fn find_index_sat_a(tmp : &Vec<FutureSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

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

fn compare_sat_a(tup : &FutureSatA, time_point : usize) -> i8 {
    let tup_tp = tup.highest_tp;
    let prev_tp = tup.lowest_tp;

    if time_point > tup_tp {
        1
    } else if time_point < prev_tp {
        -1
    } else {
        0
    }
}

#[cfg(test)]
mod test {
    use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::range_a_b;
    use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatA};

    #[test]
    fn e() {
        //l 1 u 8 min Some(0) max Some(48) range_a_b ->
        // [SatA { lowest_tp: 0, highest_tp: 1, lowest: 1, highest: 7, init: true }, SatA { lowest_tp: 9, highest_tp: 23, lowest: 10, highest: 30, init: true }, SatA { lowest_tp: 30, highest_tp: 44, lowest: 32, highest: 48, init: true }]
        let lower = 1usize;
        let upper = 8usize;

        let min = Some(0usize);
        let max = Some(48usize);

        let betas = vec![
            FutureSatA { lowest_tp: 0, highest_tp: 1, lowest: 1, highest: 7, init: true },
            FutureSatA { lowest_tp: 9, highest_tp: 23, lowest: 10, highest: 30, init: true },
            FutureSatA { lowest_tp: 30, highest_tp: 44, lowest: 32, highest: 48, init: true }
        ];

        let x = range_a_b(lower, upper, &betas, min, max);
        assert_eq!((Some(0), Some(0)), x)
    }

    #[test]
    fn e1() {
        //l 4
        // u 11

        // min Some(4)
        // max Some(39)

        // range_a_b -> [SatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true }, SatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true }, SatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }]
        let lower = 4usize;
        let upper = 11usize;

        let min = Some(4usize);
        let max = Some(39usize);

        let betas = vec![
            FutureSatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true },
            FutureSatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true },
            FutureSatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }
        ];

        let x = range_a_b(lower, upper, &betas, min, max);
        assert_eq!((Some(0), Some(1)), x)
    }

    #[test]
    fn e2() {
        //l 4
        // u 11

        // min Some(4)
        // max Some(39)

        // range_a_b -> [SatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true }, SatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true }, SatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }]
        let lower = 11usize;
        let upper = 11usize;

        let min = Some(4usize);
        let max = Some(39usize);

        let betas = vec![
            FutureSatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true },
            FutureSatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true },
            FutureSatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }
        ];

        let x = range_a_b(lower, upper, &betas, min, max);
        assert_eq!((Some(1), Some(1)), x)
    }
}