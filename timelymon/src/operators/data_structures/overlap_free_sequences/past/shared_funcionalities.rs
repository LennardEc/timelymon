use std::cmp::{max, min, Ordering};
use types::{Sat0, SatA};

pub fn max_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(max(x, tp))}
    }
}

pub fn min_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(min(x, tp))}
    }
}

pub fn range(lower: usize, upper: usize, betas: &Vec<Sat0>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        return (None, None)
    }

    if min_opt.is_some() && max_opt.is_some() {
        if (upper < min_opt.unwrap()) || (lower > max_opt.unwrap()) {
            return (None, None)
        }
    }

    let lower_index = match betas.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   lower index {:?}", lower_index);

// Binary search for the upper bound
    let upper_index = match betas.binary_search_by(|x| { if x.tp > upper { Ordering::Greater } else { Ordering::Less } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   upper index {:?}", upper_index);

// Check if indices are within bounds and valid
    if lower_index < betas.len() && upper_index >= 0 && lower_index <= upper_index {
        if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index-1))
        }

    } else {
        (None, None)
    }
}

pub fn range_a_b(lower: usize, upper: usize, betas: &Vec<SatA>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        return (None, None)
    }

    if min_opt.is_some() && max_opt.is_some() {
        if (upper < min_opt.unwrap()) || (lower > max_opt.unwrap()) {
            return (None, None)
        }
    }

    let lower_index = match betas.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   lower index {:?}", lower_index);

// Binary search for the upper bound
    let upper_index = match betas.binary_search_by(|x| { if x.tp > upper { Ordering::Greater } else { Ordering::Less } }) {
        Ok(idx) | Err(idx) => idx
    };
//println!("   upper index {:?}", upper_index);

// Check if indices are within bounds and valid
    if lower_index < betas.len() && upper_index >= 0 && lower_index <= upper_index {
        if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index-1))
        }

    } else {
        (None, None)
    }
}


pub fn find_neighbours(v: &Vec<Sat0>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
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

pub fn find_index_sat0(tmp : &Vec<Sat0>, k: usize) -> Option<usize> {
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

fn compare_sat0(tup : &Sat0, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp {
        1
    } else if time_point < tup_tp {
        -1
    } else {
        0
    }
}


pub fn find_neighbours_a_b(v: &Vec<SatA>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].tp > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_satA(v, tp);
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



pub fn find_index_satA(tmp : &Vec<SatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
// Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_satA(&tmp[mid as usize], k);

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

fn compare_satA(tup : &SatA, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    let prev_tp = tup.prev_tp;

    if time_point > tup_tp {
        1
    } else if time_point < prev_tp {
        -1
    } else {
        0
    }
}