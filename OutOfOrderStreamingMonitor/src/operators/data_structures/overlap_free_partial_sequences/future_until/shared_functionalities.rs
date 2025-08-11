use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn find_neighbours_sat_0(v: &Vec<FutureSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.len() == 1 {
        if v[0].lowest_out > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat_0(v, tp);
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


pub fn find_index_sat_0(tmp : &Vec<FutureSat0>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat_0(&tmp[mid as usize], k);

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

fn compare_sat_0(tup : &FutureSat0, time_point : usize) -> i8 {
    if time_point > tup.tp { 1 } else if time_point < tup.lowest_out { -1 } else { 0 }
}


// assumptions
//  v is not empty
//  the sat with tp will be unparked and hence have prev_tp==current_tp
pub fn find_neighbours_sat_a(v: &Vec<FutureSatA>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        if v[0].lowest_out > tp {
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

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a == tp { Literal(tp) } else {
                    if a+1 == tp { Interval(a, tp) } else { Literal(tp) }
                }
            }
            Interval(a, b) => {
                if tp == b || (b+1) == tp { Interval(a, tp) } else { Literal(tp) }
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

fn compare_sat_a(tup : &FutureSatA, time_point : usize) -> i8 {
    if time_point > tup.current_tp { 1 } else if time_point < tup.prev_tp { -1 } else { 0 }
}


pub fn init_sat_0(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

pub fn init_sat_a(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize, init: bool) -> FutureSatA {
    FutureSatA { prev_tp: tp, current_tp: tp, lowest_seq, lowest_out, highest_seq, highest_out, init,}
}
