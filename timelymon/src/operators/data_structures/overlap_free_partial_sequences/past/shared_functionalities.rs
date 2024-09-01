use crate::operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::BetaAlphaSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::ReducedSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{Sat_0, Sat_a};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn find_neighbours_sat_0(v: &Vec<Sat_0>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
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


pub fn find_index_sat_0(tmp : &Vec<Sat_0>, k: usize) -> Option<usize> {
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

fn compare_sat_0(tup : &Sat_0, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    let prev_tp = tup.lowest_out;
    if time_point > tup_tp {
        1
    } else if time_point < prev_tp {
        -1
    } else {
        0
    }
}


pub fn find_neighbours_sat_a(v: &Vec<Sat_a>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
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


pub fn insert_beta_relevant_sequence(beta_alpha: &mut BetaAlphaSequence, tp: usize) -> Intervals {
    match beta_alpha.satisfactions.get_seq(tp) {
        None => Literal(tp as u64),
        Some(intervals) => match intervals {
            Literal(a) => {
                //println!("    Literal {a}");
                if a + 1 == tp as u64 {
                    Interval(tp as u64, a)
                } else {
                    Literal(tp as u64)
                }
            }
            Interval(a, b) => {
                //println!("    Interval {:?}", (a,b));
                if tp+1 < a as usize || tp >= b as usize {
                    Literal(tp as u64)
                } else {
                    Interval(tp as u64, b)
                }
            }
        }
    }
}

pub fn find_index_sat_a(tmp : &Vec<Sat_a>, k: usize) -> Option<usize> {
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

fn compare_sat_a(tup : &Sat_a, time_point : usize) -> i8 {
    let tup_tp = tup.current_tp;
    let prev_tp = tup.prev_tp;

    if time_point > tup_tp {
        1
    } else if time_point < prev_tp {
        -1
    } else {
        0
    }
}

pub fn init_sat_0(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> Sat_0 {
    Sat_0 { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

pub fn init_sat_a(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize, init: bool) -> Sat_a {
    Sat_a { prev_tp: tp, current_tp: tp, lowest_seq, lowest_out, highest_seq, highest_out, init,}
}