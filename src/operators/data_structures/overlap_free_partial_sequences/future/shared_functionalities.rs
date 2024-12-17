use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedPartialSequence, ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn find_neighbours_sat_0(v: &Vec<FutureSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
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
    let tup_tp = tup.tp;
    let lowest_tp = tup.lowest_out;
    if time_point > tup_tp {
        1
    } else if time_point < lowest_tp {
        -1
    } else {
        0
    }
}


// assumptions
//  v is not empty
//  the sat with tp will be unparked and hence have prev_tp==current_tp
pub fn find_neighbours_sat_a(v: &Vec<FutureSatA>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        //println!(" Find case 1  with {tp}");
        //println!("    Sat {:?}", v[0]);
        /*let pred = tp > v[0].prev_tp;// || (tp > v[0].prev_tp && tp < v[0].current_tp);
        //let succ = tp > v[0].current_tp;

        if pred {
            (Some(0), None)
        } else {
            (None, Some(0))
        }*/

        //since the sat at
        // only one element decide if its the pred or succ of tp
        //println!("    Sat {:?}", v[0]);
        if v[0].lowest_out > tp {
            //println!("   1");
            (None, Some(0))
            /*if v[0].current_tp < tp {
                println!("   1.1");
                (Some(0), None)
            } else {
                println!("   1.2");
                (None, Some(0))
            }*/
        } else {
            //println!("   2");
            (Some(0), None)
        }

    } else {
        //println!(" Find case 2 with {tp}");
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

pub fn insert_beta_relevant_sequence(beta_alpha: &ReducedPartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp as u64),
        Some(intervals) => match intervals {
            Literal(a) => {
                //println!("    insert: Literal {a}");
                if a == tp as u64 {
                    Literal(tp as u64)
                } else {
                    if a+1 == tp as u64 {
                        Interval(a, tp as u64)
                    } else {
                        Literal(tp as u64)
                    }
                }
            }
            Interval(a, b) => {
                //println!("    insert: Interval {:?}", (a,b));
                if tp == b as usize || (b+1) as usize == tp {
                    Interval(a, tp as u64)
                } else {
                    Literal(tp as u64)
                }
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


pub fn init_sat_0(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

pub fn init_sat_a(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize, init: bool) -> FutureSatA {
    FutureSatA { prev_tp: tp, current_tp: tp, lowest_seq, lowest_out, highest_seq, highest_out, init,}
}
