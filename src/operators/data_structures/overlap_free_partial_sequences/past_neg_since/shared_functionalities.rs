use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{PastSat0, PastSatA};

pub fn find_index_sat_a(tmp : &Vec<PastSatA>, k: usize) -> Option<usize> {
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

fn compare_sat_a(tup : &PastSatA, time_point : usize) -> i8 {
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






pub fn find_neighbours_sat_0(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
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


pub fn find_index_sat_0(tmp : &Vec<PastSat0>, k: usize) -> Option<usize> {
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

fn compare_sat_0(tup : &PastSat0, time_point : usize) -> i8 {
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

pub fn find_neighbours_sat_a(v: &Vec<PastSatA>, tp: usize) -> (Option<usize>, Option<usize>){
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