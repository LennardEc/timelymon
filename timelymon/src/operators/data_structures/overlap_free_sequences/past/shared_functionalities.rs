use std::cmp::{Ordering};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, SatA};


// todo test function range_0_b and range_a_b
pub fn range_0_b(lower: usize, upper: usize, betas: &Vec<PastSat0>, min_opt: Option<usize>, max_opt: Option<usize>) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        //println!("  is empty");
        return (None, None)
    }

    /*println!("  Lower {:?}  Upper {:?}", lower, upper);
    println!("  Min {:?}    Max {:?}", min_opt, max_opt);*/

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
    //println!("l {lower} u {upper} min {:?} max {:?}  \nrange_a_b -> {:?}", min_opt, max_opt, betas);

    let mut lower_ind_opt = None;
    let mut upper_ind_opt = None;

    //println!("Lower {:?}", lower);
    for (index, x) in betas.iter().enumerate() {
        //println!(" x {:?}", x);
        //println!(" index {:?}", index);
        if x.lowest_tp >= lower || x.highest_tp >= lower  {
            lower_ind_opt = Some(index);
            break
        }
    }

    //println!("\n\nUpper {:?}", upper);
    for (index, x) in betas.iter().enumerate().rev() {
        //println!(" x {:?}", x);
        //println!(" index {:?}", index);
        if upper >= x.highest_tp || upper >= x.lowest_tp {
            //if upper >= x.highest_tp || upper >= x.lowest_tp {
                upper_ind_opt = Some(index);
            /*} else {
                let ind = if index > 0 { Some(index - 1) } else { None };
                upper_ind_opt = ind;
            }*/
            break
        }
    }

    //println!("lower {:?}", lower_ind_opt);
    //println!("upper {:?}", upper_ind_opt);

    match (lower_ind_opt, upper_ind_opt) {
        (None, None) => (None, None),
        (None, x) => (x, x),
        (x, None) => (x, x),
        (x, y) => {
            let lower_index = x.unwrap();
            let upper_index = y.unwrap();

            if lower_index < betas.len() && upper_index >= 0 && lower_index <= upper_index {
                (Some(lower_index), Some(upper_index))
            } else {
                (None, None)
            }
        }
    }
}


pub fn find_neighbours(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>){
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



pub fn find_index_sat_a(tmp : &Vec<SatA>, k: usize) -> Option<usize> {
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

fn compare_sat_a(tup : &SatA, time_point : usize) -> i8 {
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
    use crate::operators::data_structures::overlap_free_sequences::past::shared_functionalities::range_a_b;
    use crate::operators::data_structures::overlap_free_sequences::types::SatA;

    #[test]
    fn e() {
        //l 1 u 8 min Some(0) max Some(48) range_a_b ->
        // [SatA { lowest_tp: 0, highest_tp: 1, lowest: 1, highest: 7, init: true }, SatA { lowest_tp: 9, highest_tp: 23, lowest: 10, highest: 30, init: true }, SatA { lowest_tp: 30, highest_tp: 44, lowest: 32, highest: 48, init: true }]
        let lower = 1usize;
        let upper = 8usize;

        let min = Some(0usize);
        let max = Some(48usize);

        let betas = vec![
            SatA { lowest_tp: 0, highest_tp: 1, lowest: 1, highest: 7, init: true },
            SatA { lowest_tp: 9, highest_tp: 23, lowest: 10, highest: 30, init: true },
            SatA { lowest_tp: 30, highest_tp: 44, lowest: 32, highest: 48, init: true }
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
            SatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true },
            SatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true },
            SatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }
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
            SatA { lowest_tp: 4, highest_tp: 4, lowest: 5, highest: 9, init: true },
            SatA { lowest_tp: 11, highest_tp: 12, lowest: 13, highest: 19, init: true },
            SatA { lowest_tp: 32, highest_tp: 32, lowest: 33, highest: 39, init: true }
        ];

        let x = range_a_b(lower, upper, &betas, min, max);
        assert_eq!((Some(1), Some(1)), x)
    }
}