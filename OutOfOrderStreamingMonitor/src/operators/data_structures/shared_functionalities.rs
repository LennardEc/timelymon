use std::cmp::{max, min};
pub fn max_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(max(x, tp))}
    }
}

pub fn new_max_tp(opt: Option<usize>, tp: usize) -> (bool, Option<usize>) {
    match opt {
        None => {(true, Some(tp))}
        Some(x) => {(tp > x, Some(max(x, tp)))}
    }
}

pub fn min_tp(opt: Option<usize>, tp: usize) -> Option<usize> {
    match opt {
        None => {Some(tp)}
        Some(x) => {Some(min(x, tp))}
    }
}

// todo second function on for init/ and one for cut_off > 0 and minimal maximal tp
pub fn to_clean_up_or_not_to_clean_up(min_tp: Option<usize>, max_tp: Option<usize>, cut_off: usize, vec_length: usize) -> bool {
    if vec_length < 2 { return false }
    if cut_off == 0 || min_tp.is_none() || max_tp.is_none() { return false }
    let minimal_tp = min_tp.unwrap();
    if cut_off < minimal_tp { return false }
    let maximal_tp = max_tp.unwrap();
    // todo maximal is also special case
    if maximal_tp == 0 || minimal_tp == maximal_tp { return false }

    let x = (((cut_off-1) - minimal_tp) as f64) / ((maximal_tp-minimal_tp) as f64);
    let y = 1f64 / vec_length as f64;
    x > y
}

#[test]
fn to_clean_up_or_not_to_clean_up_test() {
    assert!(!to_clean_up_or_not_to_clean_up(None, None, 1, 12));
    assert!(!to_clean_up_or_not_to_clean_up(Some(1), Some(2), 3, 0));
    assert!(!to_clean_up_or_not_to_clean_up(None, Some(2), 1, 12));
    assert!(!to_clean_up_or_not_to_clean_up(Some(1), None, 1, 12));
    assert!(!to_clean_up_or_not_to_clean_up(Some(1), Some(2), 0, 2));

    assert!(!to_clean_up_or_not_to_clean_up(Some(1), Some(1), 3, 12));
    assert!(!to_clean_up_or_not_to_clean_up(Some(0), Some(0), 3, 12));

    println!("{:?}", to_clean_up_or_not_to_clean_up(Some(0), Some(100000), 99999, 1));
    println!("{:?}", to_clean_up_or_not_to_clean_up(Some(0), Some(100000), 99999, 1000));
    println!("{:?}", to_clean_up_or_not_to_clean_up(Some(0), Some(100000), 99999, 100));
    println!("{:?}", to_clean_up_or_not_to_clean_up(Some(90000), Some(100000), 99999, 10));
    println!("{:?}", to_clean_up_or_not_to_clean_up(Some(90000), Some(100000), 92000, 3));
}