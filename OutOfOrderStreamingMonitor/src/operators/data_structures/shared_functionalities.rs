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