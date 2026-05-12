use std::cmp::{max, min};

pub fn min_opt(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(min(curr, val))
    } else {
        Some(val)
    }
}

pub fn max_opt(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(max(curr, val))
    } else {
        Some(val)
    }
}
