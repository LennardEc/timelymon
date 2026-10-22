use std::cmp::min;

// The folds of an optional highest and lowest time point, under the names
// the temporal structures call them by.
pub use crate::core::high_water::{fold_max as max_tp, fold_min as min_tp};

/// `opt` with `tp` folded in as a maximum (`max_tp`), and whether `tp` lies
/// above every value folded in before.
pub fn new_max_tp(opt: Option<usize>, tp: usize) -> (bool, Option<usize>) {
    (opt.is_none_or(|x| tp > x), max_tp(opt, tp))
}

/// The lowest position at which the window lets the record of the beta at
/// `beta_tp` start, under a future window that starts at 0, given the first
/// time point the beta's window certainly reaches by the timestamps known
/// now, if any: that time point, but the beta at the latest. EVENTUALLY
/// [0,b] starts its record there. UNTIL [0,b] starts it there, or at the
/// start of the alpha stretch below the beta if that lies higher. Such a
/// window always holds the beta's own time point, but only time points with
/// a timestamp count for it, so its first one can lie above the beta while
/// no time point at or below the beta has a timestamp yet; the record then
/// still holds the beta, its verdict comes out at once, and a later
/// timestamp can lower it.
pub fn window_start_at_most_beta(beta_tp: usize, window_start: Option<usize>) -> usize {
    window_start.map_or(beta_tp, |start| min(start, beta_tp))
}
