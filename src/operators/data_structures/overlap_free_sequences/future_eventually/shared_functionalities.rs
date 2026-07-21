use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::band_rejects;
use crate::operators::data_structures::overlap_free_sequences::types::{
    FutureSat0, FutureSatA, FutureSatBounds, SatBoundsCommon,
};
use crate::operators::data_structures::shared_functionalities::remove_loop_future_generic;
use std::cmp::{min, Ordering};
use std::ops::Range;

pub fn range_generic<T: SatBoundsCommon>(
    lower: usize,
    upper: usize,
    betas: &Vec<T>,
    min_opt: Option<usize>,
    max_opt: Option<usize>,
) -> (Option<usize>, Option<usize>) {
    // Same-code factoring as the past_once twin: the agenda's band_reject IS
    // this prefix, so skip-is-noop holds by construction (PO-E1/E2).
    if band_rejects(betas, min_opt, max_opt, lower, upper) {
        return (None, None);
    }

    if T::use_binary_search_range() {
        let lower_index = match betas.binary_search_by(|x| {
            if !x.matches_lower(lower) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }) {
            Ok(idx) | Err(idx) => idx,
        };
        let upper_index = match betas.binary_search_by(|x| {
            if x.matches_upper(upper) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }) {
            Ok(idx) | Err(idx) => idx,
        };

        if lower_index >= betas.len() || lower_index > upper_index {
            (None, None)
        } else if lower_index == upper_index {
            (Some(lower_index), Some(upper_index))
        } else {
            (Some(lower_index), Some(upper_index - 1))
        }
    } else {
        // A-shape: the inlined predicates are equivalent to matches_lower(l) ⇔
        // high_tp() >= l and matches_upper(u) ⇔ low_tp() <= u, and the runs' tp
        // territories are disjoint and ascending, so both predicates are monotone
        // over the vec: the first/last match are partition points. Reproduces the
        // linear scan's contract exactly, including the one-sided (x, x) fallback
        // and the gap case (l > u -> None).
        let first_lower = betas.partition_point(|x| !x.matches_lower(lower));
        let upper_true = betas.partition_point(|x| x.matches_upper(upper));

        let lower_ind_opt = (first_lower < betas.len()).then_some(first_lower);
        let upper_ind_opt = upper_true.checked_sub(1);

        match (lower_ind_opt, upper_ind_opt) {
            (None, None) => (None, None),
            (None, x) | (x, None) => (x, x),
            (Some(l), Some(u)) if l >= betas.len() || l > u => (None, None),
            (l, u) => (l, u),
        }
    }
}

pub use crate::operators::data_structures::overlap_free_sequences::shared_logic::find_index_generic;

pub fn find_neighbours_generic<T: SatBoundsCommon>(
    v: &Vec<T>,
    tp: usize,
) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        if v[0].is_succ_of(tp) {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        match find_index_generic(v, tp) {
            None => (Some(v.len() - 1), None),
            Some(0) => (None, Some(0)),
            Some(ind) if ind == v.len() => (Some(ind - 1), None),
            Some(ind) => (Some(ind - 1), Some(ind)),
        }
    }
}

pub trait EventuallyMergeSat: FutureSatBounds {
    fn set_lowest(&mut self, val: usize);
    fn merge_low_tp(&mut self, tp: usize);
    fn take_low_tp_from(&mut self, other: &Self);
}

impl EventuallyMergeSat for FutureSat0 {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn merge_low_tp(&mut self, tp: usize) {
        self.tp = min(self.tp, tp);
    }
    fn take_low_tp_from(&mut self, other: &Self) {
        self.tp = other.tp;
    }
}

impl EventuallyMergeSat for FutureSatA {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn merge_low_tp(&mut self, tp: usize) {
        self.lowest_tp = min(self.lowest_tp, tp);
    }
    fn take_low_tp_from(&mut self, other: &Self) {
        self.lowest_tp = other.lowest_tp;
    }
}

#[inline]
pub fn eventually_insert_handle_succ_generic<S: EventuallyMergeSat>(
    satisfactions: &mut Vec<S>,
    tp: usize,
    lowest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = &mut satisfactions[index];
    if lowest < succ.lowest() {
        ranges.push(lowest..succ.lowest());
        succ.set_lowest(lowest);
    }
    succ.merge_low_tp(tp);
    ranges
}

#[inline]
pub fn eventually_handle_pred_succ_generic<S: EventuallyMergeSat>(
    satisfactions: &mut Vec<S>,
    lowest: usize,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let mut new_elem = satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) =
        remove_loop_future_generic(satisfactions, pred_index + 1, lowest);
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        res.push(prev_next.highest() + 1..new_elem.lowest());
        new_elem.set_lowest(prev_next.lowest());
        new_elem.take_low_tp_from(prev_next);
    }

    if lowest < new_elem.lowest() {
        res.push(lowest..new_elem.lowest());
        new_elem.set_lowest(lowest);
    }

    let insert_idx = pred_index
        .saturating_sub(offset.saturating_sub(1))
        .min(satisfactions.len());
    satisfactions.insert(insert_idx, new_elem);
    res
}
