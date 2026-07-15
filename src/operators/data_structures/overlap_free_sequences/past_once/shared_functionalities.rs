use crate::operators::data_structures::overlap_free_sequences::types::{
    PastSat0, PastSatA, PastSatBounds, SatBoundsCommon,
};
use crate::operators::data_structures::shared_functionalities::remove_loop_past_generic;
use std::cmp::{max, Ordering};
use std::ops::Range;

pub fn range_generic<T: SatBoundsCommon>(
    lower: usize,
    upper: usize,
    betas: &Vec<T>,
    min_opt: Option<usize>,
    max_opt: Option<usize>,
) -> (Option<usize>, Option<usize>) {
    if betas.is_empty() {
        return (None, None);
    }

    if let (Some(min_val), Some(max_val)) = (min_opt, max_opt) {
        if upper < min_val || lower > max_val {
            return (None, None);
        }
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
        // A-shape: matches_lower(l) ⇔ high_tp() >= l and matches_upper(u) ⇔
        // low_tp() <= u, and the runs' tp territories are disjoint and ascending,
        // so both predicates are monotone over the vec: the first/last match are
        // partition points. Reproduces the linear scan's contract exactly,
        // including the one-sided (x, x) fallback and the gap case (l > u -> None).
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

pub trait OnceMergeSat: PastSatBounds {
    fn set_highest(&mut self, val: usize);
    fn merge_high_tp(&mut self, tp: usize);
    fn take_high_tp_from(&mut self, other: &Self);
}

impl OnceMergeSat for PastSat0 {
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn merge_high_tp(&mut self, tp: usize) {
        self.tp = max(self.tp, tp);
    }
    fn take_high_tp_from(&mut self, other: &Self) {
        self.tp = other.tp;
    }
}

impl OnceMergeSat for PastSatA {
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn merge_high_tp(&mut self, tp: usize) {
        self.highest_tp = max(tp, self.highest_tp);
    }
    fn take_high_tp_from(&mut self, other: &Self) {
        self.highest_tp = other.highest_tp;
    }
}

#[inline]
pub fn once_insert_handle_pred_generic<S: OnceMergeSat>(
    satisfactions: &mut Vec<S>,
    tp: usize,
    highest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let pred = &mut satisfactions[index];
    pred.merge_high_tp(tp);
    let range = pred.highest() + 1..highest + 1;
    let merged_highest = max(pred.highest(), highest);
    pred.set_highest(merged_highest);
    vec![range]
}

#[inline]
pub fn once_handle_pred_succ_generic<S: OnceMergeSat>(
    satisfactions: &mut Vec<S>,
    highest: usize,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let succ = satisfactions.get(succ_index).unwrap().clone();
    let mut new_elem = satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest() + 1..succ.lowest());

    // collapses successors; note succ_index is shifted one left after the remove
    let (remove_stack, _, _) = remove_loop_past_generic(satisfactions, pred_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest() + 1..next_succ.lowest());
        curr_succ.set_highest(next_succ.highest());
        curr_succ.take_high_tp_from(next_succ);
    }

    if highest > curr_succ.highest() {
        res.push(curr_succ.highest() + 1..highest + 1);
        new_elem.set_highest(highest);
    } else {
        new_elem.set_highest(curr_succ.highest());
    };

    new_elem.take_high_tp_from(&curr_succ);

    let insert_idx = pred_index.min(satisfactions.len());
    satisfactions.insert(insert_idx, new_elem);
    res
}

#[cfg(test)]
mod range_generic_tests {
    use super::*;

    // A-shape stand-in: disjoint ascending tp territories, routed to the
    // partition_point branch (use_binary_search_range = false).
    #[derive(Clone)]
    struct T {
        lo: usize,
        hi: usize,
    }
    impl SatBoundsCommon for T {
        fn lowest(&self) -> usize {
            0
        }
        fn highest(&self) -> usize {
            0
        }
        fn low_tp(&self) -> usize {
            self.lo
        }
        fn high_tp(&self) -> usize {
            self.hi
        }
        fn compare_tp(&self, tp: usize) -> i8 {
            if tp > self.hi {
                1
            } else if tp < self.lo {
                -1
            } else {
                0
            }
        }
        fn is_succ_of(&self, tp: usize) -> bool {
            self.hi > tp
        }
        fn matches_lower(&self, lower: usize) -> bool {
            self.lo >= lower || self.hi >= lower
        }
        fn matches_upper(&self, upper: usize) -> bool {
            upper >= self.hi || upper >= self.lo
        }
        fn use_binary_search_range() -> bool {
            false
        }
    }

    // The pre-conversion linear scan, kept verbatim as the oracle.
    fn oracle<T: SatBoundsCommon>(
        lower: usize,
        upper: usize,
        betas: &Vec<T>,
    ) -> (Option<usize>, Option<usize>) {
        if betas.is_empty() {
            return (None, None);
        }
        let lower_ind_opt = betas
            .iter()
            .enumerate()
            .find(|(_, x)| x.matches_lower(lower))
            .map(|(idx, _)| idx);
        let upper_ind_opt = betas
            .iter()
            .enumerate()
            .rev()
            .find(|(_, x)| x.matches_upper(upper))
            .map(|(idx, _)| idx);

        match (lower_ind_opt, upper_ind_opt) {
            (None, None) => (None, None),
            (None, x) | (x, None) => (x, x),
            (Some(l), Some(u)) if l >= betas.len() || l > u => (None, None),
            (l, u) => (l, u),
        }
    }

    #[test]
    fn partition_point_branch_matches_linear_oracle() {
        let mut lcg: u64 = 0x5eed;
        let mut next = move || {
            lcg = lcg.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (lcg >> 33) as usize
        };
        for _ in 0..600 {
            let n = next() % 8;
            let mut runs = Vec::with_capacity(n);
            let mut cursor = next() % 3;
            for _ in 0..n {
                let lo = cursor;
                let hi = lo + next() % 4;
                runs.push(T { lo, hi });
                cursor = hi + 2 + next() % 3; // disjoint, non-adjacent territories
            }
            for lower in 0..=cursor + 2 {
                for upper in 0..=cursor + 2 {
                    let expected = oracle(lower, upper, &runs);
                    let actual = range_generic(lower, upper, &runs, None, None);
                    assert_eq!(
                        expected, actual,
                        "lower={lower} upper={upper} runs={:?}",
                        runs.iter().map(|r| (r.lo, r.hi)).collect::<Vec<_>>()
                    );
                }
            }
        }
    }
}
