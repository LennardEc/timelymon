//! The hand-written range arithmetic that [`RunSet`](super::run::RunSet)
//! replaced, frozen byte for byte. Oracles only: the tests compare against
//! them, and the checks build re-runs them beside the new code
//! (`DueIndex::take_due`).
//!
//! `subtract_ranges` is `operators/support/support_operators.rs`'s copy at
//! 670034b9; `DueIndex`'s `newly_settled` (due_index.rs:148-170) was the
//! same algorithm, differing only in how `lo` is rebound.
//!
//! Test builds also hold the helpers that `high_water`, `counted` and
//! `projection` replace, one copy per shape: helpers whose bodies computed
//! the same share one, and each copy says which ones it stands for. They are
//! frozen with the changes their place here needs only: what a helper read
//! from its operator is a parameter, and a helper it called that goes too is
//! called through its copy here.

#[cfg(test)]
use {
    crate::building_blocks::fast_hash::fast_hash,
    crate::parser::formula_syntax_tree::Constant,
    crate::types::TransmissionType,
    std::cmp::{max, min},
    std::collections::BTreeMap,
    std::iter::zip,
    std::ops::Range,
};

/// `cur \ prev`, both sorted disjoint.
pub(crate) fn subtract_ranges(cur: &[(usize, usize)], prev: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for &(mut lo, hi) in cur {
        for &(plo, phi) in prev {
            if phi < lo || plo > hi {
                continue;
            }
            if plo > lo {
                out.push((lo, plo - 1));
            }
            lo = phi.saturating_add(1);
            if lo > hi {
                break;
            }
        }
        if lo <= hi {
            out.push((lo, hi));
        }
    }
    out
}

/// `building_blocks::shared::max_opt`. The folds of the operators' highest
/// time points (`Some(m.map_or(x, |m| m.max(x)))`) and the data-structure
/// helpers `max_tp` and `_maximum` computed the same.
#[cfg(test)]
pub(crate) fn option_max(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(max(curr, val))
    } else {
        Some(val)
    }
}

/// `building_blocks::shared::min_opt`; `min_tp` and `_minimum` computed the
/// same.
#[cfg(test)]
pub(crate) fn option_min(option: Option<usize>, val: usize) -> Option<usize> {
    if let Some(curr) = option {
        Some(min(curr, val))
    } else {
        Some(val)
    }
}

/// NOT SINCE's lower of two optional floors (`neg_since_state`), a missing
/// one ignored.
#[cfg(test)]
pub(crate) fn option_pair_min(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, None) => x,
        (None, y) => y,
    }
}

/// The key columns of a tuple, a position past the tuple left out: how the
/// right-key gathers worked before `Projection`, and how the key half of
/// `split_keys` still does. The column hash is checked against it too.
#[cfg(test)]
pub(crate) fn gather_skip<T: Clone>(vec: &Vec<T>, key_indices: &Vec<usize>) -> Vec<T> {
    let mut keys = Vec::with_capacity(key_indices.len());

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

/// The key columns of a tuple, panicking on a position past the tuple: how
/// the aggregations' group keys, NOT SINCE's projection, the quantifier and
/// the union gathered them before `Projection`.
#[cfg(test)]
pub(crate) fn gather_panic(tuple: &Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    indices.iter().map(|i| tuple[*i].clone()).collect()
}

/// `scatter_attributes`: the anti-joins' scatter of a gathered lookup key
/// to the right operand's positions.
#[cfg(test)]
pub(crate) fn scatter_over(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut out = tuple.clone();
    for (m, &j) in indices.iter().enumerate() {
        if j < out.len() {
            out[j] = tuple[m].clone();
        }
    }
    out
}

/// `let_stream::reorder_attributes`: the let operators' scatter of a
/// definition's output to the predicate's argument order.
#[cfg(test)]
pub(crate) fn scatter_in_place(transmission_type: &mut TransmissionType, indices: &Vec<usize>) {
    let mut keys = vec![Constant::Int(0); indices.len()];
    for (elem, index) in zip(transmission_type.0.clone(), indices) {
        keys[*index] = elem.clone();
    }

    transmission_type.0.clear();
    transmission_type.0.append(&mut keys);
}

/// The workers `distribute` sent a tuple to (the first half of its
/// `flat_map`): every worker for the empty tuple of a temporal operator's
/// left operand or an anti-join's right operand, else the one its key's hash
/// picks: `fast_hash` of the key's columns, a position past the tuple left
/// out.
#[cfg(test)]
pub(crate) fn distribute_destinations(
    tuple: &Vec<Constant>,
    key_indices: &Vec<usize>,
    temporal_lhs: bool,
    rational_rhs: bool,
    peers: u64,
) -> Range<u64> {
    if tuple.is_empty() && (temporal_lhs || rational_rhs) {
        0..peers
    } else {
        let hash = fast_hash(&gather_skip(tuple, key_indices));
        let index = hash % peers;
        index..index + 1
    }
}

/// The workers `distribute_agg` sent a tuple to (the first half of its
/// `flat_map`): every worker for the empty tuple of the right operand and
/// for every tuple of a side that cannot project every group-by variable,
/// else the one its group's hash picks, hashed as in `distribute`.
#[cfg(test)]
pub(crate) fn distribute_agg_destinations(
    tuple: &Vec<Constant>,
    group_by_indices: &Vec<usize>,
    is_rhs: bool,
    projection_is_total: bool,
    peers: u64,
) -> Range<u64> {
    if (tuple.is_empty() && is_rhs) || !projection_is_total {
        0..peers
    } else {
        let hash = fast_hash(&gather_skip(tuple, group_by_indices));
        let index = hash % peers;
        index..index + 1
    }
}

/// The second half of the `flat_map` of `distribute` and of
/// `distribute_agg`, the same in both: a record for each worker of `range`,
/// clones for all but the last, which takes the record itself.
#[cfg(test)]
pub(crate) fn fan_out(range: Range<u64>, (tuple, ranges): TransmissionType) -> Vec<(u64, TransmissionType)> {
    let length = (range.end - range.start) as usize;
    if length <= 1 {
        // single destination: move instead of cloning
        vec![(range.start, (tuple, ranges))]
    } else {
        let mut res = Vec::with_capacity(length);
        for i in range.start..range.end - 1 {
            res.push((i, (tuple.clone(), ranges.clone())));
        }
        res.push((range.end - 1, (tuple, ranges)));
        res
    }
}

/// The start counting of `DueIndex::set_window`: the old window's start is
/// counted down, and dropped at 0, a start not counted left alone; the new
/// window's start is counted up.
#[cfg(test)]
pub(crate) fn count_starts(starts: &mut BTreeMap<usize, u32>, old: Option<usize>, new: Option<usize>) {
    if let Some(old) = old {
        if let Some(n) = starts.get_mut(&old) {
            *n -= 1;
            if *n == 0 {
                starts.remove(&old);
            }
        }
    }
    if let Some(new) = new {
        *starts.entry(new).or_insert(0) += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::subtract_ranges;
    use crate::core::run::{Run, RunSet};

    /// Every set of at most two runs on `0..=max`, as normalised run lists.
    fn sets_of_at_most_two_runs(max: usize) -> Vec<Vec<(usize, usize)>> {
        let runs: Vec<(usize, usize)> = (0..=max).flat_map(|lo| (lo..=max).map(move |hi| (lo, hi))).collect();
        let mut sets = vec![Vec::new()];
        for &a in &runs {
            sets.push(vec![a]);
            for &b in runs.iter().filter(|b| b.0 > a.1 + 1) {
                sets.push(vec![a, b]);
            }
        }
        sets
    }

    fn set_of(runs: &[(usize, usize)]) -> RunSet {
        let mut set = RunSet::new();
        set.extend_sorted(runs.iter().map(|&(lo, hi)| Run::new(lo, hi)));
        set
    }

    /// `RunSet::subtract_into` gives the frozen subtraction's runs in its
    /// order on all 315,844 ordered pairs of the 562 sets with at most two
    /// runs on 0..=10.
    #[test]
    fn subtract_into_equals_the_frozen_subtraction() {
        let sets = sets_of_at_most_two_runs(10);
        assert_eq!(sets.len(), 562);
        let built: Vec<RunSet> = sets.iter().map(|s| set_of(s)).collect();
        let mut out = RunSet::new();
        for (cur, cur_set) in sets.iter().zip(&built) {
            for (prev, prev_set) in sets.iter().zip(&built) {
                cur_set.subtract_into(prev_set, &mut out);
                let got: Vec<(usize, usize)> = out.as_slice().iter().map(|r| (r.lo, r.hi)).collect();
                assert_eq!(got, subtract_ranges(cur, prev), "{cur:?} - {prev:?}");
            }
        }
    }
}
