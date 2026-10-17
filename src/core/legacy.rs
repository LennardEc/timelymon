//! The hand-written range arithmetic that [`RunSet`](super::run::RunSet)
//! replaced, frozen byte for byte. Oracles only: the tests compare against
//! them, and the checks build re-runs them beside the new code
//! (`DueIndex::take_due`).
//!
//! `subtract_ranges` is `operators/support/support_operators.rs`'s copy at
//! 670034b9; `DueIndex`'s `newly_settled` (due_index.rs:148-170) was the
//! same algorithm, differing only in how `lo` is rebound.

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
