use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord, RunRecord};
use crate::operators::data_structures::shared_functionalities::remove_loop_past_generic;
use std::cmp::max;
use std::ops::Range;

/// A band whose bounds are not both resolved can never be skipped by the agenda.
pub const AGENDA_EDGE_UNBOUNDED: usize = usize::MAX;

/// The fast reject of `run_band`, factored out so the operator-level agenda
/// skip predicate (`band_reject`) and the in-structure fast path are the same
/// code. `true` => `run_band(lower, upper, v, _, min_opt, max_opt)` returns
/// `None` without reading any element.
#[inline]
pub fn band_rejects<T>(
    v: &[T],
    min_opt: Option<usize>,
    max_opt: Option<usize>,
    lower: usize,
    upper: usize,
) -> bool {
    if v.is_empty() {
        return true;
    }
    if let (Some(min_val), Some(max_val)) = (min_opt, max_opt) {
        upper < min_val || lower > max_val
    } else {
        false
    }
}

/// Agenda index slot matching `band_rejects`: an E such that every range with
/// `lower > E` is rejected. Empty band => 0; unresolved bounds => unbounded.
#[inline]
pub fn band_edge<T>(v: &[T], min_opt: Option<usize>, max_opt: Option<usize>) -> usize {
    if v.is_empty() {
        return 0;
    }
    match (min_opt, max_opt) {
        (Some(_), Some(mx)) => mx,
        _ => AGENDA_EDGE_UNBOUNDED,
    }
}

/// The runs an update over `[lower, upper]` visits, under the family's
/// `band` (see [`Band`]): none when the fast reject above applies.
pub fn run_band<T: BetaRecord>(
    lower: usize,
    upper: usize,
    runs: &[T],
    band: Band,
    min_opt: Option<usize>,
    max_opt: Option<usize>,
) -> Option<Range<usize>> {
    if band_rejects(runs, min_opt, max_opt, lower, upper) {
        return None;
    }
    band_span(runs, band, lower, upper)
}

pub trait OnceMergeSat: RunRecord {
    fn merge_high_tp(&mut self, tp: usize);
    fn take_high_tp_from(&mut self, other: &Self);
}

impl OnceMergeSat for PastSat0 {
    fn merge_high_tp(&mut self, tp: usize) {
        self.tp = max(self.tp, tp);
    }
    fn take_high_tp_from(&mut self, other: &Self) {
        self.tp = other.tp;
    }
}

impl OnceMergeSat for PastSatA {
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
    let range = pred.highest_out() + 1..highest + 1;
    let merged_highest = max(pred.highest_out(), highest);
    pred.set_highest_out(merged_highest);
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
    res.push(new_elem.highest_out() + 1..succ.lowest_out());

    // collapses successors; note succ_index is shifted one left after the remove
    let (remove_stack, _, _) = remove_loop_past_generic(satisfactions, pred_index, highest);
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out() + 1..next_succ.lowest_out());
        curr_succ.set_highest_out(next_succ.highest_out());
        curr_succ.take_high_tp_from(next_succ);
    }

    if highest > curr_succ.highest_out() {
        res.push(curr_succ.highest_out() + 1..highest + 1);
        new_elem.set_highest_out(highest);
    } else {
        new_elem.set_highest_out(curr_succ.highest_out());
    };

    new_elem.take_high_tp_from(&curr_succ);

    let insert_idx = pred_index.min(satisfactions.len());
    satisfactions.insert(insert_idx, new_elem);
    res
}

#[cfg(test)]
mod run_band_tests {
    use super::*;
    use crate::operators::data_structures::runs::record::RunKey;

    // Two-ended stand-in: disjoint ascending witness territories.
    #[derive(Clone)]
    struct T {
        lo: usize,
        hi: usize,
    }
    impl RunKey for T {
        fn search_key(&self) -> usize {
            self.hi
        }
    }
    impl BetaRecord for T {
        fn witnesses(&self) -> (usize, usize) {
            (self.lo, self.hi)
        }
    }

    // The linear scan the two-ended band once was, kept verbatim as the
    // oracle (`matches_lower` / `matches_upper` inlined).
    fn oracle(lower: usize, upper: usize, betas: &Vec<T>) -> (Option<usize>, Option<usize>) {
        if betas.is_empty() {
            return (None, None);
        }
        let lower_ind_opt = betas
            .iter()
            .enumerate()
            .find(|(_, x)| x.lo >= lower || x.hi >= lower)
            .map(|(idx, _)| idx);
        let upper_ind_opt = betas
            .iter()
            .enumerate()
            .rev()
            .find(|(_, x)| upper >= x.hi || upper >= x.lo)
            .map(|(idx, _)| idx);

        match (lower_ind_opt, upper_ind_opt) {
            (None, None) => (None, None),
            (None, x) | (x, None) => (x, x),
            (Some(l), Some(u)) if l >= betas.len() || l > u => (None, None),
            (l, u) => (l, u),
        }
    }

    /// A span as the (first, last) pair the oracle answers.
    fn pair(span: Option<Range<usize>>) -> (Option<usize>, Option<usize>) {
        span.map_or((None, None), |s| (Some(s.start), Some(s.end - 1)))
    }

    #[test]
    fn witnesses_band_matches_linear_oracle() {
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
                    let actual = pair(run_band(lower, upper, &runs, Band::Witnesses, None, None));
                    assert_eq!(
                        expected, actual,
                        "lower={lower} upper={upper} runs={:?}",
                        runs.iter().map(|r| (r.lo, r.hi)).collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    // Property grid for the agenda predicate: band_rejects must equal the
    // band's old fast-reject prefix (inlined here as the oracle), a rejecting
    // band must make run_band answer None, and a non-rejecting band must
    // satisfy the superset lemma band_edge >= lower.
    #[test]
    fn band_predicate_properties() {
        let layouts: Vec<Vec<T>> = vec![
            vec![],
            vec![T { lo: 3, hi: 5 }],
            vec![T { lo: 0, hi: 0 }, T { lo: 2, hi: 4 }],
            vec![T { lo: 1, hi: 2 }, T { lo: 4, hi: 6 }, T { lo: 9, hi: 12 }],
        ];
        for runs in &layouts {
            let true_min = runs.first().map(|r| r.lo);
            let true_max = runs.last().map(|r| r.hi);
            let bound_cases: Vec<(Option<usize>, Option<usize>)> = vec![
                (true_min, true_max),
                (None, true_max),
                (true_min, None),
                (None, None),
            ];
            for (min_opt, max_opt) in bound_cases {
                for lower in 0..15 {
                    for upper in lower..15 {
                        let rejects = band_rejects(runs, min_opt, max_opt, lower, upper);
                        // Oracle: the literal old prefix.
                        let old_prefix = runs.is_empty()
                            || match (min_opt, max_opt) {
                                (Some(mn), Some(mx)) => upper < mn || lower > mx,
                                _ => false,
                            };
                        assert_eq!(rejects, old_prefix, "prefix equivalence");
                        if rejects {
                            assert_eq!(
                                run_band(lower, upper, runs, Band::Witnesses, min_opt, max_opt),
                                None,
                                "reject must imply empty range answer"
                            );
                        } else {
                            assert!(
                                band_edge(runs, min_opt, max_opt) >= lower,
                                "superset lemma: edge >= lower when not rejected"
                            );
                        }
                    }
                }
            }
        }
    }
}
