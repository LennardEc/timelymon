use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord};
use std::ops::Range;

/// A band whose bounds are not both resolved can never be skipped by the agenda.
pub const AGENDA_EDGE_UNBOUNDED: usize = usize::MAX;

/// The slot and the band (`AgendaSlot`, `Banded`) of the structures that keep
/// no band of their own (PREVIOUS, NEXT and the windows without an end):
/// filed at the top slot, they reject no band, so every walk visits them.
macro_rules! unbanded {
    ($($structure:ty),+ $(,)?) => {
        $(
            impl $crate::state::agenda::AgendaSlot for $structure {
                fn slot(&self) -> Option<usize> {
                    Some($crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::AGENDA_EDGE_UNBOUNDED)
                }
            }

            impl $crate::state::agenda::Banded for $structure {
                fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
                    false
                }
            }
        )+
    };
}
pub(crate) use unbanded;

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
    band_span(runs, band, lower, upper).map(|m| m.runs())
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
