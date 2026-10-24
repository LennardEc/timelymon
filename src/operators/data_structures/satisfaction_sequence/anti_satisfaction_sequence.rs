use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::operators::data_structures::satisfaction_sequence::shared_functions::insert_inner;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
    AllElapsed, ElapsedUpTo,
};
use crate::operators::data_structures::types::CleanUp;
use crate::types::transmission_range_to_interval;
use crate::types::Intervals::{Interval, Literal};
use crate::types::TransmissionRange::{Multiple, Single};
use crate::types::{Intervals, TransmissionRange};

#[derive(Debug)]
pub struct AntiSatisfactionSequenceAlphaData {
    satisfactions: Vec<Intervals>,
    stash: Vec<Intervals>,
    min: usize,
    max: usize,
    processed_until: Option<usize>,
}

pub fn init_anti_sats_alpha() -> AntiSatisfactionSequenceAlphaData {
    AntiSatisfactionSequenceAlphaData {
        satisfactions: vec![],
        stash: vec![],
        min: 0,
        max: 0,
        processed_until: None,
    }
}

pub trait AntiSatisfactionSequenceAlpha {
    fn insert_alpha(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange>;
    fn unpark_stashed_alphas(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange>;
    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp;
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
    /// Lowest tp still PARKED awaiting beta settledness, i.e. still owed a
    /// verdict. On a LETPAST cycle the operator must not empty its capability
    /// set while this is `Some`: the frontiers describe pending INPUT, never
    /// what already-received state will yet emit.
    fn lowest_stashed_tp(&self) -> Option<usize>;
    /// The parked intervals that start in `[lo, hi]`, in order: where the
    /// anti-join's park index files the key.
    fn parked_starting_in(&self, lo: usize, hi: usize) -> &[Intervals];
}

impl AntiSatisfactionSequenceAlpha for AntiSatisfactionSequenceAlphaData {
    fn insert_alpha(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        match beta_frontier {
            BetaFrontierInfo::Elapsed(settled) => {
                // Same shape as ElapsedUpTo, with the bound replaced by a set.
                // No `processed_until` guard is needed: unparking against a set
                // is naturally idempotent, because whatever it releases is
                // removed from the stash. That monotonicity bookkeeping exists
                // only because a scalar bound can arrive out of order.
                let mut res = self.unpark_stashed_alphas(BetaFrontierInfo::Elapsed(settled));
                let (new_sats, new_stash) = split_ranges_by_set(ranges, settled);
                insert_into_alpha_stashed(self, new_stash);
                res.append(&mut insert_into_alpha_satisfaction(self, new_sats));
                res
            }
            AllElapsed => {
                let mut res = self.unpark_stashed_alphas(AllElapsed);
                res.append(&mut insert_into_alpha_satisfaction(self, ranges));
                res
            }
            BetaFrontierInfo::NoneElapsed => {
                insert_into_alpha_stashed(self, ranges);
                vec![]
            }
            ElapsedUpTo(tp) => {
                let mut res = if self.processed_until.is_none() {
                    self.processed_until = Some(tp);
                    self.unpark_stashed_alphas(ElapsedUpTo(tp))
                } else {
                    if self.processed_until.unwrap() < tp {
                        self.processed_until = Some(tp);
                        self.unpark_stashed_alphas(ElapsedUpTo(tp))
                    } else {
                        vec![]
                    }
                };
                let (new_sats, new_stash) = split_ranges_at(ranges, tp);

                insert_into_alpha_stashed(self, new_stash);
                res.append(&mut insert_into_alpha_satisfaction(self, new_sats));
                res
            }
        }
    }

    fn unpark_stashed_alphas(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        let tmp_res = match beta_frontier {
            AllElapsed => self.stash.drain(..).collect(),
            ElapsedUpTo(tp) => split_stash_at(&mut self.stash, tp),
            BetaFrontierInfo::Elapsed(settled) => split_stash_by_set(&mut self.stash, settled),
            _ => {
                vec![]
            }
        };

        if tmp_res.is_empty() {
            return vec![];
        }
        let ranges = tmp_res
            .iter()
            .map(|x| x.intervals_to_transmission_ranges())
            .collect::<Vec<TransmissionRange>>();

        insert_from_stash(self, ranges)
    }

    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp {
        // An alpha half with no satisfaction and nothing parked holds nothing a
        // later query needs: every alpha still to come lies above the cut-off.
        // It answered Keep before, and the equal-attribute anti-join, which pairs
        // both halves in one entry, kept every key that only ever saw betas.
        if self.satisfactions.is_empty() && self.stash.is_empty() {
            state.register_nothing();
            return CleanUp::CleanUp;
        }
        if inclusive_cut_off < self.min {
            state.insert_range(self.min, self.max, self.satisfactions.len());
            return CleanUp::Keep;
        }

        let mut opt_up: Option<usize> = None;
        let mut trimmed = false;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.minimum_of() {
                    break;
                } else {
                    if elem.maximum_of() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.minimum_of() > inclusive_cut_off {
                            break;
                        } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break;
                            } else {
                                if inclusive_cut_off + 1 <= elem.maximum_of() {
                                    // Only mutate; state reporting happens after
                                    // the loop so that any pending drain is applied
                                    // first, giving correct min/len values.
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off + 1);
                                    trimmed = true;
                                } else {
                                    opt_up = Some(index);
                                }
                                break;
                            }
                        }
                    }
                }
            } else {
                break;
            }
            if index < self.satisfactions.len() {
                index += 1usize
            } else {
                break;
            }
        }

        if let Some(up) = opt_up {
            if up + 1 == self.satisfactions.len() {
                // Every satisfaction is at or below the cut-off. Parked alphas
                // in the stash are all strictly above any frontier-derived
                // cut-off (the operator unparks up to the rhs frontier before
                // cleaning), so they may still need this entry: drop only the
                // elapsed satisfactions and keep the entry alive in that case.
                self.satisfactions.clear();
                self.min = 0;
                self.max = 0;
                if self.stash.is_empty() {
                    state.register_removed();
                    CleanUp::CleanUp
                } else {
                    state.register_modified();
                    CleanUp::Keep
                }
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].minimum_of();
                state.register_modified();
                state.insert_range(self.min, self.max, self.satisfactions.len());
                CleanUp::Keep
            }
        } else if trimmed {
            // Trim-only: no drain, so satisfactions[0] is already the trimmed
            // element whose new minimum is inclusive_cut_off + 1.
            self.min = inclusive_cut_off + 1;
            state.register_modified();
            state.insert_range(self.min, self.max, self.satisfactions.len());
            CleanUp::Keep
        } else {
            state.register_nothing();
            CleanUp::Keep
        }
    }

    fn lowest_stashed_tp(&self) -> Option<usize> {
        self.stash.first().map(|i| i.clone().minimum_of())
    }

    fn parked_starting_in(&self, lo: usize, hi: usize) -> &[Intervals] {
        // the stash is sorted and disjoint, so its starts ascend
        let from = self.stash.partition_point(|i| i.minimum_of() < lo);
        let to = self.stash.partition_point(|i| i.minimum_of() <= hi);
        &self.stash[from..to.max(from)]
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min, self.max, self.satisfactions.len())
    }
}

fn insert_from_stash(
    alpha: &mut AntiSatisfactionSequenceAlphaData,
    ranges: Vec<TransmissionRange>,
) -> Vec<TransmissionRange> {
    insert_into_alpha_satisfaction(alpha, ranges)
}

pub fn init_anti_satisfaction_sequence_alpha() -> Box<dyn AntiSatisfactionSequenceAlpha> {
    Box::new(AntiSatisfactionSequenceAlphaData {
        satisfactions: vec![],
        stash: vec![],
        min: 0,
        max: 0,
        processed_until: None,
    })
}

#[derive(Debug)]
pub struct AntiSatisfactionSequenceBetaData {
    satisfactions: Vec<Intervals>,
    min: usize,
    max: usize,
}

pub fn init_anti_sats_beta() -> AntiSatisfactionSequenceBetaData {
    AntiSatisfactionSequenceBetaData {
        satisfactions: vec![],
        min: 0,
        max: 0,
    }
}

pub trait AntiSatisfactionSequenceBeta {
    fn insert_beta(self: &mut Self, ranges: Vec<TransmissionRange>);
    fn anti_join(self: &mut Self, alphas: Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp;
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
}

impl AntiSatisfactionSequenceBeta for AntiSatisfactionSequenceBetaData {
    fn insert_beta(self: &mut Self, ranges: Vec<TransmissionRange>) {
        let _ = insert_inner(
            &mut self.satisfactions,
            &mut self.min,
            &mut self.max,
            ranges,
        );
    }

    fn anti_join(self: &mut Self, alphas: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        let mut result = Vec::new();
        for alpha in alphas {
            let mut current = alpha;
            let mut add_to_result = true;
            // satisfactions is sorted, disjoint and non-adjacent (insert_inner), so the
            // betas the scan would `continue` over form a prefix; skip it in O(log n).
            // The min <= end conjunct keeps a break-triggering (min > end) element in scan.
            let first_candidate = self.satisfactions.partition_point(|sat| {
                sat.maximum_of() < current.start() && sat.minimum_of() <= current.end()
            });
            for sat in &self.satisfactions[first_candidate..] {
                if current.end() < sat.minimum_of() {
                    break;
                }
                if current.start() > sat.maximum_of() {
                    continue;
                }
                if current.start() < sat.minimum_of() {
                    let before_end = sat.minimum_of() - 1;
                    result.push(if current.start() == before_end {
                        Single(current.start())
                    } else {
                        Multiple(current.start(), before_end)
                    });
                }
                let new_start = sat.maximum_of() + 1;
                if new_start > current.end() {
                    add_to_result = false;
                    break;
                } else {
                    current = if new_start == current.end() {
                        Single(new_start)
                    } else {
                        Multiple(new_start, current.end())
                    };
                }
            }
            if add_to_result {
                result.push(current);
            }
        }
        result
    }

    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp {
        // An empty beta half excludes nothing, now or later: every alpha still
        // to come lies above the cut-off, and so does every beta that could
        // exclude it. It answered Keep before, so the equal-attribute anti-join
        // kept every key that only ever saw alphas.
        if self.satisfactions.is_empty() {
            state.register_nothing();
            return CleanUp::CleanUp;
        }
        if inclusive_cut_off < self.min {
            state.insert_range(self.min, self.max, self.satisfactions.len());
            return CleanUp::Keep;
        }

        let mut opt_up: Option<usize> = None;
        let mut trimmed = false;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.minimum_of() {
                    break;
                } else {
                    if elem.maximum_of() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.minimum_of() > inclusive_cut_off {
                            break;
                        } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break;
                            } else {
                                if inclusive_cut_off + 1 <= elem.maximum_of() {
                                    // Only mutate; state reporting happens after
                                    // the loop so that any pending drain is applied
                                    // first, giving correct min/len values.
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off + 1);
                                    trimmed = true;
                                } else {
                                    opt_up = Some(index);
                                }
                                break;
                            }
                        }
                    }
                }
            } else {
                break;
            }
            if index < self.satisfactions.len() {
                index += 1usize
            } else {
                break;
            }
        }

        if let Some(up) = opt_up {
            if up + 1 == self.satisfactions.len() {
                // Every beta is at or below the cut-off; all future anti-join
                // queries carry positions strictly above it (frontier margin)
                // and can never overlap them. Drain even when the caller keeps
                // the entry alive for its alpha half: an emptied beta passes
                // alphas through exactly like the stale prefix scan did.
                self.satisfactions.clear();
                self.min = 0;
                self.max = 0;
                state.register_removed();
                CleanUp::CleanUp
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].minimum_of();
                state.register_modified();
                state.insert_range(self.min, self.max, self.satisfactions.len());
                CleanUp::Keep
            }
        } else if trimmed {
            // Trim-only: no drain, so satisfactions[0] is already the trimmed
            // element whose new minimum is inclusive_cut_off + 1.
            self.min = inclusive_cut_off + 1;
            state.register_modified();
            state.insert_range(self.min, self.max, self.satisfactions.len());
            CleanUp::Keep
        } else {
            state.register_nothing();
            CleanUp::Keep
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min, self.max, self.satisfactions.len())
    }
}

pub fn init_anti_satisfaction_sequence_beta() -> Box<dyn AntiSatisfactionSequenceBeta> {
    Box::new(AntiSatisfactionSequenceBetaData {
        satisfactions: vec![],
        min: 0,
        max: 0,
    })
}

fn insert_into_alpha_satisfaction(
    sats: &mut AntiSatisfactionSequenceAlphaData,
    ranges: Vec<TransmissionRange>,
) -> Vec<TransmissionRange> {
    insert_inner(
        &mut sats.satisfactions,
        &mut sats.min,
        &mut sats.max,
        ranges,
    )
}

fn insert_into_alpha_stashed(
    stash: &mut AntiSatisfactionSequenceAlphaData,
    ranges: Vec<TransmissionRange>,
) {
    let _ = insert_inner(&mut stash.stash, &mut 0, &mut 0, ranges);
}

/// Split ARRIVING ranges by the settled set: `(releasable now, to be stashed)`.
/// The set-shaped sibling of [`split_ranges_at`].
fn split_ranges_by_set(
    ranges: Vec<TransmissionRange>,
    settled: &[Intervals],
) -> (Vec<TransmissionRange>, Vec<TransmissionRange>) {
    let mut covered: Vec<Intervals> = ranges
        .iter()
        .map(|r| transmission_range_to_interval(r))
        .collect();
    // By start: the merge below walks both lists upward. `Intervals`' derived
    // order puts every `Literal` before every `Interval`, which parked the
    // settled part of a range arriving with a later single time point.
    covered.sort_by_key(|i| i.clone().minimum_of());
    let released = split_stash_by_set(&mut covered, settled);
    let to_tr = |v: Vec<Intervals>| -> Vec<TransmissionRange> {
        v.into_iter()
            .map(|i| i.intervals_to_transmission_ranges())
            .collect()
    };
    // `split_stash_by_set` leaves the UNcovered parts in `covered`
    (to_tr(released), to_tr(covered))
}

/// Release the parts of the stash covered by `settled`, keep the rest.
///
/// The set-shaped generalisation of [`split_stash_at`]: that one takes a single
/// bound and releases a prefix, this one takes sorted disjoint settled ranges
/// and releases every covered part, INCLUDING parts above a still-pending gap.
/// That is the whole point -- a straggler at tp 0 no longer withholds tp 500.
///
/// Both lists are sorted and disjoint, so this is a linear merge. It agrees with
/// `split_stash_at(c)` exactly when `settled == [Interval(0, c)]`.
fn split_stash_by_set(sats: &mut Vec<Intervals>, settled: &[Intervals]) -> Vec<Intervals> {
    if settled.is_empty() || sats.is_empty() {
        return vec![];
    }
    fn mk(a: usize, b: usize) -> Intervals {
        if a == b {
            Literal(a)
        } else {
            Interval(a, b)
        }
    }
    let mut released: Vec<Intervals> = Vec::new();
    let mut kept: Vec<Intervals> = Vec::new();
    // `settled` is scanned monotonically across the (sorted) stash entries.
    let mut hint = 0usize;
    for iv in sats.iter().copied() {
        let (mut lo, hi) = iv.flatten();
        while hint < settled.len() && settled[hint].maximum_of() < lo {
            hint += 1;
        }
        let mut j = hint;
        loop {
            if j >= settled.len() || settled[j].minimum_of() > hi {
                kept.push(mk(lo, hi));
                break;
            }
            let (slo, shi) = settled[j].flatten();
            if slo > lo {
                // pending run before the next settled range
                kept.push(mk(lo, slo - 1));
                lo = slo;
            }
            let cut = shi.min(hi);
            released.push(mk(lo, cut));
            if cut == hi {
                break;
            }
            lo = cut + 1;
            j += 1;
        }
    }
    *sats = kept;
    released
}

fn split_stash_at(sats: &mut Vec<Intervals>, inclusive_cut_off: usize) -> Vec<Intervals> {
    // Whole elements at or below the cut-off come off in one drain.
    let split = sats.partition_point(|interval| interval.maximum_of() <= inclusive_cut_off);
    let mut below: Vec<Intervals> = sats.drain(..split).collect();

    // The next element may straddle the cut-off (min <= cut-off < max) and is split.
    if let Some(first) = sats.first_mut() {
        let prev_low = first.minimum_of();
        if prev_low <= inclusive_cut_off {
            if prev_low == inclusive_cut_off {
                below.push(Literal(inclusive_cut_off))
            } else {
                below.push(Interval(prev_low, inclusive_cut_off))
            }
            *first = first.set_low(inclusive_cut_off + 1);
        }
    }

    below
}

fn split_ranges_at(
    ranges: Vec<TransmissionRange>,
    inclusive_cut_off: usize,
) -> (Vec<TransmissionRange>, Vec<TransmissionRange>) {
    let mut ranges = ranges;
    // Whole ranges at or below the cut-off come off in one drain.
    let split = ranges.partition_point(|range| range.end() <= inclusive_cut_off);
    let mut below: Vec<TransmissionRange> = ranges.drain(..split).collect();

    // The next range may straddle the cut-off (start <= cut-off < end) and is split.
    if let Some(first) = ranges.first_mut() {
        let prev_low = first.start();
        if prev_low <= inclusive_cut_off {
            if prev_low == inclusive_cut_off {
                below.push(Single(inclusive_cut_off));
            } else {
                below.push(Multiple(prev_low, inclusive_cut_off));
            }
            let new_low = inclusive_cut_off + 1;
            let new_up = first.end();
            *first = if new_low == new_up {
                Single(new_low)
            } else {
                Multiple(new_low, new_up)
            };
        }
    }

    (below, ranges)
}

#[cfg(test)]
mod settled_set_gate {
    use super::*;
    use crate::types::Intervals::{Interval, Literal};

    fn stash(v: &[(usize, usize)]) -> Vec<Intervals> {
        v.iter()
            .map(|&(a, b)| if a == b { Literal(a) } else { Interval(a, b) })
            .collect()
    }
    fn flat(v: &[Intervals]) -> Vec<(usize, usize)> {
        v.iter().map(|i| i.flatten()).collect()
    }

    /// GO/NO-GO (a): the set gate must AGREE with the prefix gate whenever the
    /// settled set happens to be a prefix. If these ever diverge, the set
    /// generalisation is not a generalisation.
    #[test]
    fn set_gate_agrees_with_prefix_gate_on_a_prefix() {
        for cut in 0..12usize {
            let mut a = stash(&[(0, 3), (5, 5), (7, 20)]);
            let mut b = a.clone();
            let via_prefix = split_stash_at(&mut a, cut);
            let via_set = split_stash_by_set(&mut b, &[Interval(0, cut)]);
            assert_eq!(flat(&via_prefix), flat(&via_set), "released differs at cut {cut}");
            assert_eq!(flat(&a), flat(&b), "kept differs at cut {cut}");
        }
    }

    /// GO/NO-GO (b): THE PAYOFF. A straggler at tp 0 leaves the prefix gate able
    /// to release nothing, while the set gate releases everything above the gap.
    /// This is the entire claim of set-shaped progress, in one assertion.
    #[test]
    fn a_straggler_blocks_the_prefix_gate_but_not_the_set_gate() {
        let alphas = [(0usize, 500usize)];

        // tp 0 is not settled, so the prefix gate's bound is 0 and it releases
        // at most tp 0 itself -- in practice nothing usable.
        let mut prefix_side = stash(&alphas);
        let released_prefix = split_stash_at(&mut prefix_side, 0);

        // the same knowledge as a SET: everything except tp 0 is settled
        let mut set_side = stash(&alphas);
        let released_set = split_stash_by_set(&mut set_side, &[Interval(1, 500)]);

        assert_eq!(flat(&released_prefix), vec![(0, 0)]);
        assert_eq!(flat(&released_set), vec![(1, 500)]);
        // and the pending part is exactly the straggler
        assert_eq!(flat(&set_side), vec![(0, 0)]);
    }

    /// Interior gaps are respected: released parts are exactly the covered ones.
    #[test]
    fn interior_gaps_split_the_release() {
        let mut s = stash(&[(5, 20)]);
        let released = split_stash_by_set(&mut s, &[Interval(6, 8), Interval(15, 16)]);
        assert_eq!(flat(&released), vec![(6, 8), (15, 16)]);
        assert_eq!(flat(&s), vec![(5, 5), (9, 14), (17, 20)]);
    }

    /// An empty settled set releases nothing and keeps everything.
    #[test]
    fn empty_settled_set_is_a_no_op() {
        let mut s = stash(&[(2, 4), (9, 9)]);
        let released = split_stash_by_set(&mut s, &[]);
        assert!(released.is_empty());
        assert_eq!(flat(&s), vec![(2, 4), (9, 9)]);
    }
}
