use crate::operators::data_structures::runs::parked::{Parked, StretchBound};
use crate::operators::data_structures::runs::range_insert::SubscriberEntry;
use crate::operators::data_structures::runs::record::{check_runs, Stretch};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};

#[derive(Clone, Debug)]
pub struct FutureSats0 {
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct FutureSatsA {
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Parked<StretchBound>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SubscriberEntry for FutureSats0 {
    type Record = FutureSat0;
    type Bound = ();

    fn with_room(records: usize) -> Self {
        FutureSats0 { satisfactions: Vec::with_capacity(records), min_tp: None, max_tp: None }
    }

    fn runs_mut(&mut self) -> &mut Vec<FutureSat0> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        None
    }

    fn tps_mut(&mut self) -> (&mut Option<usize>, &mut Option<usize>) {
        (&mut self.min_tp, &mut self.max_tp)
    }
}

impl SubscriberEntry for FutureSatsA {
    type Record = FutureSatA;
    type Bound = StretchBound;

    fn with_room(records: usize) -> Self {
        FutureSatsA { satisfactions: Vec::with_capacity(records), parked: Parked::new(), min_tp: None, max_tp: None }
    }

    fn runs_mut(&mut self) -> &mut Vec<FutureSatA> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked<StretchBound>> {
        Some(&mut self.parked)
    }

    fn tps_mut(&mut self) -> (&mut Option<usize>, &mut Option<usize>) {
        (&mut self.min_tp, &mut self.max_tp)
    }
}

impl FutureSats0 {
    /// Asserts that the subscriber's runs are well-formed (see
    /// `check_runs`); `stretch` says whether a run's `seq` is the end of its
    /// alpha stretch.
    pub(crate) fn check(&self, stretch: Stretch) {
        check_runs(&self.satisfactions, stretch);
    }
}

impl FutureSatsA {
    /// Asserts that the subscriber's runs are well-formed (its parked list
    /// checks itself on every change).
    pub(crate) fn check(&self, stretch: Stretch) {
        check_runs(&self.satisfactions, stretch);
    }

    /// The earliest tp over the runs and the parked betas, computed exactly:
    /// run anchors ascend along the run list and the parked list ascends by
    /// tp. For callers that drop parked betas, since folding the survivors'
    /// minimum into `min_tp` can only lower it.
    pub(crate) fn exact_min_tp(&self) -> Option<usize> {
        self.satisfactions
            .first()
            .map(|s| s.prev_tp)
            .into_iter()
            .chain(self.parked.first().map(|(tp, _)| tp))
            .min()
    }
}

/// O(1) key-level fast-reject for the positive-until agenda. Given the
/// ceiling invariant (PO-U1: tp_ceiling >= every subscriber anchor —
/// FutureSat0.tp / FutureSatA.current_tp / parked FutureSeqA.tp), `true`
/// implies the bounded until band (`Band::UntilReach`) selects nothing for
/// Interval(lower, _): admission requires anchor >= lower (STRICT, no +1 —
/// unlike the past family's seq+1 connect). The emptiness arms are the
/// structures' own bail lines. The seq/upper break axis is deliberately
/// unused.
#[inline]
pub fn until_band_rejects(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    tp_ceiling: usize,
    lower: usize,
) -> bool {
    alpha_seq_empty || subscribers_empty || lower > tp_ceiling
}

/// The slot that matches `until_band_rejects`: every band that starts above
/// it is rejected, so a state that does not reject a band is filed at the
/// band's start or above, where the agenda's walk over the band finds it.
#[inline]
pub fn until_band_edge(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    tp_ceiling: usize,
) -> usize {
    if alpha_seq_empty || subscribers_empty {
        0
    } else {
        tp_ceiling
    }
}

#[cfg(test)]
mod relevant_search_tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSeqA;
    use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
        _maximum, _minimum,
    };
    use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord};
    use crate::types::Intervals;

    /// The bounded UNTIL band as the (first, last) pair the oracles answer.
    fn until<R: BetaRecord>(runs: &[R], iv: Intervals) -> Option<(usize, usize)> {
        let (lower, upper) = iv.flatten();
        band_span(runs, Band::UntilReach, lower, upper).map(|m| (m.first.run, m.last.run))
    }

    /// The unbounded UNTIL band as the (first, end) pair the oracles answer.
    fn until_open<R: BetaRecord>(runs: &[R], iv: Intervals) -> Option<(usize, usize)> {
        let (lower, upper) = iv.flatten();
        band_span(runs, Band::UntilOpen, lower, upper).map(|m| (m.first.run, m.last.run + 1))
    }

    // Pre-conversion linear scans, kept verbatim as oracles.
    fn oracle_sats_0(sats: &[FutureSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate() {
            if upper + 1 < sat.seq {
                break;
            }
            if sat.tp < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    fn oracle_sats_a(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = intervals.flatten();
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate() {
            if upper + 1 < sat.seq {
                break;
            }
            if sat.current_tp < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    fn oracle_inf(tps: &[usize], lower: usize) -> Option<usize> {
        for (ind, tp) in tps.iter().enumerate() {
            if *tp >= lower || *tp + 1 == lower {
                return Some(ind);
            }
        }
        None
    }

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) as usize
        }
    }

    // Ascending tps with seq <= tp per entry (the invariant the prefix-skip proof
    // uses; maintained by construction, merge, and unpark).
    fn gen_runs(lcg: &mut Lcg) -> Vec<(usize, usize)> {
        let n = lcg.next() % 8;
        let mut tp = lcg.next() % 3;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let seq = tp.saturating_sub(lcg.next() % 6);
            out.push((tp, seq));
            tp += 1 + lcg.next() % 4;
        }
        out
    }

    #[test]
    fn converted_searches_match_linear_oracles() {
        let mut lcg = Lcg(0xbead);
        for _ in 0..600 {
            let runs = gen_runs(&mut lcg);
            let max_tp = runs.last().map(|r| r.0).unwrap_or(0);

            let sats0: Vec<FutureSat0> = runs
                .iter()
                .map(|&(tp, seq)| FutureSat0 { tp, seq, lowest_out: 0, highest_out: 0 })
                .collect();
            let satsa: Vec<FutureSatA> = runs
                .iter()
                .map(|&(tp, seq)| FutureSatA {
                    prev_tp: seq,
                    current_tp: tp,
                    seq,
                    lowest_out: 0,
                    highest_out: 0,
                })
                .collect();
            let seqsa: Vec<FutureSeqA> =
                runs.iter().map(|&(tp, seq)| FutureSeqA { tp, seq }).collect();
            let tps: Vec<usize> = runs.iter().map(|r| r.0).collect();

            for lower in 0..=max_tp + 3 {
                for upper in lower..=max_tp + 3 {
                    for iv in [Intervals::Interval(lower, upper), Intervals::Literal(lower)] {
                        assert_eq!(oracle_sats_0(&sats0, iv), until(&sats0, iv));
                        assert_eq!(oracle_sats_a(&satsa, iv), until(&satsa, iv));
                        assert_eq!(
                            oracle_inf(&tps, iv.minimum_of()).map(|l| (l, satsa.len())),
                            until_open(&satsa, iv)
                        );
                        assert_eq!(
                            oracle_inf(&tps, iv.minimum_of()).map(|l| (l, seqsa.len())),
                            until_open(&seqsa, iv)
                        );
                    }
                }
            }
        }
    }

    // PO-U2/PO-U3 property grid for the until agenda predicate: a rejecting
    // ceiling must make all three finite selectors answer None (admission is
    // anchor >= lower, strict), and a non-rejecting one must satisfy the
    // superset lemma edge >= lower. Stale-HIGH ceilings must stay sound.
    #[test]
    fn until_band_predicate_properties() {
        let mut lcg = Lcg(0x0b71);
        for _ in 0..600 {
            let runs = gen_runs(&mut lcg);
            let bound = runs.iter().map(|&(tp, _)| tp).max().unwrap_or(0) + 3;
            let exact_ceiling = runs.iter().map(|&(tp, _)| tp).max().unwrap_or(0);
            let stale_high = exact_ceiling + (lcg.next() % 5);

            let sats0: Vec<FutureSat0> = runs
                .iter()
                .map(|&(tp, seq)| FutureSat0 { tp, seq, lowest_out: 0, highest_out: 0 })
                .collect();
            let satsa: Vec<FutureSatA> = runs
                .iter()
                .map(|&(tp, seq)| FutureSatA {
                    prev_tp: tp,
                    current_tp: tp,
                    seq,
                    lowest_out: 0,
                    highest_out: 0,
                })
                .collect();
            let seqsa: Vec<FutureSeqA> =
                runs.iter().map(|&(tp, seq)| FutureSeqA { tp, seq }).collect();

            for ceiling in [exact_ceiling, stale_high] {
                for lower in 0..=bound {
                    for subs_empty in [false, true] {
                        let rejects =
                            until_band_rejects(runs.is_empty(), subs_empty, ceiling, lower);
                        if rejects && !runs.is_empty() && !subs_empty {
                            for upper in lower..=bound {
                                let iv = Intervals::Interval(lower, upper);
                                assert_eq!(until(&sats0, iv), None);
                                assert_eq!(until(&satsa, iv), None);
                                assert_eq!(until(&seqsa, iv), None);
                            }
                        }
                        if !rejects {
                            assert!(
                                until_band_edge(runs.is_empty(), subs_empty, ceiling) >= lower,
                                "superset lemma: edge >= lower when not rejected"
                            );
                        }
                    }
                }
            }
        }
    }
}
