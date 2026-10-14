use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
    _maximum, _minimum,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::types::Intervals;

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSats0 {
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSatsA {
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSeqA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl FutureSatsA {
    /// The earliest tp over the runs and the parked betas, computed exactly:
    /// run anchors ascend along the run list and `parked` is sorted by tp.
    /// For callers that drop parked betas, since folding the survivors'
    /// minimum into `min_tp` can only lower it.
    pub(crate) fn exact_min_tp(&self) -> Option<usize> {
        self.satisfactions
            .first()
            .map(|s| s.prev_tp)
            .into_iter()
            .chain(self.parked.first().map(|p| p.tp))
            .min()
    }
}

/// O(1) key-level fast-reject for the positive-until agenda. Given the
/// ceiling invariant (PO-U1: tp_ceiling >= every subscriber anchor —
/// FutureSat0.tp / FutureSatA.current_tp / parked FutureSeqA.tp), `true`
/// implies relevant_sats_0 / relevant_sats_a / relevant_seqs_a below all
/// return None for Interval(lower, _): admission requires anchor >= lower
/// (STRICT, no +1 — the future selectors' `sat.tp < lower` skip, unlike the
/// past family's seq+1 connect). The emptiness arms are the structures' own
/// bail lines. The seq/upper break axis is deliberately unused.
#[inline]
pub fn until_band_rejects(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    tp_ceiling: usize,
    lower: usize,
) -> bool {
    alpha_seq_empty || subscribers_empty || lower > tp_ceiling
}

/// Index slot matching until_band_rejects: an E such that every query with
/// `lower > E` is rejected. Contract (PO-U3): !reject(l, _) => edge >= l.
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

pub fn relevant_sats_0(sats: &[FutureSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    // Runs are sorted by tp and keep seq <= tp, so entries with tp < lower can
    // never trigger the `upper + 1 < seq` break (seq <= tp < lower <= upper + 1):
    // skip the leading prefix with a binary search.
    let first = sats.partition_point(|sat| sat.tp < lower);

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate().skip(first) {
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

pub fn relevant_sats_a(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = intervals.flatten();

    // Runs are sorted by current_tp and keep seq <= current_tp, so entries with
    // current_tp < lower can never trigger the `upper + 1 < seq` break: skip the
    // leading prefix with a binary search.
    let first = sats.partition_point(|sat| sat.current_tp < lower);

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate().skip(first) {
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

pub fn relevant_seqs_a(sats: &[FutureSeqA], intervals: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = intervals.flatten();
    let upper_succ = upper + 1;

    // `parked` is inserted solely via `insert_into_park` (sorted by `tp`) and every
    // entry keeps `seq <= tp`, so entries with `tp < lower` can never trigger the
    // `upper + 1 < seq` break: skip the leading prefix with a binary search.
    let first = sats.partition_point(|sat| sat.tp < lower);

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate().skip(first) {
        if upper_succ < sat.seq {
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

pub fn relevant_sats_inf(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = intervals.minimum_of();
    // connect ⇔ current_tp + 1 >= lower; current_tp is ascending, so the first
    // connected entry is a partition point.
    let first = sats.partition_point(|p| p.current_tp + 1 < lower);
    if first < sats.len() {
        Some((first, sats.len()))
    } else {
        None
    }
}

pub fn relevant_seqs_inf(sats: &[FutureSeqA], intervals: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = intervals.minimum_of();
    // connect ⇔ tp + 1 >= lower; parked entries are sorted by tp, so the first
    // connected entry is a partition point.
    let first = sats.partition_point(|p| p.tp + 1 < lower);
    if first < sats.len() {
        Some((first, sats.len()))
    } else {
        None
    }
}

#[cfg(test)]
mod relevant_search_tests {
    use super::*;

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
                        assert_eq!(oracle_sats_0(&sats0, iv), relevant_sats_0(&sats0, iv));
                        assert_eq!(oracle_sats_a(&satsa, iv), relevant_sats_a(&satsa, iv));
                        assert_eq!(
                            oracle_inf(&tps, iv.minimum_of()).map(|l| (l, satsa.len())),
                            relevant_sats_inf(&satsa, iv)
                        );
                        assert_eq!(
                            oracle_inf(&tps, iv.minimum_of()).map(|l| (l, seqsa.len())),
                            relevant_seqs_inf(&seqsa, iv)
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
                                assert_eq!(relevant_sats_0(&sats0, iv), None);
                                assert_eq!(relevant_sats_a(&satsa, iv), None);
                                assert_eq!(relevant_seqs_a(&seqsa, iv), None);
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
