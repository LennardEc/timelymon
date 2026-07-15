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
}
