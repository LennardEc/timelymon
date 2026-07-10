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

pub fn relevant_sats_a(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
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
    let mut lower_op = None;
    let lower = intervals.minimum_of();
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.current_tp >= lower || p.current_tp + 1 == lower;
        if connect_tp {
            lower_op = Some(ind);
            break;
        }
    }
    if let Some(l_id) = lower_op {
        Some((l_id, sats.len()))
    } else {
        None
    }
}

pub fn relevant_seqs_inf(sats: &[FutureSeqA], intervals: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let mut lower_op = None;
    let lower = intervals.minimum_of();
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.tp >= lower || p.tp + 1 == lower;
        if connect_tp {
            lower_op = Some(ind);
            break;
        }
    }
    if let Some(l_id) = lower_op {
        Some((l_id, sats.len()))
    } else {
        None
    }
}
