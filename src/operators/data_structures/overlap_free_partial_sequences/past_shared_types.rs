use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
    _maximum, _minimum,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatBounds;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::Intervals;
use std::collections::HashMap;

pub fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

pub fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSats0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSatsA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSeqA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl PastSatBounds for PastSat0 {
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}

impl PastSatBounds for PastSatA {
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}

pub fn relevant_sats_0(sats: &[PastSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate() {
        if upper < sat.tp {
            break;
        }
        if sat.seq + 1 < lower {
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

pub fn relevant_sats_a(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate() {
        if upper < sat.current_tp {
            break;
        }
        if sat.seq + 1 < lower {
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

pub fn relevant_seqs_a(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    let mut start: Option<usize> = None;
    let mut end: Option<usize> = None;
    for (ind, sat) in sats.iter().enumerate() {
        if upper < sat.tp {
            break;
        }
        if sat.seq + 1 < lower {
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

pub fn relevant_sats_inf(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = relevant_range.minimum_of();
    let mut lower_op = None;
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.current_tp >= lower || p.current_tp + 1 == lower;
        let connect_seq = p.seq >= lower || p.seq + 1 == lower;
        if connect_tp || connect_seq {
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

pub fn relevant_seqs_inf(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = relevant_range.minimum_of();
    let mut lower_op = None;
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.tp >= lower || p.tp + 1 == lower;
        let connect_seq = p.seq >= lower || p.seq + 1 == lower;
        if connect_tp || connect_seq {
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
