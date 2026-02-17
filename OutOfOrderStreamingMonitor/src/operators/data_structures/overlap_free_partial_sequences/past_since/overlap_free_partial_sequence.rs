use std::cmp::{max, min, Ordering};
use std::collections::HashMap;
use std::fmt::{Debug};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::{variant_0_b, variant_0_inf, variant_a_b, variant_a_inf};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{PartialSequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatBounds;
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};

pub trait OverlapFreePartialSequencesPast {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp;
    fn min_tp(self: &mut Self) -> Option<usize>;
}

pub trait SearchableSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

pub trait SearchableSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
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
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl PastSatBounds for PastSat0 {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}

impl PastSatBounds for PastSatA {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}

fn _minimum(_min: &mut Option<usize>, val: usize) {
    let new = match _min { None => {val} Some(x) => {min(*x, val)} };
    *_min = Some(new);
}

fn _maximum(_max: &mut Option<usize>, val: usize) {
    let new = match _max { None => {val} Some(x) => {max(*x, val)} };
    *_max = Some(new);
}

#[inline]
fn equal_or_adjacent(connect: usize, connected: usize) -> bool {
    connect == connected || connect+1 == connected
}


impl SearchableSats0 for PastSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }
        match intervals {
            Intervals::Literal(lower) => {
                for (ind, sat) in self.satisfactions.iter().enumerate() {
                    if sat.tp > lower { break }
                    if equal_or_adjacent(sat.highest_out, lower) {
                        return Some((ind, ind));
                    }
                }
                None
            }
            Intervals::Interval(lower, upper) => {
                let mut start: Option<usize> = None;
                let mut end: Option<usize> = None;
                for (ind, sat) in self.satisfactions.iter().enumerate() {
                    if upper < sat.tp { break }
                    if sat.highest_out+1 < lower { continue }
                    _minimum(&mut start, ind);
                    _maximum(&mut end, ind);
                }
                match (start, end) {
                    (None, None) => None,
                    (None, x) | (x, None) => x.map(|idx| (idx, idx)),
                    (Some(l), Some(u)) => Some((l, u))
                }
            }
        }
    }
}

impl SearchableSatsA for PastSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }

        match intervals {
            Intervals::Literal(lower) => {
                for (ind, sat) in self.satisfactions.iter().enumerate() {
                    if sat.current_tp > lower { break }
                    if equal_or_adjacent(sat.highest_out, lower) {
                        return Some((ind, ind));
                    }
                }
                None
            }
            Intervals::Interval(lower, upper) => {
                let mut start: Option<usize> = None;
                let mut end: Option<usize> = None;
                for (ind, sat) in self.satisfactions.iter().enumerate() {
                    if upper < sat.current_tp { break }
                    if sat.highest_out+1 < lower { continue }
                    _minimum(&mut start, ind);
                    _maximum(&mut end, ind);

                }
                match (start, end) {
                    (None, None) => None,
                    (None, x) | (x, None) => x.map(|idx| (idx, idx)),
                    (Some(l), Some(u)) => Some((l, u))
                }
            }
        }
    }

    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.parked.is_empty() { return None }

        match intervals {
            Intervals::Literal(lower) => {
                for (ind, sat) in self.parked.iter().enumerate() {
                    if sat.current_tp > lower { break }
                    if equal_or_adjacent(sat.highest_out, lower) {
                        return Some((ind, ind));
                    }
                }
                None
            }
            Intervals::Interval(lower, upper) => {
                let mut start: Option<usize> = None;
                let mut end: Option<usize> = None;
                for (ind, sat) in self.parked.iter().enumerate() {
                    if upper < sat.current_tp { break }
                    if sat.highest_out+1 < lower { continue }
                    _minimum(&mut start, ind);
                    _maximum(&mut end, ind);

                }
                match (start, end) {
                    (None, None) => None,
                    (None, x) | (x, None) => x.map(|idx| (idx, idx)),
                    (Some(l), Some(u)) => Some((l, u))
                }
            }
        }
    }

    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }
        let mut lower_op = None;
        let lower = intervals.minimum_of();
        for (ind, p) in self.satisfactions.iter().enumerate() {
            let connect_tp = p.current_tp >= lower || p.current_tp+1 == lower;
            let connect_seq = p.highest_seq >= lower || p.highest_seq+1 == lower;
            if connect_tp || connect_seq { lower_op = Some(ind); break }
        }

        if let Some(l_id) = lower_op { Some((l_id, self.satisfactions.len())) } else { None }
    }

    fn relevant_sats_parked_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.parked.is_empty() { return None }
        let mut lower_op = None;
        let lower = intervals.minimum_of();
        for (ind, p) in self.parked.iter().enumerate() {
            let connect_tp = p.current_tp >= lower || p.current_tp+1 == lower;
            let connect_seq = p.highest_seq >= lower || p.highest_seq+1 == lower;
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break
            }
        }

        if let Some(l_id) = lower_op { Some((l_id, self.parked.len())) } else { None }
    }
}

#[test]
fn t() {
    let mut past_sats = PastSatsA {
        satisfactions: vec![PastSatA { prev_tp: 0, current_tp: 1, lowest_seq: 1, lowest_out: 1, highest_seq: 1, highest_out: 1, init: true }],
        parked: vec![],
        min_tp: Some(0),
        max_tp: Some(1),
    };

    /*println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Literal(2)));
    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Interval(2, 5)));


    println!("{:?}", past_sats.relevant_sats_a_inf(Intervals::Literal(3)));
    println!("{:?}", past_sats.relevant_sats_a_inf(Intervals::Interval(3, 5)));*/



    let mut past_sats = PastSatsA {
        satisfactions: vec![
            PastSatA { prev_tp: 1, current_tp: 1, lowest_seq: 1, lowest_out: 1, highest_seq: 1, highest_out: 1, init: true },
            PastSatA { prev_tp: 3, current_tp: 3, lowest_seq: 3, lowest_out: 3, highest_seq: 3, highest_out: 3, init: true }
        ],
        parked: vec![],
        min_tp: Some(1),
        max_tp: Some(3),
    };

    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Literal(2)));
    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Interval(2, 5)));


    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Literal(3)));
    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Interval(3, 5)));

    println!("{:?}", past_sats.relevant_sats_a_b(Intervals::Interval(1, 5)));
}

pub fn init_overlap_free_partial_since(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesPast> {
    let is_infinite = interval.is_infinite();
    if interval.get_raw_start() == 0 {
        if is_infinite {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new()
            })
        } else {
            Box::new(BetaAlphaSequence0 {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval
            })
        }
    } else {
        if is_infinite {
            Box::new(BetaAlphaSequenceAInf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval
            })
        }
    }
}

pub struct BetaAlphaSequence0 {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0 {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_b::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
        variant_0_b::clean_up(self, frontier_tp, obs_seq, stats)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_min_tp(&mut self.subscribers) }
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0Inf {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant(self, tps)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_inf::insert_beta_variant(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
        variant_0_inf::clean_up(self, frontier_tp, stats)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_min_tp(&mut self.subscribers) }
}

fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}



pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceA {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_b::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
        variant_a_b::clean_up(self, frontier_tp, obs_seq, stats)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_a_min_tp(&mut self.subscribers) }
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceAInf {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_inf::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp {
        variant_a_inf::clean_up(self, frontier_tp, obs_seq, stats)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_a_min_tp(&mut self.subscribers) }
}

fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}