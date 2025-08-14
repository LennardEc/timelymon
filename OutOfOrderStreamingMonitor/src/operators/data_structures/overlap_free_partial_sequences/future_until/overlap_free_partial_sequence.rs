use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::fmt::{Debug};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::{variant_0_b, variant_0_inf, variant_a_b, variant_a_inf};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};

pub trait OverlapFreePartialSequencesFuture {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize);
    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>);
    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize>;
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
pub struct FutureSats0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSatsA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SearchableSats0 for FutureSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions.binary_search_by(|x| { if x.tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }
}

impl SearchableSatsA for FutureSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions.binary_search_by(|x| { if x.current_tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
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
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break
            }
        }

        if let Some(l_id) = lower_op { Some((l_id, self.satisfactions.len())) } else { None }
    }

    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.parked.is_empty() {
            return None
        }

        if let Intervals::Interval(lower, upper) = intervals {
            let mut lower_ind_opt = None;
            let mut upper_ind_opt = None;

            let lower = lower;
            for (index, x) in self.parked.iter().enumerate() {
                if x.prev_tp >= lower || x.current_tp >= lower  {
                    lower_ind_opt = Some(index);
                    break
                }
            }

            let upper = upper;
            for (index, x) in self.parked.iter().enumerate().rev() {
                if upper >= x.current_tp || upper >= x.prev_tp {
                    upper_ind_opt = Some(index);
                    break
                }
            }

            match (lower_ind_opt, upper_ind_opt) {
                (None, None) => None,
                (None, Some(x)) => Some((x, x)),
                (Some(x), None) => Some((x, x)),
                (Some(lower_index), Some(upper_index)) => {
                    if !(lower_index >= self.parked.len() || lower_index > upper_index) {
                        Some((lower_index, upper_index))
                    } else { None }
                }
            }
        } else { None }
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

pub fn init_overlap_free_partial_future(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.is_infinite() {
        if interval.get_raw_start() == 0 {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new()
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval
            })
        }
    } else {
        if interval.get_raw_start() == 0 {
            Box::new(BetaAlphaSequence0 {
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
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
}


impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0 {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_b::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_0_b::clean_up(self, frontier_tp, state)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize) {
        variant_0_b::get_beta_information(self, valuation)
    }

    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
        variant_0_b::get_all_information(self)
    }

    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize> {
        if let Some(tps) = tp { self.satisfactions.has_gap(tps) } else { None }
    }
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0Inf {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant(self, tps)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_inf::insert_beta_variant(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_0_inf::clean_up(self, frontier_tp, state)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize) {
        variant_0_inf::get_beta_information(self, valuation)
    }

    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
        variant_0_inf::get_all_information(self)
    }

    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize> {
        if let Some(tps) = tp { self.satisfactions.has_gap(tps) } else { None }
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceA {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_b::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_a_b::clean_up(self, frontier_tp, state)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize) {
        variant_a_b::get_beta_information(self, valuation)
    }

    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
        variant_a_b::get_all_information(self)
    }

    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize> {
        if let Some(tps) = tp { self.satisfactions.has_gap(tps) } else { None }
    }
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceAInf {
    fn insert_alpha(self: &mut Self, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant(self, tps, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_inf::insert_beta_variant(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::update_time_variant(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_a_inf::clean_up(self, frontier_tp, state)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize) {
        variant_a_inf::get_beta_information(self, valuation)
    }

    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>) {
        variant_a_inf::get_all_information(self)
    }

    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize> {
        if let Some(tps) = tp { self.satisfactions.has_gap(tps) } else { None }
    }
}