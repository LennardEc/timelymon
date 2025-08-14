use std::cmp::{Ordering};
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::{variant_0_b, variant_0_inf, variant_a_b, variant_a_inf};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub trait OverlapFreePartialSequencesPast {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_alpha(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut RangeStats) -> CleanUp;
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn get_beta_information(self: &mut Self, valuation: Valuation) -> (usize, usize, usize);
    fn get_alpha_information(self: &mut Self) -> (Vec<usize>, Vec<usize>, Vec<usize>);
    fn get_pseq_information(self: &mut Self, tp: Option<usize>) -> Option<usize>;
}

pub struct NegativeBetaAlphaSequence0Inf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval
}


#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSats0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) beta_satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug)]
pub struct PastSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize
}

impl PartialEq<Self> for PastSat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for PastSat0 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for PastSat0 {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}


#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSatsA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) beta_satisfactions: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug, Copy)]
pub struct PastSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
}

impl PartialEq<Self> for PastSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp && &self.prev_tp == &other.prev_tp && &self.highest_out == &other.highest_out
    }
}

impl PartialOrd<Self> for PastSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for PastSatA {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

pub fn init_overlap_free_partial_neg_since(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesPast> {
    if interval.get_raw_start() == 0 {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequence0Inf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::new()
            })
        } else {
            Box::new(NegativeBetaAlphaSequence0A {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        }
    } else {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequenceAInf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        } else {
            Box::new(NegativeBetaAlphaSequenceAB {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        }
    }
}


impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0Inf {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::compute_beta(self, alpha_frontier)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant_0_inf(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_inf::insert_beta_variant_0_inf(self, tuple, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, state: &mut RangeStats) -> CleanUp {
        variant_0_inf::clean_up_0_inf(self, frontier_tp, state)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_min_tp(&mut self.subscribers) }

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

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0A {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant_0_b(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_b::insert_beta_variant_0_b(self, tuple, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut RangeStats) -> CleanUp {
        variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq, state)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_min_tp(&mut self.subscribers) }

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

fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAB {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant_a_b(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_b::insert_beta_variant_a_b(self, tuple, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut RangeStats) -> CleanUp {
        variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq, state)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_a_min_tp(&mut self.subscribers) }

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

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAInf {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant_a_inf(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_inf::insert_beta_variant_a_inf(self, tuple, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut RangeStats) -> CleanUp {
        variant_a_inf::clean_up_a_inf(self, frontier_tp, obs_seq, state)
    }

    fn min_tp(self: &mut Self) -> Option<usize> { inner_past_a_min_tp(&mut self.subscribers) }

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

fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}