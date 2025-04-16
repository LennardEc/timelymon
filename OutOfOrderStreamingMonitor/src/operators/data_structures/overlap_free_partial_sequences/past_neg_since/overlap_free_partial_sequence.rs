use std::cmp::{min, Ordering};
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::{variant_0_b, variant_a_b, variant_a_inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::variant_0_inf::{clean_up_0_inf, compute_beta, compute_beta_subset, insert_alpha_variant_0_inf, insert_beta_variant_0_inf};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub trait OverlapFreePartialSequencesPast {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn compute_beta(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence, beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_alpha(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn contains_tp(self: &mut Self, tp: usize) -> bool;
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
    pub(crate) beta_satisfactions_sat_0: Vec<PastSat0>,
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
    pub(crate) beta_satisfactions_sat_a: Vec<PastSatA>,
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
        compute_beta(self, alpha_frontier)
    }

    fn compute_beta(self: &mut Self, alpha_frontier: usize, _obs_seq: &mut ObservationSequence, beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        compute_beta_subset(self, alpha_frontier, beta_updates)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        insert_alpha_variant_0_inf(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        insert_beta_variant_0_inf(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        clean_up_0_inf(self, frontier_tp)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_0.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.tp)) } else { minimum = Some(sat.tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0A {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn compute_beta(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence, _beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant_0_b(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_b::insert_beta_variant_0_b(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_0.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.tp)) } else { minimum = Some(sat.tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAB {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn compute_beta(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence, _beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant_a_b(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_b::insert_beta_variant_a_b(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_a.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.prev_tp)) } else { minimum = Some(sat.prev_tp) }
            }

            if let Some(sat) = past.parked.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.current_tp)) } else { minimum = Some(sat.current_tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAInf {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn compute_beta(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence, _beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::compute_beta(self, alpha_frontier, obs_seq)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant_a_inf(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_a_inf::insert_beta_variant_a_inf(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        variant_a_inf::clean_up_a_inf(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_a.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.prev_tp)) } else { minimum = Some(sat.prev_tp) }
            }

            if let Some(sat) = past.parked.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.current_tp)) } else { minimum = Some(sat.current_tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}