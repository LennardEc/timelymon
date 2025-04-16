use std::cmp::{min, Ordering};
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::{variant_0_b, variant_0_inf, variant_a_b, variant_a_inf};
use crate::operators::data_structures::shared_functionalities::min_tp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub trait OverlapFreePartialSequencesFuture {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn compute_beta(self: &mut Self, alpha_frontier: usize, obs_seq: &mut ObservationSequence, beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_alpha(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, min_gap: Option<&usize>, obs_seq: &mut ObservationSequence) -> bool;
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
    fn contains_tp(self: &mut Self, tp: usize) -> bool;
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSats0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSatsA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}


#[derive(Hash, Eq, Clone, Debug)]
pub struct FutureSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
}

impl PartialEq<Self> for FutureSat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for FutureSat0 {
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

impl Ord for FutureSat0 {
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



#[derive(Hash, Eq, Clone, Debug, Copy)]
pub struct FutureSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,

}

impl PartialEq<Self> for FutureSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp && &self.prev_tp == &other.prev_tp && &self.lowest_out == &other.lowest_out && &self.highest_out == &other.highest_out
    }
}

impl PartialOrd<Self> for FutureSatA {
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

impl Ord for FutureSatA {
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


pub struct NegativeBetaAlphaSequence0Inf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0A {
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

    fn clean_up(self: &mut Self, frontier_tp: usize, _min_gap: Option<&usize>, obs_seq: &mut ObservationSequence) -> bool {
        variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut min_opt: Option<usize> = None;
        self.subscribers.iter().for_each(|(_,v)| {
            if let Some(beta) = v.satisfactions_sat_0.get(0) {
                min_opt = min_tp(min_opt, beta.tp);
            }
        });
        min_opt
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0Inf {
    fn compute_sats(self: &mut Self, alpha_frontier: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::compute_beta(self, alpha_frontier)
    }

    fn compute_beta(self: &mut Self, alpha_frontier: usize, _obs_seq: &mut ObservationSequence, beta_updates: Vec<Valuation>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::compute_beta_subset(self, alpha_frontier, beta_updates)
    }

    fn insert_alpha(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant_0_inf(self, tp); vec![]
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, _obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        variant_0_inf::insert_beta_variant_0_inf(self, tuple, tp)
    }

    fn insert_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_range: Range<usize>, _tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> { vec![] }

    fn clean_up(self: &mut Self, frontier_tp: usize, min_gap: Option<&usize>, _obs_seq: &mut ObservationSequence) -> bool {
        variant_0_inf::clean_up_0_inf(self, frontier_tp, min_gap)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut min_opt: Option<usize> = None;
        self.subscribers.iter().for_each(|(_,v)| {
            if let Some(beta) = v.satisfactions_sat_0.get(0) {
                min_opt = min_tp(min_opt, beta.tp);
            }
        });
        min_opt
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAInf {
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

    fn clean_up(self: &mut Self, frontier_tp: usize, min_gap: Option<&usize>, obs_seq: &mut ObservationSequence) -> bool {
        variant_a_inf::clean_up_a_inf(self, frontier_tp, min_gap, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut min_opt = None;
        self.subscribers.iter().for_each(|(_, beta)| {
            let parked_min = if let Some(b) = beta.parked.get(0) {Some(b.prev_tp)} else { None };
            let subs_min = if let Some(b) = beta.satisfactions_sat_a.get(0) {Some(b.prev_tp)} else { None };
            min_opt = match (parked_min, subs_min) {
                (Some(x), Some(y)) => Some(min(x,y)),
                (Some(x), None) | (None, Some(x)) => Some(x),
                _ => None
            };
        });
        min_opt
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAB {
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

    fn clean_up(self: &mut Self, frontier_tp: usize, _min_gap: Option<&usize>, obs_seq: &mut ObservationSequence) -> bool {
        variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut min_opt = None;
        self.subscribers.iter().for_each(|(_, beta)| {
            let parked_min = if let Some(b) = beta.parked.get(0) {Some(b.prev_tp)} else { None };
            let subs_min = if let Some(b) = beta.satisfactions_sat_a.get(0) {Some(b.prev_tp)} else { None };
            min_opt = match (parked_min, subs_min) {
                (Some(x), Some(y)) => Some(min(x,y)),
                (Some(x), None) | (None, Some(x)) => Some(x),
                _ => None
            };
        });
        min_opt
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool { self.satisfactions.contains(tp) }
}



pub fn init_overlap_free_future_neg_until(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.get_raw_start() == 0 {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequence0Inf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::new(),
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
