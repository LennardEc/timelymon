use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
    FutureSats0, FutureSatsA,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use std::cmp::Ordering;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;

pub trait OverlapFreePartialSequencesFuture {
    fn compute_sats(
        self: &mut Self,
        cut: &crate::types::SettledCut,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_alpha(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>>;
    /// `dead_below`: for a bounded interval, the first tp no verdict can reach
    /// any more (safe_cut_off at the cut); None for an unbounded one.
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
        state: &mut RangeStats,
    ) -> CleanUp;
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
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
        &self.current_tp == &other.current_tp
            && &self.prev_tp == &other.prev_tp
            && &self.lowest_out == &other.lowest_out
            && &self.highest_out == &other.highest_out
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
    /// Frontier-finality scan cursor: entries with tp below this were fully
    /// processed under final alpha data (see compute_beta_neg_0) and are
    /// skipped by the satisfaction scan. Lowered on beta inserts.
    pub(crate) scan_cursor: usize,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
}

fn get_info_all_0(subs: &HashMap<Vec<Constant>, FutureSats0>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, fut)| {
        info.push((
            fut.satisfactions.len(),
            fut.min_tp.unwrap_or(0),
            fut.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_0(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, FutureSats0>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let fut = &subs[&key];
    vec![(
        fut.satisfactions.len(),
        fut.min_tp.unwrap_or(0),
        fut.max_tp.unwrap_or(0),
    )]
}

fn get_info_all_a(subs: &HashMap<Vec<Constant>, FutureSatsA>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, fut)| {
        info.push((
            fut.satisfactions.len(),
            fut.min_tp.unwrap_or(0),
            fut.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_a(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, FutureSatsA>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let fut = &subs[&key];
    vec![(
        fut.satisfactions.len(),
        fut.min_tp.unwrap_or(0),
        fut.max_tp.unwrap_or(0),
    )]
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0A {
    fn compute_sats(
        self: &mut Self,
        cut: &crate::types::SettledCut,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::compute_beta(self, cut, obs_seq, stats)
    }

    fn insert_alpha(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant_0_b(self, tp);
        vec![]
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
        variant_0_b::insert_beta_variant_0_b(self, tuple, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_0_b::clean_up_0_b(self, frontier_tp, dead_below, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_min_tp(&mut self.subscribers)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequence0Inf {
    fn compute_sats(
        self: &mut Self,
        cut: &crate::types::SettledCut,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::compute_beta(self, cut, stats)
    }

    fn insert_alpha(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant_0_inf(self, tp);
        vec![]
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
        variant_0_inf::insert_beta_variant_0_inf(self, tuple, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_0_inf::clean_up_0_inf(self, frontier_tp, dead_below, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_min_tp(&mut self.subscribers)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, FutureSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAInf {
    fn compute_sats(
        self: &mut Self,
        cut: &crate::types::SettledCut,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::compute_beta(self, cut, obs_seq, stats)
    }

    fn insert_alpha(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant_a_inf(self, tp);
        vec![]
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
        variant_a_inf::insert_beta_variant_a_inf(self, tuple, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_a_inf::clean_up_a_inf(self, frontier_tp, dead_below, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_a_min_tp(&mut self.subscribers)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

impl OverlapFreePartialSequencesFuture for NegativeBetaAlphaSequenceAB {
    fn compute_sats(
        self: &mut Self,
        cut: &crate::types::SettledCut,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::compute_beta(self, cut, obs_seq, stats)
    }

    fn insert_alpha(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant_a_b(self, tp);
        vec![]
    }

    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
        variant_a_b::insert_beta_variant_a_b(self, tuple, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        dead_below: Option<usize>,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_a_b::clean_up_a_b(self, frontier_tp, dead_below, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        inner_past_a_min_tp(&mut self.subscribers)
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, FutureSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

pub fn init_overlap_free_future_neg_until(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.get_start() == 0 {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequence0Inf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                scan_cursor: 0,
            })
        } else {
            Box::new(NegativeBetaAlphaSequence0A {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        }
    } else {
        if interval.is_infinite() {
            Box::new(NegativeBetaAlphaSequenceAInf {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        } else {
            Box::new(NegativeBetaAlphaSequenceAB {
                satisfactions: AntiPartialSequence::empty(),
                subscribers: HashMap::default(),
                interval,
            })
        }
    }
}
