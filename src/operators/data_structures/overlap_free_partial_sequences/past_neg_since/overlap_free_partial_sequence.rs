use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    PastSats0, PastSatsA,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;

pub trait OverlapFreePartialSequencesPast {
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
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut RangeStats,
    ) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn min_tp(self: &mut Self) -> Option<usize>;
}

pub struct NegativeBetaAlphaSequence0Inf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    /// Frontier-finality scan cursor: entries with max(tp, highest_out)
    /// below this are permanently alpha-hole-capped (see compute_beta_neg_0)
    /// and skipped by the satisfaction scan. Lowered on beta inserts.
    pub(crate) scan_cursor: usize,
}

pub struct NegativeBetaAlphaSequence0A {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAB {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

pub struct NegativeBetaAlphaSequenceAInf {
    pub(crate) satisfactions: AntiPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

fn get_info_all_0(subs: &HashMap<Vec<Constant>, PastSats0>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, past)| {
        info.push((
            past.satisfactions.len(),
            past.min_tp.unwrap_or(0),
            past.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_0(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, PastSats0>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let past = &subs[&key];
    vec![(
        past.satisfactions.len(),
        past.min_tp.unwrap_or(0),
        past.max_tp.unwrap_or(0),
    )]
}

fn get_info_all_a(subs: &HashMap<Vec<Constant>, PastSatsA>) -> Vec<(usize, usize, usize)> {
    let mut info = Vec::with_capacity(subs.len());
    subs.iter().for_each(|(_, past)| {
        info.push((
            past.satisfactions.len(),
            past.min_tp.unwrap_or(0),
            past.max_tp.unwrap_or(0),
        ))
    });
    info
}

fn get_info_one_a(
    key: Vec<Constant>,
    subs: &HashMap<Vec<Constant>, PastSatsA>,
) -> Vec<(usize, usize, usize)> {
    if !subs.contains_key(&key) {
        return vec![];
    }
    let past = &subs[&key];
    vec![(
        past.satisfactions.len(),
        past.min_tp.unwrap_or(0),
        past.max_tp.unwrap_or(0),
    )]
}

pub fn init_overlap_free_partial_neg_since(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesPast> {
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

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0Inf {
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
        _obs_seq: &mut ObservationSequence,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_0_inf::clean_up_0_inf(self, frontier_tp, state)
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
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequence0A {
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
        obs_seq: &mut ObservationSequence,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_0_b::clean_up_0_b(self, frontier_tp, obs_seq, state)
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
}

fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAB {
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
        obs_seq: &mut ObservationSequence,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_a_b::clean_up_a_b(self, frontier_tp, obs_seq, state)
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
}

impl OverlapFreePartialSequencesPast for NegativeBetaAlphaSequenceAInf {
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
        obs_seq: &mut ObservationSequence,
        state: &mut RangeStats,
    ) -> CleanUp {
        variant_a_inf::clean_up_a_inf(self, frontier_tp, obs_seq, state)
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
}

fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}
