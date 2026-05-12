use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    inner_past_a_min_tp, inner_past_min_tp, PastSats0, PastSatsA,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use std::collections::HashMap;
use std::ops::Range;

pub trait OverlapFreePartialSequencesPast {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(
        self: &mut Self,
        tuple: Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn min_tp(self: &mut Self) -> Option<usize>;
}

pub fn init_overlap_free_partial_since(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesPast> {
    let is_infinite = interval.is_infinite();
    if interval.get_start() == 0 {
        if is_infinite {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
            })
        } else {
            Box::new(BetaAlphaSequence0 {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        }
    } else {
        if is_infinite {
            Box::new(BetaAlphaSequenceAInf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        }
    }
}

pub struct BetaAlphaSequence0 {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval,
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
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

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0 {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::insert_alpha_variant(self, tps, obs_seq, stats)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> (Valuation, Vec<Range<usize>>) {
        variant_0_b::insert_beta_variant(self, tuple, tp, obs_seq, stats)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_b::update_time_variant(self, obs_seq, relevant_range, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> CleanUp {
        variant_0_b::clean_up(self, frontier_tp, obs_seq, stats)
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

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0Inf {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_0_inf::insert_alpha_variant(self, tps, stats)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> (Valuation, Vec<Range<usize>>) {
        variant_0_inf::insert_beta_variant(self, tuple, tp, stats)
    }

    fn insert_time(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_range: Range<usize>,
        _tp: usize,
        _stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![]
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> CleanUp {
        variant_0_inf::clean_up(self, frontier_tp, stats)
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

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceA {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::insert_alpha_variant(self, tps, obs_seq, stats)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> (Valuation, Vec<Range<usize>>) {
        variant_a_b::insert_beta_variant(self, tuple, tp, obs_seq, stats)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::update_time_variant(self, obs_seq, relevant_range, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> CleanUp {
        variant_a_b::clean_up(self, frontier_tp, obs_seq, stats)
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

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceAInf {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::insert_alpha_variant(self, tps, obs_seq, stats)
    }

    fn insert_beta(
        self: &mut Self,
        tuple: Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> (Valuation, Vec<Range<usize>>) {
        variant_a_inf::insert_beta_variant(self, tuple, tp, obs_seq, stats)
    }

    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::update_time_variant(self, obs_seq, relevant_range, tp, stats)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> CleanUp {
        variant_a_inf::clean_up(self, frontier_tp, obs_seq, stats)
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
