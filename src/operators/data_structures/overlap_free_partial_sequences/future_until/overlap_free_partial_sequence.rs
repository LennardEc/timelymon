use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
    FutureSats0, FutureSatsA,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::{
    variant_0_b, variant_0_inf, variant_a_b, variant_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{TransmissionRange, Valuation};
use std::collections::HashMap;
use std::ops::Range;

pub trait OverlapFreePartialSequencesFuture {
    fn insert_alpha(
        self: &mut Self,
        tps: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(
        self: &mut Self,
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>>;
    fn insert_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_range: Range<usize>,
        tp: usize,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    /// End-of-stream pass: convert parked betas whose anchor windows are
    /// resolvable against the now-final ObservationSequence and return their
    /// verdict ranges. Called by the operator exactly once, when every input
    /// frontier is empty, right before the capability is dropped. Must be a
    /// no-op for state without parked entries and must never re-emit ranges.
    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp;
    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)>;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
}

pub fn init_overlap_free_partial_future(
    interval: TimeInterval,
) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.is_infinite() {
        if interval.get_start() == 0 {
            Box::new(BetaAlphaSequence0Inf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
            })
        } else {
            Box::new(BetaAlphaSequenceAInf {
                satisfactions: PartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
            })
        }
    } else {
        if interval.get_start() == 0 {
            Box::new(BetaAlphaSequence0 {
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
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval,
}

pub struct BetaAlphaSequence0Inf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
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

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0 {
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
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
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

    fn flush_parked(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![] // the 0-variants have no parked state
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_0_b::clean_up(self, frontier_tp, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0Inf {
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
        tuple: &Valuation,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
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

    fn flush_parked(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        vec![] // the 0-variants have no parked state
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_0_inf::clean_up(self, frontier_tp, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_0(k, &self.subscribers)
        } else {
            get_info_all_0(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
}

pub struct BetaAlphaSequenceAInf {
    pub(crate) satisfactions: PartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceA {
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
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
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

    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_b::flush_parked(self, obs_seq, stats)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_a_b::clean_up(self, frontier_tp, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceAInf {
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
        tuple: &Valuation,
        tp: usize,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<Range<usize>> {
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

    fn flush_parked(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        stats: &mut RangeStats,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        variant_a_inf::flush_parked(self, obs_seq, stats)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, state: &mut RangeStats) -> CleanUp {
        variant_a_inf::clean_up(self, frontier_tp, state)
    }

    fn get_information(self: &mut Self, keys: Option<Vec<Constant>>) -> Vec<(usize, usize, usize)> {
        if let Some(k) = keys {
            get_info_one_a(k, &self.subscribers)
        } else {
            get_info_all_a(&self.subscribers)
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        self.satisfactions.has_gap(tp)
    }
}
