use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiSatisfactionDs;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_0, compute_beta_neg_0, insert_beta_neg_0};
use crate::operators::data_structures::types::CleanUp;
use crate::types::Valuation;

pub fn insert_alpha_variant_0_inf(betas: &mut NegativeBetaAlphaSequence0Inf, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_0_inf(
    betas: &mut NegativeBetaAlphaSequence0Inf,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    insert_beta_neg_0(&mut betas.subscribers, tuple, tp, stats, false)
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0Inf,
    alpha_frontier: usize,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    compute_beta_neg_0(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        alpha_frontier,
        stats,
        |_, intervals| Some(intervals),
        |anti_interval| anti_interval.lower(),
    )
}

pub fn clean_up_0_inf(
    beta_alpha: &mut NegativeBetaAlphaSequence0Inf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    clean_up_neg_future_0(
        &mut beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        frontier_tp,
        stats,
    )
}
