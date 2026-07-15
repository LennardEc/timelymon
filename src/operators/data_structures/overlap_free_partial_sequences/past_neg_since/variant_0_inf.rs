use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_0, insert_beta_neg_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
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
    // A fresh (out-of-order) beta below the scan cursor is live and must be
    // rescanned by compute_beta; lower the cursor to keep it in scan range.
    betas.scan_cursor = betas.scan_cursor.min(tp);
    insert_beta_neg_0(&mut betas.subscribers, tuple, tp, stats)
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
        Some(&mut betas.scan_cursor),
        stats,
        |_, intervals| Some(intervals),
        |anti_interval| match anti_interval {
            AntiIntervals::Literal(a) => a,
            AntiIntervals::Interval(_, b) => b,
            AntiIntervals::InfInterval(_) => {
                unreachable!()
            }
        },
    )
}

pub fn clean_up_0_inf(
    beta_alpha: &mut NegativeBetaAlphaSequence0Inf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |sub| sub.tp < frontier_tp && sub.highest_out < frontier_tp,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        });
        if beta_alpha.subscribers.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    };

    let min_tps = beta_alpha
        .subscribers
        .iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp)
        .collect::<Vec<usize>>()
        .into_iter()
        .min()
        .unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 {
        beta_alpha.satisfactions.clean_up(min_tps - 1);
    }
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
