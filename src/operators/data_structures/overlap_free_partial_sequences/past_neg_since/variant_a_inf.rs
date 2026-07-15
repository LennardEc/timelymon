use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_a, insert_beta_neg_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_inf(betas: &mut NegativeBetaAlphaSequenceAInf, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_a_inf(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    insert_beta_neg_a(&mut betas.subscribers, tuple, tp, stats)
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    alpha_frontier: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    compute_beta_neg_a(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        betas.interval,
        alpha_frontier,
        obs_seq,
        stats,
        compute_sats,
    )
}

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let tmp_res = match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
        InfinityIntervalsReturn::Literal(b) => Some(b),
        InfinityIntervalsReturn::Interval(a, _) => Some(a),
        _ => None,
    };

    let new_low = tmp_res?;
    match intervals {
        AntiIntervals::Literal(low) => {
            if low >= new_low {
                Some((low, low))
            } else {
                None
            }
        }
        AntiIntervals::Interval(low, up) => {
            if new_low > up {
                None
            } else {
                Some((if new_low >= low { new_low } else { low }, up))
            }
        }
        _ => None,
    }
}

pub fn clean_up_a_inf(
    beta_alpha: &mut NegativeBetaAlphaSequenceAInf,
    frontier_tp: usize,
    _obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |sub| sub.current_tp < frontier_tp && sub.highest_out < frontier_tp,
                |fs| fs.prev_tp,
            );
            // Fold the parked minimum back into min_tp (see drain core comment;
            // parked is sorted by tp) — keeps the operator's min_tp()
            // quick-reject sound for parked entries below the alpha frontier.
            if let Some(p) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        });
        if beta_alpha.subscribers.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    };

    match verdict {
        CleanUp::CleanUp => stats.register_remove(),
        Keep => stats.register_nothing(),
    }
    let min_tps = beta_alpha
        .subscribers
        .values()
        .flat_map(|subs| {
            subs.satisfactions
                .first()
                .map(|s| s.prev_tp)
                .into_iter()
                .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
        })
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
