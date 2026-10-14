use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSeqA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_a, insert_beta_neg_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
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
    cut: &crate::types::SettledCut,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    compute_beta_neg_a(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        betas.interval,
        cut,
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

/// Whether a parked beta can still produce a verdict. Its run is the NOT-alpha
/// run right after it; once an alpha at or below the cut ends that run, the
/// run is final. A parked beta has emitted nothing, so it owes verdicts
/// exactly when the window opens inside the final run:
/// ts(reach) >= ts(tp) + a. Timestamps at or below the cut are known; a lookup
/// that finds none keeps the beta. Mirror of the positive SINCE [a,*) rule.
fn parked_owes(
    alpha: &mut AntiPartialSequence,
    obs_seq: &mut ObservationSequence,
    a: usize,
    parked: &PastSeqA,
    frontier_tp: usize,
) -> bool {
    if parked.tp >= frontier_tp {
        return true;
    }
    // The run from tp + 1, clipped to the cut; None: alpha at tp + 1.
    let reach = match alpha.past_from_to(parked.tp + 1, frontier_tp + 1) {
        None => parked.tp,
        Some(AntiIntervals::Literal(end)) | Some(AntiIntervals::Interval(_, end)) => end,
        Some(AntiIntervals::InfInterval(_)) => return true,
    };
    if reach >= frontier_tp {
        return true;
    }
    match (
        obs_seq.new_associated_interval_tp(parked.tp),
        obs_seq.new_associated_interval_tp(reach),
    ) {
        (Some((beta_ts, _)), Some((_, reach_ts))) => reach_ts >= beta_ts.saturating_add(a),
        _ => true,
    }
}

pub fn clean_up_a_inf(
    beta_alpha: &mut NegativeBetaAlphaSequenceAInf,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
    window: bool,
) -> CleanUp {
    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        let alpha = &mut beta_alpha.satisfactions;
        let a = beta_alpha.interval.get_start();
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |sub| sub.current_tp < frontier_tp && sub.highest_out < frontier_tp,
                |fs| fs.prev_tp,
            );
            let parked_before = subs.parked.len();
            subs.parked.retain(|parked| parked_owes(alpha, obs_seq, a, parked, frontier_tp));
            if subs.parked.len() != parked_before {
                subs.min_tp = subs.exact_min_tp();
            }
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

    combined_verdict(
        verdict,
        alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
    )
}
