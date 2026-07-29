use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_0, insert_beta_neg_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_0_b(betas: &mut NegativeBetaAlphaSequence0A, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_0_b(
    betas: &mut NegativeBetaAlphaSequence0A,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    insert_beta_neg_0(&mut betas.subscribers, tuple, tp, stats)
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0A,
    alpha_frontier: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let interval = betas.interval;
    compute_beta_neg_0(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        alpha_frontier,
        // No cursor: time_updates consults obs_seq, so entries below the
        // frontier are NOT final (results change as timestamps resolve).
        None,
        stats,
        |tp, intervals| time_updates(tp, intervals, interval, obs_seq),
        |new_high| new_high,
    )
}

fn time_updates(
    beta_tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let high = match extension {
        AntiIntervals::Literal(b) | AntiIntervals::Interval(_, b) => b,
        _ => {
            unreachable!()
        }
    };

    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
            Some(if b > high { high } else { b })
        }
        _ => None,
    }
}

pub fn clean_up_0_b(
    beta_alpha: &mut NegativeBetaAlphaSequence0A,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }

    let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
    let has_gap = has_gap_opt.is_some();

    // tp-based equivalent of observations[find_index_tp(&observations, frontier_tp)]
    let frontier_ts_opt = _extract_ts(obs_seq.interval_at(frontier_tp));

    if frontier_ts_opt.is_none() {
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();

    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            subs.max_tp,
            stats,
            |sub| {
                if has_gap && sub.highest_out < has_gap_opt.unwrap() {
                    true
                } else if sub.tp < frontier_tp {
                    // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
                    // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)]
                    // (sub.tp < frontier_tp here, so this is exactly the containing segment)
                    // Unresolved ts: cannot prove this entry is out of
                    // window, so report NOT-expired rather than unwrapping
                    // None (conservative: GC deferred, live state kept).
                    // Pre-fix this unwrap aborted the worker at w>1.
                    match _extract_ts(obs_seq.interval_at_capped(sub.tp, frontier_tp)) {
                        Some(beta_ts) => {
                            beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts
                        }
                        None => false,
                    }
                } else {
                    false
                }
            },
            |fs| fs.tp,
        );
        !subs.satisfactions.is_empty()
    });
    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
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
