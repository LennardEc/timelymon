use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_0, compute_beta_neg_0, insert_beta_neg_0};
use crate::operators::data_structures::types::CleanUp;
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
        |new_low| new_low,
    )
}

fn time_updates(
    tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) else {
        return None;
    };
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    if up_low >= low_ts {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
            Some(a.max(extension.lower()))
        }
        _ => None,
    }
}

pub fn clean_up_0_b(
    beta_alpha: &mut NegativeBetaAlphaSequence0A,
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
