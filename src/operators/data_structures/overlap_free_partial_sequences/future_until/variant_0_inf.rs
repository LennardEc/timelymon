use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::perform_alpha_merge_updates_0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{relevant_sats_0, FutureSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence, insert_into_sats_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::{Intervals, TransmissionRange, Valuation};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    valuation: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let seq_low = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp).minimum_of();
    let sat = init_sat_0(tp, seq_low, seq_low, tp);
    insert_into_sats_0(&mut beta_alpha.subscribers, valuation, sat, stats)
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    tps: Vec<TransmissionRange>,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        stats,
        |sats| {
            (
                sats.min_tp.unwrap_or(0),
                sats.max_tp.unwrap_or(0),
                sats.satisfactions.len(),
            )
        },
        |sats, new_interval| relevant_sats_0(&sats.satisfactions, new_interval),
        |sats, (lower, upper), new_interval| {
            insert_alpha_sats_update(sats, lower, upper, new_interval)
        },
    )
}

fn insert_alpha_sats_update(
    sats: &mut FutureSats0,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_lower) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending_updates.push((index, new_lower));
        }
    }
    perform_alpha_merge_updates_0(sats, pending_updates)
}

fn insert_alpha_sats_update_multiple(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if !((lower < sat.seq) && (sat.tp <= upper || sat.tp == upper + 1)) {
        return None;
    }
    sat.seq = lower;
    Some(lower)
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    if let Some(gap_tp) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |beta| beta.tp < gap_tp,
                |fs| fs.tp,
            );

            !subs.satisfactions.is_empty()
        });

        beta_alpha.satisfactions.clean_up(gap_tp);
        if beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    }
}
