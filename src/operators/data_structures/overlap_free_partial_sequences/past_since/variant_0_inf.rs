use std::cmp::{max};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::perform_alpha_merge_updates_0;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_0, PastSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{trim_dead_alpha, init_sat_0, insert_beta_relevant_sequence, insert_into_sats_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::{Keep};
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    valuation: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let (low, up) = match insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp) {
        Interval(seq_low, seq_up) => (seq_low, seq_up),
        Literal(a) => (a, a),
    };
    insert_into_sats_0(&mut beta_alpha.subscribers, valuation, init_sat_0(tp, low, up, up), stats)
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
    sats: &mut PastSats0,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending_updates.push((index, new_upper));
        }
    }
    perform_alpha_merge_updates_0(sats, pending_updates)
}

fn insert_alpha_sats_update_multiple(
    sats: &mut PastSats0,
    new_interval: Intervals,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    sat.seq = max(upper, sat.seq);
    (upper > sat.highest_out).then(|| upper.min(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    // A key without any alpha has no alpha at or below the cut, and all of it
    // has arrived: every retained beta's run is broken right after its reach,
    // exactly as behind a gap. has_gap answers None for a sequence that never
    // held a run, so without this such beta-only keys were never removed.
    let alpha_gap = beta_alpha.satisfactions.has_gap(frontier_tp).is_some()
        || beta_alpha.satisfactions.is_empty();
    let verdict = if alpha_gap {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |sub| sub.tp < frontier_tp && sub.seq < frontier_tp,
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

    trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
