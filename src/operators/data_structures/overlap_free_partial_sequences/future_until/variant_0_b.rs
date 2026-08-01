use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{overlap_0, update_time_subscribers};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::perform_alpha_merge_updates_0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{relevant_sats_0, FutureSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence, insert_into_sats_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::shared_functionalities::remove_loop_future_generic;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequence0,
    valuation: &Valuation,
    tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    // Agenda ceiling fold (PO-U1): the insert_beta tp is the single
    // anchor-introduction site for this variant.
    beta_alpha.tp_ceiling = beta_alpha.tp_ceiling.max(tp);
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats_0(&mut beta_alpha.subscribers, valuation, sat, stats)
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> FutureSat0 {
    let seq_low = if let Interval(seq_low, _) = relevant_seq {
        seq_low
    } else {
        tp
    };
    let (out_low, out_up) = match insert_alpha_compute_sat(obs_seq, interval, tp) {
        Some(a) => (if a < seq_low { seq_low } else { a }, tp),
        None => (tp, tp),
    };

    let actual_out = overlap_0(seq_low, tp, out_low, out_up);
    init_sat_0(tp, seq_low, actual_out.start, actual_out.end)
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let interval = beta_alpha.interval;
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
            insert_alpha_sats(sats, lower, upper, new_interval, interval, obs_seq)
        },
    )
}

fn insert_alpha_sats(
    sats: &mut FutureSats0,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind + 1).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_upper) =
            insert_alpha_sats_update(sats, new_interval, interval, obs_seq, index)
        {
            pending_updates.push((index, new_upper));
        }
    }
    perform_alpha_merge_updates_0(sats, pending_updates)
}

fn insert_alpha_sats_update(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if (lower >= sat.seq) || (sat.tp > upper && sat.tp != upper + 1) {
        return None;
    }

    sat.seq = lower;
    insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_low| sat.lowest_out > sat.seq && new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.seq))
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    // Zero-width escape hatch (mirrors the a_b sibling's `up_ts == low_ts`
    // arm): when the timestamp is exact and the window collapses (UNTIL[0,0],
    // or the subtraction saturated at ts 0), equal-timestamp positions below
    // the beta are still valid outputs — query [up_low, up_ts] degenerates to
    // the exact-ts run.
    let valid = (up_low < low_ts) || (up_ts == low_ts);
    if !valid {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequence0,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    _tp: usize,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        stats,
        |_| false,
        |sats| (sats.min_tp.unwrap_or(0), sats.max_tp.unwrap_or(0), sats.satisfactions.len()),
        |sats| update_time_sats(sats, interval, obs_seq, &relevant_range),
    )
}

fn update_time_sats(
    sats: &mut FutureSats0,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = relevant_sats_0(&sats.satisfactions, new_interval);
    if range_opt.is_none() {
        return vec![];
    }

    let (lower_ind, upper_ind) = range_opt.unwrap();
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_lower) = time_update(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_lower));
        }
    }

    if pending_updates.is_empty() {
        return vec![];
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) =
            remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.tp = std::cmp::min(next_pred.tp, new_beta.tp);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.seq = next_pred.seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

fn time_update(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get(index)?;
    let (lower, _) = new_interval.flatten();

    (lower <= sat.tp && sat.seq < sat.lowest_out)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_low| new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            subs.max_tp,
            stats,
            // Expire on the OUTPUT top, not on `tp` (see FutureSat0): a merged
            // entry min-folds `tp` to the group's lowest beta while its emitted
            // output reaches `highest_out`. Dropping it early loses the record
            // of what was already emitted for those positions.
            |beta| beta.highest_out < frontier_tp,
            |fs| fs.tp,
        );
        !subs.satisfactions.is_empty()
    });

    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        Keep
    };
    if frontier_tp > 0 {
        beta_alpha.satisfactions.clean_up(frontier_tp - 1);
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
