use std::cmp::{min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_alpha_sats_update_sat_a, generic_time_update_sats, generic_unpark_sats, insert_into_satisfactions_a, perform_time_updates_a};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{relevant_sats_inf, relevant_seqs_inf, FutureSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{flush_parked_a_generic, resolve_parked_a_generic, init_sat_a, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, insert_into_sats_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{compressed_updates_future_ab, drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    valuation: &Valuation,
    tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    };
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    if let Some((sat, init)) =
        insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp)
    {
        insert_into_sats_a(&mut beta_alpha.subscribers, valuation, sat, init, stats)
    } else {
        vec![]
    }
}

fn overlap_a_inf(
    tp: usize,
    seq_low: usize,
    seq_high: usize,
    out_high: usize,
) -> (Range<usize>, bool) {
    let upper = min(seq_high, out_high);
    if upper >= seq_low && upper < tp {
        (seq_low..upper, true)
    } else {
        (seq_low..seq_low, false)
    }
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<(FutureSatA, bool)> {
    let seq_low = if let Interval(seq_low, _) = relevant_seq {
        seq_low
    } else {
        tp
    };

    let out_up = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if low_ts < interval.get_start() && up_ts < interval.get_start() {
            return None;
        }
        if low_ts < interval.get_start() {
            // The beta's ts-uncertainty straddles the interval start: the
            // window anchor is unresolved, so park it (sentinel out_up == tp
            // makes overlap_a_inf return init == false) until the timestamp
            // resolves — exactly what the a_b sibling does. Computing from
            // the saturated bound emits positions that are not yet
            // definitively inside [a,*).
            tp
        } else {
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                InfinityIntervalsReturn::Literal(up)
                | InfinityIntervalsReturn::Interval(_, up) => up,
                InfinityIntervalsReturn::Empty => tp,
            }
        }
    } else {
        tp
    };

    let (actual_out, init) = overlap_a_inf(tp, seq_low, tp, out_up);
    Some((
        init_sat_a(tp, seq_low, actual_out.start, actual_out.end),
        init,
    ))
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequenceAInf,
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
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                relevant_seqs_inf,
                relevant_sats_inf,
                unpark_sats,
                insert_alpha_sats_update_sat,
            )
        },
    )
}

fn insert_alpha_sats_update_sat(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    generic_insert_alpha_sats_update_sat_a(
        sats,
        new_interval,
        interval,
        obs_seq,
        index,
        insert_alpha_compute_sat,
    )
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<(usize, usize)> {
    let (low_ts, _) = obs_seq.new_associated_interval_tp(tp)?;
    if low_ts < interval.get_start() {
        return None;
    }
    match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
            Some((0, b))
        }
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }

    let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        stats,
        |sats| sats.satisfactions.is_empty() && sats.parked.is_empty(),
        |sats| (sats.min_tp.unwrap_or(0), sats.max_tp.unwrap_or(0), sats.satisfactions.len()),
        |sats| update_time_sats(sats, new_interval_op, interval, obs_seq, &relevant_range, tp),
    )
}

fn update_time_sats(
    sats: &mut FutureSatsA,
    new_interval_op: Option<Intervals>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
    _tp: usize,
) -> Vec<Range<usize>> {
    update_time_sats_a_skeleton(
        sats,
        new_interval_op,
        interval,
        obs_seq,
        relevant_range,
        |s, relevant_interval| relevant_sats_inf(&s.satisfactions, relevant_interval),
        |s, relevant_interval, _new_interval| relevant_seqs_inf(&s.parked, relevant_interval),
        unpark_sats,
        time_update_sats,
        compressed_updates_future_ab,
        perform_time_updates_a,
        insert_into_satisfactions_a,
    )
}

fn time_update_sats(
    sats: &mut FutureSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    generic_time_update_sats(sats, interval, obs_seq, index, insert_alpha_compute_sat)
}

fn unpark_sats(
    sats: &mut FutureSatsA,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<FutureSatA> {
    generic_unpark_sats(
        sats,
        lower_ind,
        upper_ind,
        new_interval,
        interval,
        obs_seq,
        insert_alpha_compute_sat,
    )
}

/// End-of-stream parked-beta conversion; see flush_parked_a_generic.
pub fn flush_parked(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    flush_parked_a_generic(
        &beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        beta_alpha.interval,
        obs_seq,
        stats,
        insert_alpha_compute_sat,
    )
}

/// Due-window resolution of the parked betas `settled` admits; see
/// resolve_parked_a_generic.
pub fn resolve_parked(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    obs_seq: &mut ObservationSequence,
    settled: impl FnMut(&PartialSequence, &FutureSeqA, &mut ObservationSequence) -> bool,
    convert: bool,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    resolve_parked_a_generic(
        &beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        beta_alpha.interval,
        obs_seq,
        settled,
        convert,
        insert_alpha_compute_sat,
    )
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    // has_gap answers None for a sequence that never held a run: the
    // operator's capability logic relies on that. At the cut, though, every
    // alpha up to it has arrived, and with none there is no alpha run a beta
    // still to come could reach back through: the cut itself is the gap.
    // Without this, a key that only ever saw betas was never removed.
    let gap = beta_alpha
        .satisfactions
        .has_gap(frontier_tp)
        .or_else(|| beta_alpha.satisfactions.is_empty().then_some(frontier_tp));
    if let Some(gap_tp) = gap {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |beta| beta.current_tp < gap_tp,
                |fs| fs.prev_tp,
            );
            // Fold the parked minimum back into min_tp (see drain core comment;
            // parked is sorted by tp).
            if let Some(p) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
            }

            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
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
