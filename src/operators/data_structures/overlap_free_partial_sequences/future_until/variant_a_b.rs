use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::{Future};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_alpha_sats_update_sat_a, generic_time_update_sats, overlap_a, generic_unpark_sats};
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions, insert_run};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::runs::parked::{one_by_one, Probe};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{flush_parked_a_generic, resolve_parked_a_generic, init_sat_a, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, insert_into_sats_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    valuation: &Valuation,
    tp: usize,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    };
    // Agenda ceiling fold (PO-U1): unconditional — folding a beta that
    // insert_beta_compute_sat subsequently drops leaves the ceiling
    // stale-HIGH, a bounded perf leak and never a correctness issue.
    beta_alpha.tp_ceiling = beta_alpha.tp_ceiling.max(tp);
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    if let Some((sat, init)) =
        insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp)
    {
        insert_into_sats_a(&mut beta_alpha.subscribers, valuation, sat, init)
    } else {
        vec![]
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
    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if low_ts < interval.get_start() && up_ts < interval.get_start() {
            return None;
        }

        let lowest = up_ts.saturating_sub(interval.get_raw_end());
        let highest = low_ts.saturating_sub(interval.get_start());
        let valid = (lowest < highest) || (up_ts == low_ts && up_ts >= interval.get_start());
        if valid {
            match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
                InfinityIntervalsReturn::Literal(b) => (b, b),
                InfinityIntervalsReturn::Interval(a, b) => (a, b),
                InfinityIntervalsReturn::Empty => (tp, tp),
            }
        } else {
            (tp, tp)
        }
    } else {
        (tp, tp)
    };

    let (actual_out, init) = overlap_a(tp, seq_low, tp, out_low, out_up);
    Some((
        init_sat_a(tp, seq_low, actual_out.start, actual_out.end),
        init,
    ))
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let interval = beta_alpha.interval;
    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                Band::UntilReach,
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
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let lower = up_ts.saturating_sub(interval.get_raw_end());
    let upper = low_ts.saturating_sub(interval.get_start());
    let valid = (lower < upper) || (up_ts == low_ts && up_ts >= interval.get_start());
    if !valid {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
        InfinityIntervalsReturn::Literal(b) => Some((b, b)),
        InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    tp: usize,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }

    let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        |sats| sats.satisfactions.is_empty() && sats.parked.is_empty(),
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
        |s, relevant_interval| select(&s.satisfactions, Band::UntilReach, relevant_interval),
        |s, relevant_interval, _new_interval| select_parked(&s.parked, Band::UntilReach, relevant_interval),
        unpark_sats,
        time_update_sats,
        |s, pending| group_extensions::<_, Until>(&mut s.satisfactions, pending),
        |s, pending| fold_extend::<_, Until>(&mut s.satisfactions, pending).emitted,
        |s, sat| insert_run::<_, Until>(&mut s.satisfactions, sat),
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
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<FutureSatA> {
    generic_unpark_sats(
        sats,
        members,
        new_interval,
        interval,
        obs_seq,
        insert_alpha_compute_sat,
    )
}

/// End-of-stream parked-beta conversion; see flush_parked_a_generic.
pub fn flush_parked(
    beta_alpha: &mut BetaAlphaSequenceA,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    flush_parked_a_generic(
        &beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        beta_alpha.interval,
        obs_seq,
        insert_alpha_compute_sat,
    )
}

/// Due-window resolution of the parked betas `settled` admits; see
/// resolve_parked_a_generic.
pub fn resolve_parked(
    beta_alpha: &mut BetaAlphaSequenceA,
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
    beta_alpha: &mut BetaAlphaSequenceA,
    frontier_tp: usize,
) -> CleanUp {
    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            |beta| beta.current_tp < frontier_tp,
            |fs| fs.prev_tp,
        );
        subs.parked.drop_dead(one_by_one(|tp, _| if tp >= frontier_tp { Probe::<()>::Waiting } else { Probe::Dead }));
        // Fold the surviving parked minimum back into min_tp (see drain core
        // comment; the parked list ascends by tp).
        if let Some((tp, _)) = subs.parked.first() {
            subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
        }
        !subs.satisfactions.is_empty() || !subs.parked.is_empty()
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
