use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{insert_into_park, insert_into_satisfactions, insert_into_satisfactions_a, perform_alpha_updates_a};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::types::{Intervals, Valuation};
use std::collections::HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::ops::Range;

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a == tp {
                    Literal(tp)
                } else {
                    if a + 1 == tp {
                        Interval(a, tp)
                    } else {
                        Literal(tp)
                    }
                }
            }
            Interval(a, b) => {
                if tp == b || (b + 1) == tp {
                    Interval(a, tp)
                } else {
                    Literal(tp)
                }
            }
        },
    }
}

pub fn init_sat_0(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 {
        tp,
        seq,
        lowest_out,
        highest_out,
    }
}

pub fn init_sat_a(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSatA {
    FutureSatA {
        prev_tp: tp,
        current_tp: tp,
        seq,
        lowest_out,
        highest_out,
    }
}

/// Consolidated body of the 0-shape `insert_into_sats` (variant_0_b and variant_0_inf).
#[inline]
pub fn insert_into_sats_0(
    subscribers: &mut HashMap<Valuation, FutureSats0>,
    valuation: &Valuation,
    sat: FutureSat0,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(sats) = subscribers.get_mut(valuation) else {
        let res = sat.lowest_out..sat.highest_out + 1;
        let new_sats = FutureSats0 {
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions: vec![sat],
        };
        subscribers.insert(valuation.clone(), new_sats);
        return vec![res];
    };
    let (old_min, old_max, old_len) = (
        sats.min_tp.unwrap_or(0),
        sats.max_tp.unwrap_or(0),
        sats.satisfactions.len(),
    );
    sats.min_tp = min_tp(sats.min_tp, sat.tp);
    sats.max_tp = max_tp(sats.max_tp, sat.tp);
    let res = insert_into_satisfactions(sats, sat);
    let (new_min, new_max, new_len) = (
        sats.min_tp.unwrap_or(0),
        sats.max_tp.unwrap_or(0),
        sats.satisfactions.len(),
    );
    stats.update_range_general(
        old_min as f64,
        old_max as f64,
        new_min as f64,
        new_max as f64,
        old_len,
        new_len,
    );
    res
}

/// Consolidated body of the a-shape `insert_into_sats` (variant_a_b and variant_a_inf).
#[inline]
pub fn insert_into_sats_a(
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    valuation: &Valuation,
    sat: FutureSatA,
    init: bool,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if let Some(sats) = subscribers.get_mut(valuation) {
        let (old_min, old_max, old_len) = (
            sats.min_tp.unwrap_or(0),
            sats.max_tp.unwrap_or(0),
            sats.satisfactions.len(),
        );
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        let res = if init {
            insert_into_satisfactions_a(sats, sat)
        } else {
            insert_into_park(sats, FutureSeqA { tp: sat.current_tp, seq: sat.seq })
        };
        let (new_min, new_max, new_len) = (
            sats.min_tp.unwrap_or(0),
            sats.max_tp.unwrap_or(0),
            sats.satisfactions.len(),
        );
        stats.update_range_general(
            old_min as f64,
            old_max as f64,
            new_min as f64,
            new_max as f64,
            old_len,
            new_len,
        );
        res
    } else {
        if init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = FutureSatsA {
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                satisfactions: vec![sat],
            };
            subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let new_sats = FutureSatsA {
                satisfactions: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: vec![FutureSeqA { tp: sat.current_tp, seq: sat.seq }],
            };
            subscribers.insert(valuation.clone(), new_sats);
            vec![]
        }
    }
}

/// Shared alpha-insert update for the future a-family variants (`a_b` / `a_inf`).
/// The two former copies were byte-identical apart from which `relevant_*` scans
/// and which file-local `unpark_sats` / `insert_alpha_sats_update_sat` they used;
/// those are plugged in as function pointers.
#[inline]
pub fn insert_alpha_sats_update_a_generic(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_seqs: fn(&[FutureSeqA], Intervals) -> Option<(usize, usize)>,
    relevant_sats: fn(&[FutureSatA], Intervals) -> Option<(usize, usize)>,
    unpark_sats: fn(
        &mut FutureSatsA,
        usize,
        usize,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
    ) -> Vec<FutureSatA>,
    update_sat: fn(
        &mut FutureSatsA,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
        usize,
    ) -> Option<(usize, usize)>,
) -> Vec<Range<usize>> {
    let park_a_op = relevant_seqs(&sats.parked, new_interval);
    let mut res = Vec::new();
    if park_a_op.is_some() {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions_a(sats, sat));
        }
    }

    let ind_a_op = relevant_sats(&sats.satisfactions, new_interval);
    if ind_a_op.is_none() {
        return res;
    }

    let (lower_ind, upper_ind) = ind_a_op.unwrap();
    let update_distance = lower_ind..upper_ind + 1;
    let mut pending_updates = Vec::with_capacity(update_distance.len());
    for index in update_distance {
        if let Some((new_lower, new_upper)) =
            update_sat(sats, new_interval, interval, obs_seq, index)
        {
            pending_updates.push((index, new_lower, new_upper));
        }
    }

    if pending_updates.is_empty() {
        return res;
    }

    let mut results = perform_alpha_updates_a(sats, pending_updates);
    results.append(&mut res);
    results
}
