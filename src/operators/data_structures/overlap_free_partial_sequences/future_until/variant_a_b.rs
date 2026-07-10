use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::{Future};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_alpha_sats_update_sat_a, generic_time_update_sats, insert_into_satisfactions_a, overlap_a, perform_alpha_updates_a, perform_time_updates_a, generic_unpark_sats};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{relevant_sats_a, relevant_seqs_a, FutureSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::insert_into_park;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{compressed_updates_future_ab};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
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
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    };
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    if let Some((sat, init)) =
        insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp)
    {
        insert_into_sats(beta_alpha, valuation, sat, init, stats)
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

fn insert_into_sats(
    beta_alpha: &mut BetaAlphaSequenceA,
    valuation: &Valuation,
    sat: FutureSatA,
    init: bool,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(sats) = beta_alpha.subscribers.get_mut(valuation) else {
        return if init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = FutureSatsA {
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                satisfactions: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let new_sats = FutureSatsA {
                satisfactions: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: vec![FutureSeqA { tp: sat.current_tp, seq: sat.seq }],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![]
        };
    };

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
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            if sats.satisfactions.is_empty() && sats.parked.is_empty() {
                continue;
            };
            let (old_min, old_max, old_len) = (
                sats.min_tp.unwrap_or(0),
                sats.max_tp.unwrap_or(0),
                sats.satisfactions.len(),
            );
            results.push((
                valuation.clone(),
                insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq),
            ));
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
        }
    }
    results
}

fn insert_alpha_sats_update(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let park_a_op = relevant_seqs_a(&sats.parked, new_interval);
    let mut res = Vec::new();
    if park_a_op.is_some() {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions_a(sats, sat));
        }
    }

    let ind_a_op = relevant_sats_a(&sats.satisfactions, new_interval);
    if ind_a_op.is_none() {
        return res;
    }

    let (lower_ind, upper_ind) = ind_a_op.unwrap();
    let update_distance = lower_ind..upper_ind + 1;
    let mut pending_updates = Vec::with_capacity(update_distance.len());
    for index in update_distance {
        if let Some((new_lower, new_upper)) =
            insert_alpha_sats_update_sat(sats, new_interval, interval, obs_seq, index)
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
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.is_empty() {
        return result;
    }

    let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        if sats.satisfactions.is_empty() && sats.parked.is_empty() {
            continue;
        }
        let (old_min, old_max, old_len) = (
            sats.min_tp.unwrap_or(0),
            sats.max_tp.unwrap_or(0),
            sats.satisfactions.len(),
        );
        let res = update_time_sats(
            sats,
            new_interval_op,
            beta_alpha.interval,
            obs_seq,
            &relevant_range,
            tp,
        );
        if !res.is_empty() {
            result.push((valuation.clone(), res));
        }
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
    }
    result
}

fn update_time_sats(
    sats: &mut FutureSatsA,
    new_interval_op: Option<Intervals>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
    _tp: usize,
) -> Vec<Range<usize>> {
    if new_interval_op.is_none() {
        return Vec::new();
    }

    let new_interval = new_interval_op.unwrap();
    let relevant_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = relevant_sats_a(&sats.satisfactions, relevant_interval);
    let parked_opt = relevant_seqs_a(&sats.parked, relevant_interval);
    if range_opt.is_none() && parked_opt.is_none() {
        return vec![];
    }

    let mut delayed_updates = Vec::new();
    if parked_opt.is_some() {
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            delayed_updates.push(sat);
        }
    }

    let (lower_ind, upper_ind) = range_opt.unwrap_or((1, 0));
    let mut pending_updates_raw = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        let Some((new_lower, new_upper)) = time_update_sats(sats, interval, obs_seq, index) else {
            continue;
        };
        pending_updates_raw.push((index, new_lower, new_upper));
    }

    if pending_updates_raw.is_empty() && delayed_updates.is_empty() {
        return vec![];
    }
    let (pending_updates, mut decompression_results) =
        compressed_updates_future_ab(pending_updates_raw, sats);
    if pending_updates.is_empty() && delayed_updates.is_empty() {
        return decompression_results;
    }

    let mut results = if !pending_updates.is_empty() {
        perform_time_updates_a(sats, pending_updates)
    } else {
        vec![]
    };
    for update in delayed_updates {
        results.append(&mut insert_into_satisfactions_a(sats, update));
    }

    results.append(&mut decompression_results);
    results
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

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceA,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.prev_tp)
        } else {
            prev_min
        }
    }

    beta_alpha.subscribers.retain(|_, subs| {
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(beta) = subs.satisfactions.get(running_index) {
                if beta.current_tp < frontier_tp {
                    up_opt = Some(running_index);
                } else {
                    break;
                }
            } else {
                break;
            }
            if running_index < subs.satisfactions.len() {
                running_index += 1
            } else {
                break;
            }
        }

        if let Some(up) = up_opt {
            if up + 1 == subs.satisfactions.len() {
                subs.satisfactions.clear();
                subs.min_tp = None;
                stats.register_remove();
            } else {
                let _ = subs.satisfactions.drain(..=up);
                stats.register_modified();
                subs.min_tp = _inner_new_min_tp(subs.satisfactions.first(), subs.min_tp);
                let (n_min, n_max, n_n) = (
                    subs.min_tp.unwrap_or(0),
                    subs.max_tp.unwrap_or(0),
                    subs.satisfactions.len(),
                );
                stats.add_range(n_min as f64, n_max as f64, n_n);
            }
        } else {
            stats.register_nothing();
        }
        subs.parked.retain(|p| p.tp >= frontier_tp);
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
