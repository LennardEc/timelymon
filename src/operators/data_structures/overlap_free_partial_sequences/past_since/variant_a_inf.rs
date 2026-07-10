use std::cmp::{max};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{insert_into_park, insert_into_satisfactions_a};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_inf, relevant_seqs_inf, PastSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{init_sat_a, insert_beta_relevant_sequence, overlap_a, perform_alpha_updates_a, perform_time_updates_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::compressed_updates_past_ab;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSatA, PastSeqA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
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
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let (sat, init) = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation, sat, init, stats)
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> (PastSatA, bool) {
    let seq_up = if let Interval(_, seq_up) = relevant_seq {
        seq_up
    } else {
        tp
    };

    let (out_low, out_up) = if let Some((_low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
            InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                (a, seq_up)
            }
            InfinityIntervalsReturn::Empty => (tp, tp),
        }
    } else {
        (tp, tp)
    };
    let (actual_out, init) = overlap_a(tp, tp, seq_up, out_low, out_up);
    (
        init_sat_a(tp, actual_out.start, seq_up, actual_out.end),
        init,
    )
}

fn insert_into_sats(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    valuation: &Valuation,
    sat: PastSatA,
    init: bool,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if let Some(sats) = beta_alpha.subscribers.get_mut(valuation) {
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
            insert_into_park(sats, PastSeqA { tp: sat.current_tp, seq: sat.seq })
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
        let res = if init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = PastSatsA {
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                satisfactions: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let new_sats = PastSatsA {
                satisfactions: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: vec![PastSeqA { tp: sat.current_tp, seq: sat.seq }],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![]
        };
        res
    }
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

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            if sats.satisfactions.is_empty() && sats.parked.is_empty() {
                continue;
            }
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
    sats: &mut PastSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let park_a_op = relevant_seqs_inf(&sats.parked, new_interval);
    let mut res = Vec::new();
    if park_a_op.is_some() {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions_a(sats, sat));
        }
    }

    let ind_a_op = relevant_sats_inf(&sats.satisfactions, new_interval);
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
    sats: &mut PastSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    let mut lower_op = None;
    let mut upper_op = None;

    if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
        sat.seq = max(upper, sat.seq);
        upper_op = (sat.highest_out < upper).then_some(upper);
        lower_op = (new_low < sat.lowest_out).then_some(new_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
            if new_low < sat.lowest_out {
                lower_op = Some(new_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(x)) | (Some(x), None) => Some((x, x)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<usize> {
    let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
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
    let mut result = Vec::new();
    if beta_alpha.satisfactions.is_empty() {
        return result;
    }

    let new_interval_op = beta_alpha.satisfactions.get_suffix(tp);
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
    sats: &mut PastSatsA,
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
    let range_opt = relevant_sats_inf(&sats.satisfactions, relevant_interval);
    let parked_opt = relevant_seqs_inf(&sats.parked, new_interval);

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
        if let Some((new_lower, new_upper)) = time_update_sats(sats, interval, obs_seq, index) {
            pending_updates_raw.push((index, new_lower, new_upper));
        }
    }

    if pending_updates_raw.is_empty() && delayed_updates.is_empty() {
        return vec![];
    }
    let (pending_updates, mut decompression_results) =
        compressed_updates_past_ab(pending_updates_raw, sats);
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
    sats: &mut PastSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let new_low = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)?;
        let l = (new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.seq).then_some(sat.seq);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x, y)),
            (Some(x), None) | (None, Some(x)) => Some((x, x)),
            (_, _) => None,
        };
    }

    let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize| -> (Option<usize>, Option<usize>) {
        let l = (new_low <= sat.seq && new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.seq).then_some(sat.seq);
        (l, r)
    };

    match (prev_opt, curr_opt) {
        (Some(prev_new_low), Some(curr_new_low)) => {
            let (ll, rr) = compute_bounds(prev_new_low);
            let (lr, r) = compute_bounds(curr_new_low);

            let lower = ll.into_iter().chain(lr).min();
            let upper = rr.into_iter().chain(r).max();

            match (lower, upper) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (Some(new_low), None) | (None, Some(new_low)) => {
            let (l, r) = compute_bounds(new_low);

            match (l, r) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (_, _) => None,
            }
        }
        (None, None) => None,
    }
}

fn unpark_sats(
    sats: &mut PastSatsA,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<PastSatA> {
    let (lower, upper) = new_interval.flatten();
    let mut to_remove = Vec::new();
    let mut new_sats = Vec::new();

    for index in lower_ind..=upper_ind {
        let Some(sat) = sats.parked.get_mut(index) else {
            continue;
        };

        let not_relevant = sat.tp >= sat.seq;
        let not_connects = sat.seq < lower && sat.seq + 1 != lower;
        let below = sat.seq >= upper;

        if (not_connects || below) && not_relevant {
            continue;
        }

        sat.seq = max(upper, sat.seq);
        let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) else {
            continue;
        };

        let adj_new_low = max(new_low, sat.tp);
        if adj_new_low < new_low || sat.seq < new_low {
            continue;
        }

        new_sats.push(PastSatA {
            prev_tp: sat.tp,
            current_tp: sat.tp,
            lowest_out: adj_new_low,
            seq: sat.seq,
            highest_out: upper,
        });
        to_remove.push(index);
    }

    for i in to_remove.into_iter().rev() { sats.parked.remove(i); }
    new_sats
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    frontier_tp: usize,
    _obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.prev_tp)
        } else {
            prev_min
        }
    }

    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            let sub_length = subs.satisfactions.len();
            let mut running_index = 0usize;
            let mut up_opt: Option<usize> = None;
            loop {
                if let Some(sub) = subs.satisfactions.get(running_index) {
                    if sub.current_tp < frontier_tp && sub.seq < frontier_tp {
                        up_opt = Some(running_index);
                    } else {
                        break;
                    }
                } else {
                    break;
                }
                if running_index < sub_length {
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
