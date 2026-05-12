use std::cmp::{min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{insert_into_park};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::insert_into_satisfactions_a;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_future_generic};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_inf(betas: &mut NegativeBetaAlphaSequenceAInf, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_a_inf(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    tuple: Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> (Valuation, Vec<Range<usize>>) {
    if let Some(beta) = betas.subscribers.get_mut(&tuple) {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        beta.min_tp = min_tp(beta.min_tp, tp);
        beta.max_tp = max_tp(beta.max_tp, tp);
        let res = insert_into_park(
            beta,
            FutureSatA {
                prev_tp: tp,
                current_tp: tp,
                seq: tp,
                lowest_out: tp,
                highest_out: tp,
            },
        );
        let (new_min, new_max, new_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        stats.update_range_general(
            old_min as f64,
            old_max as f64,
            new_min as f64,
            new_max as f64,
            old_len,
            new_len,
        );
        (tuple, res)
    } else {
        let p = FutureSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: vec![FutureSatA {
                prev_tp: tp,
                current_tp: tp,
                seq: tp,
                lowest_out: tp,
                highest_out: tp,
            }],
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![])
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    alpha_frontier: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            if let Some(intervals) = betas.satisfactions.future_from_to(b.current_tp) {
                if b.current_tp < alpha_frontier {
                    if let Some((new_low, new_up)) =
                        compute_sats(obs_seq, betas.interval, b.current_tp, intervals)
                    {
                        remove.push((index, new_low, new_up))
                    }
                }
            }
        }

        let mut offset = 0;
        for (index, new_low, new_high) in remove {
            let mut sat = beta.parked.remove(index - offset);
            sat.lowest_out = new_low;
            sat.highest_out = new_high;

            result.push((tuple.clone(), insert_into_satisfactions_a(beta, sat)));
            offset += 1;
        }

        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions.iter().enumerate() {
            let lower = if b.prev_tp < b.lowest_out {
                b.prev_tp
            } else {
                b.lowest_out
            };
            if lower < alpha_frontier {
                if let Some(intervals) = betas.satisfactions.future_from_to(lower) {
                    if let Some((new_low, new_high)) =
                        time_update(b.clone(), intervals, betas.interval, obs_seq)
                    {
                        updates.push((index, new_low, new_high));
                    }
                }
            } else {
                break;
            }
        }

        // process updates
        result.push((tuple.clone(), update_loop(beta, updates)));
        let (new_min, new_max, new_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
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

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let tmp_res = match obs_seq.associated_interval_tp(tp) {
        InfinityIntervalsReturn::Literal(beta_ts) => {
            if beta_ts >= interval.get_start() {
                match obs_seq.associated_upper_bound_ts(beta_ts - interval.get_start()) {
                    InfinityIntervalsReturn::Literal(b)
                    | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                    _ => None,
                }
            } else {
                None
            }
        }
        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
            if low_ts >= interval.get_start() {
                match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                    InfinityIntervalsReturn::Literal(b)
                    | InfinityIntervalsReturn::Interval(_, b) => Some((0, b)),
                    _ => None,
                }
            } else {
                None
            }
        }
        _ => None,
    };

    if let Some((new_low, new_high)) = tmp_res {
        match intervals {
            AntiIntervals::Literal(low) => {
                //println!("      1");
                if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                    Some((low, low))
                } else {
                    None
                }
            }
            AntiIntervals::Interval(low, up) => {
                //println!("      2");
                if new_low > up {
                    None
                } else {
                    let lower = if new_low >= low { new_low } else { low };
                    let upper = if new_high > up { up } else { new_high };
                    Some((lower, upper))
                }
            }
            _ => None,
        }
    } else {
        None
    }
}

fn time_update(
    sat: FutureSatA,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<(usize, usize)> {
    let lower = compute_sats(obs_seq, interval, sat.prev_tp, extension.clone());
    let higher = compute_sats(obs_seq, interval, sat.current_tp, extension);

    match (lower, higher) {
        (Some((ll, _)), Some((_, rr))) => Some((ll, rr)),
        (None, Some((l, r))) | (Some((l, r)), None) => Some((l, r)),
        (None, None) => None,
    }
}

fn update_loop(
    sats: &mut FutureSatsA,
    pending_updates: Vec<(usize, usize, usize)>,
) -> Vec<Range<usize>> {
    if pending_updates.is_empty() {
        return vec![];
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter].clone();
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) =
            remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }

        for next_pred in remove_stack {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

pub fn clean_up_a_inf(
    beta_alpha: &mut NegativeBetaAlphaSequenceAInf,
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

    if let Some(gap_tp) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            let mut running_index = 0usize;
            let mut up_opt: Option<usize> = None;
            loop {
                if let Some(beta) = subs.satisfactions.get(running_index) {
                    if beta.current_tp < gap_tp {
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
