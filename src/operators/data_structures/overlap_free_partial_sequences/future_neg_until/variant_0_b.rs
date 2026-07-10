use std::cmp::{min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::insert_into_satisfactions;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_future_generic};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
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
    let Some(beta) = betas.subscribers.get_mut(tuple) else {
        let p = FutureSats0 {
            satisfactions: vec![FutureSat0 {
                tp,
                seq: 0,
                lowest_out: tp,
                highest_out: tp,
            }],
            min_tp: Some(tp),
            max_tp: Some(tp),
        };
        betas.subscribers.insert(tuple.clone(), p);
        return vec![tp..tp + 1];
    };

    beta.min_tp = min_tp(beta.min_tp, tp);
    beta.max_tp = max_tp(beta.max_tp, tp);

    let (old_min, old_max, old_len) = (
        beta.min_tp.unwrap_or(0),
        beta.max_tp.unwrap_or(0),
        beta.satisfactions.len(),
    );
    let res = insert_into_satisfactions(
        beta,
        FutureSat0 {
            tp,
            seq: 0,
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
    res
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0A,
    alpha_frontier: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let mut updates = Vec::new();
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        for (index, b) in beta.satisfactions.iter().enumerate() {
            if b.tp < alpha_frontier {
                if let Some(intervals) = betas.satisfactions.future_from_to(b.tp) {
                    if let Some(new_high) = time_updates(b.tp, intervals, betas.interval, obs_seq) {
                        updates.push((index, new_high));
                    }
                }
            } else {
                break;
            }
        }
        let res = update_loop(beta, updates);
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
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

fn update_loop(sats: &mut FutureSats0, updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
    if updates.is_empty() {
        return vec![];
    }

    let number_of_updates = updates.len() - 1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = updates[update_counter].clone();
        let adjusted_beta_index = beta_index.saturating_sub(off_set);
        let (remove_stack, new_off_set, new_update_counter) =
            remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        for next_pred in remove_stack {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.tp = min(next_pred.tp, new_beta.tp);
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }

    results
}

pub fn clean_up_0_b(
    beta_alpha: &mut NegativeBetaAlphaSequence0A,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.tp)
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
                    if beta.tp < gap_tp {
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
