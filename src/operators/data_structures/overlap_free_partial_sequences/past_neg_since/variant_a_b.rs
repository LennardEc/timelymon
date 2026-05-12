use std::cmp::max;
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAB};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{insert_into_park, insert_into_satisfactions_a, update_loop_a};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;

pub fn insert_alpha_variant_a_b(betas: &mut NegativeBetaAlphaSequenceAB, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_a_b(
    betas: &mut NegativeBetaAlphaSequenceAB,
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
        let sat = PastSatA {
            prev_tp: tp,
            current_tp: tp,
            lowest_out: tp,
            seq: 0,
            highest_out: tp,
        };
        let res = insert_into_park(beta, sat);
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
        let p = PastSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: vec![PastSatA {
                prev_tp: tp,
                current_tp: tp,
                lowest_out: tp,
                seq: 0,
                highest_out: tp,
            }],
        };
        betas.subscribers.insert(tuple.clone(), p);
        (tuple, vec![])
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAB,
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
            if b.current_tp >= alpha_frontier {
                continue;
            };
            let Some(intervals) = betas
                .satisfactions
                .past_from_to(b.current_tp + 1, alpha_frontier)
            else {
                continue;
            };
            let Some((new_low, new_up)) =
                compute_sats(obs_seq, betas.interval, b.current_tp, intervals)
            else {
                continue;
            };
            remove.push((index, new_low, new_up));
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
            let lower = max(b.current_tp, b.highest_out);
            if lower >= alpha_frontier {
                break;
            }
            let Some(intervals) = betas.satisfactions.past_from_to(lower + 1, alpha_frontier)
            else {
                continue;
            };
            let Some((new_low, new_high)) =
                time_update(b.clone(), intervals, betas.interval, obs_seq)
            else {
                continue;
            };
            updates.push((index, new_low, new_high));
        }

        result.push((tuple.clone(), update_loop_a(beta, updates)));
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
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let tmp_res = match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        InfinityIntervalsReturn::Literal(b) => Some((b, b)),
        InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
        _ => None,
    };

    let (new_low, new_high) = tmp_res?;
    match intervals {
        AntiIntervals::Literal(low) => {
            if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                Some((low, low))
            } else {
                None
            }
        }
        AntiIntervals::Interval(low, up) => {
            if new_low > up {
                None
            } else {
                Some((
                    if new_low >= low { new_low } else { low },
                    if new_high > up { up } else { new_high },
                ))
            }
        }
        _ => None,
    }
}

fn time_update(
    sat: PastSatA,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<(usize, usize)> {
    match (
        compute_sats(obs_seq, interval, sat.prev_tp, extension.clone()),
        compute_sats(obs_seq, interval, sat.current_tp, extension),
    ) {
        (Some((ll, _)), Some((_, rr))) => Some((ll, rr)),
        (None, Some((l, r))) | (Some((l, r)), None) => Some((l, r)),
        (None, None) => None,
    }
}

pub fn clean_up_a_b(
    beta_alpha: &mut NegativeBetaAlphaSequenceAB,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.prev_tp)
        } else {
            prev_min
        }
    }

    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }

    let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
    let has_gap = has_gap_opt.is_some();

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts_opt = _extract_ts(obs_seq.observations[frontier_ind]);

    if frontier_ts_opt.is_none() {
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();

    beta_alpha.subscribers.retain(|_, subs| {
        let sub_length = subs.satisfactions.len();
        let mut running_index = 0usize;
        let mut up_opt: Option<usize> = None;
        loop {
            if let Some(sub) = subs.satisfactions.get(running_index) {
                if has_gap && sub.highest_out < has_gap_opt.unwrap() {
                    up_opt = Some(running_index);
                } else {
                    if sub.current_tp < frontier_tp {
                        let beta_ts = _extract_ts(
                            obs_seq.observations[find_index_tp_with_upper(
                                &obs_seq.observations,
                                frontier_ind,
                                sub.current_tp,
                            )],
                        )
                        .unwrap();
                        if beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts {
                            up_opt = Some(running_index);
                        } else {
                            break;
                        }
                    } else {
                        break;
                    }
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
    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        Keep
    };

    let min_tps = beta_alpha
        .subscribers
        .iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().prev_tp)
        .collect::<Vec<usize>>()
        .into_iter()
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
