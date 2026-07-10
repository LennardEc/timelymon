use std::cmp::{max, min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::insert_into_satisfactions;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_0, PastSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_past_generic};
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
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation, sat, stats)
}

fn overlap(seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> Range<usize> {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper {
        lower..upper
    } else {
        seq_low..seq_low
    }
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> PastSat0 {
    let seq = if let Interval(_, seq_up) = relevant_seq {
        seq_up
    } else {
        tp
    };

    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        let tps = obs_seq.associated_interval_ts_exact(
            up_ts + interval.get_start(),
            low_ts + interval.get_raw_end(),
            Past,
        );
        if let InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) = tps {
            (tp, b)
        } else {
            (tp, tp)
        }
    } else {
        (tp, tp)
    };

    let actual_out = overlap(tp, seq, out_low, out_up);
    init_sat_0(tp, actual_out.start, seq, actual_out.end)
}

fn insert_into_sats(
    beta_alpha: &mut BetaAlphaSequence0,
    valuation: &Valuation,
    sat: PastSat0,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(sats) = beta_alpha.subscribers.get_mut(valuation) else {
        let res = sat.lowest_out..sat.highest_out + 1;
        let new_sats = PastSats0 {
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions: vec![sat],
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        return vec![res];
    };

    sats.min_tp = min_tp(sats.min_tp, sat.tp);
    sats.max_tp = max_tp(sats.max_tp, sat.tp);

    let (old_min, old_max, old_len) = (
        sats.min_tp.unwrap_or(0),
        sats.max_tp.unwrap_or(0),
        sats.satisfactions.len(),
    );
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

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            let Some((lower, upper)) = relevant_sats_0(&sats.satisfactions, new_interval) else {
                continue;
            };
            let (old_min, old_max, old_len) = (
                sats.min_tp.unwrap_or(0),
                sats.max_tp.unwrap_or(0),
                sats.satisfactions.len(),
            );
            results.push((
                valuation.clone(),
                insert_alpha_sats_update(
                    sats,
                    lower,
                    upper,
                    new_interval,
                    beta_alpha.interval,
                    obs_seq,
                ),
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
    sats: &mut PastSats0,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_upper) =
            insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index)
        {
            pending_updates.push((index, new_upper));
        }
    }

    if pending_updates.is_empty() {
        return vec![];
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(
            &mut sats.satisfactions,
            adjusted_beta_index + 1,
            new_highest,
        );
        off_set += new_off_set;

        // Advance past the current entry plus any pending entries that belonged to
        // the successors just merged away; entries do not exist for every element,
        // so match them by their (pre-removal) index.
        let removed_up_to = beta_index + new_update_counter;
        update_counter += 1;
        while update_counter <= number_of_updates {
            let pending_index = pending_updates[update_counter].0;
            if pending_index > beta_index && pending_index <= removed_up_to {
                update_counter += 1;
            } else {
                break;
            }
        }

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

        for next_succ in remove_stack {
            results.push(new_beta.highest_out + 1..next_succ.lowest_out);
            new_beta.tp = next_succ.tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.seq = next_succ.seq;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }

    results
}

fn insert_alpha_sats_update_multiple(
    sats: &mut PastSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    sat.seq = upper;
    insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_up| new_up > sat.highest_out)
        .map(|new_up| new_up.min(sat.seq))
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => Some(b),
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
    let mut result = Vec::new();
    if beta_alpha.satisfactions.is_empty() {
        return result;
    }
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            sats.min_tp.unwrap_or(0),
            sats.max_tp.unwrap_or(0),
            sats.satisfactions.len(),
        );
        let res = update_time_sats(sats, beta_alpha.interval, obs_seq, &relevant_range);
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
    sats: &mut PastSats0,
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
        if let Some(new_upper) = time_update(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_upper));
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
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(
            &mut sats.satisfactions,
            adjusted_beta_index + 1,
            new_highest,
        );
        off_set += new_off_set;

        // Advance past the current entry plus any pending entries that belonged to
        // the successors just merged away; entries do not exist for every element,
        // so match them by their (pre-removal) index.
        let removed_up_to = beta_index + new_update_counter;
        update_counter += 1;
        while update_counter <= number_of_updates {
            let pending_index = pending_updates[update_counter].0;
            if pending_index > beta_index && pending_index <= removed_up_to {
                update_counter += 1;
            } else {
                break;
            }
        }

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

        for next_succ in remove_stack {
            results.push(new_beta.highest_out + 1..next_succ.lowest_out);
            new_beta.tp = next_succ.tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.seq = next_succ.seq;
        }

        if new_beta.highest_out < new_highest && new_highest <= new_beta.seq {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}

fn time_update(
    sats: &mut PastSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get(index)?;
    let (_, upper) = new_interval.flatten();
    (sat.tp <= upper)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_up| new_up > sat.highest_out)
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.tp)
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
                if has_gap && sub.seq < has_gap_opt.unwrap() {
                    up_opt = Some(running_index);
                } else {
                    if sub.tp < frontier_tp {
                        let beta_ts = _extract_ts(
                            obs_seq.observations[find_index_tp_with_upper(
                                &obs_seq.observations,
                                frontier_ind,
                                sub.tp,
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
        .map(|opt| opt.unwrap().tp)
        .collect::<Vec<usize>>()
        .into_iter()
        .min()
        .unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 {
        beta_alpha.satisfactions.clean_up(min_tps - 1);
    }
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
