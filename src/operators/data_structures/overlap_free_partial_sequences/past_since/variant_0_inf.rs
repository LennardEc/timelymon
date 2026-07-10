use std::cmp::{max};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::insert_into_satisfactions;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_0, PastSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_past_generic};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::{Keep};
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    valuation: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let (low, up) = match insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp) {
        Interval(seq_low, seq_up) => (seq_low, seq_up),
        Literal(a) => (a, a),
    };
    insert_into_sats(beta_alpha, valuation, init_sat_0(tp, low, up, up), stats)
}

fn insert_into_sats(
    beta_alpha: &mut BetaAlphaSequence0Inf,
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

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    tps: Vec<TransmissionRange>,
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
                insert_alpha_sats_update(sats, lower, upper, new_interval),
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
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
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
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    sat.seq = max(upper, sat.seq);
    (upper > sat.highest_out).then(|| upper.min(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    frontier_tp: usize,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.tp)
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
                    if sub.tp < frontier_tp && sub.seq < frontier_tp {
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
            !subs.satisfactions.is_empty()
        });
        if beta_alpha.subscribers.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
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
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
