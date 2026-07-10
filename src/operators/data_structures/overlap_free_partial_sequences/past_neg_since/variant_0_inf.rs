use std::cmp::max;
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::insert_into_satisfactions;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_past_generic};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::Valuation;

pub fn insert_alpha_variant_0_inf(betas: &mut NegativeBetaAlphaSequence0Inf, alpha_tp: usize) {
    betas.satisfactions.insert(alpha_tp);
}

pub fn insert_beta_variant_0_inf(
    betas: &mut NegativeBetaAlphaSequence0Inf,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if let Some(beta) = betas.subscribers.get_mut(tuple) {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        beta.min_tp = min_tp(beta.min_tp, tp);
        beta.max_tp = max_tp(beta.max_tp, tp);
        let res = insert_into_satisfactions(
            beta,
            PastSat0 {
                tp,
                lowest_out: tp,
                seq: 0,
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
    } else {
        let p = PastSats0 {
            satisfactions: vec![PastSat0 {
                tp,
                lowest_out: tp,
                seq: 0,
                highest_out: tp,
            }],
            min_tp: Some(tp),
            max_tp: Some(tp),
        };
        betas.subscribers.insert(tuple.clone(), p);
        vec![tp..tp + 1]
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0Inf,
    alpha_frontier: usize,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (tuple, beta) in betas.subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        let mut updates = Vec::new();
        for (index, b) in beta.satisfactions.iter().enumerate() {
            let lower = max(b.tp, b.highest_out);
            if lower >= alpha_frontier {
                break;
            }

            let Some(intervals) = betas.satisfactions.past_from_to(lower + 1, alpha_frontier)
            else {
                continue;
            };
            updates.push((index, intervals));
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

fn update_loop(sats: &mut PastSats0, updates: Vec<(usize, AntiIntervals)>) -> Vec<Range<usize>> {
    if updates.is_empty() {
        return vec![];
    }

    let number_of_updates = updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, anti_interval) = updates[update_counter].clone();
        let new_highest = match anti_interval {
            AntiIntervals::Literal(a) => a,
            AntiIntervals::Interval(_, b) => b,
            AntiIntervals::InfInterval(_) => {
                unreachable!()
            }
        };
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
            let pending_index = updates[update_counter].0;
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
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}

pub fn clean_up_0_inf(
    beta_alpha: &mut NegativeBetaAlphaSequence0Inf,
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
                    if sub.tp < frontier_tp && sub.highest_out < frontier_tp {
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
