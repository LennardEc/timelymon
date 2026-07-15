use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionA};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::{eventually_handle_pred_succ_generic, eventually_insert_handle_succ_generic, find_neighbours_generic, range_generic};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::{compress_updates_ab, park_a_b_generic, process_unpark_a_b_generic};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_future_generic};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    }
    let (start, end, init) = process_data_eventually_a_b(tp, time_interval, obs_seq);
    eventually_insert_a_b(betas, tp, start, end, init)
}

fn process_data_eventually_a_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> (usize, usize, bool) {
    match handle_eventually_time_a_b(tp, obs_seq, interval) {
        Some(range) => (range.start, range.end, true),
        None => (0, 0, false),
    }
}

fn eventually_insert_a_b(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    lowest: usize,
    highest: usize,
    init: bool,
) -> Vec<Range<usize>> {
    if !init {
        return park_a_b_generic(
            &mut betas.parked,
            &mut betas.min_tp_parked,
            &mut betas.max_tp_parked,
            tp,
            FutureSatA::new((tp, lowest, highest, init)),
        );
    }

    betas.min_tp = min_tp(betas.min_tp, lowest);
    betas.max_tp = max_tp(betas.max_tp, tp);

    let (opt_pred, opt_succ) = find_neighbours_generic(&betas.satisfactions, tp);

    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest, lowest)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(highest, betas.satisfactions[succ_idx].lowest)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() {
            0
        } else {
            opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1)
        };
        betas
            .satisfactions
            .insert(index, FutureSatA::new((tp, lowest, highest, init)));
        vec![lowest..highest + 1]
    } else if pred_overlap && !succ_overlap {
        eventually_insert_a_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        eventually_insert_handle_succ_generic(&mut betas.satisfactions, tp, lowest, opt_succ.unwrap())
    } else {
        eventually_handle_pred_succ_generic(&mut betas.satisfactions, lowest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn eventually_insert_a_b_handle_pred(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    lowest: usize,
    highest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let pred = &mut betas.satisfactions[index];
    pred.highest_tp = tp;

    if highest > pred.highest {
        range.push(pred.highest + 1..highest + 1);
        pred.highest = highest;
    }

    if lowest < pred.lowest {
        range.push(lowest..pred.lowest);
        pred.lowest = lowest;
    }

    range
}

pub fn update_variant_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let (lower_sats, upper_sats) = range_generic(
        relevant_tp.start,
        relevant_tp.end,
        &betas.satisfactions,
        betas.min_tp,
        betas.max_tp,
    );
    let (lower_park, upper_park) = range_generic(
        relevant_tp.start,
        relevant_tp.end,
        &betas.parked,
        betas.min_tp_parked,
        betas.max_tp_parked,
    );

    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none()
    {
        return vec![];
    }

    if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none()
    {
        process_time_eventually_a_b(
            betas,
            time_interval,
            obs_seq,
            lower_sats.unwrap()..upper_sats.unwrap() + 1,
        )
    } else if lower_sats.is_none()
        && upper_sats.is_none()
        && lower_park.is_some()
        && upper_park.is_some()
    {
        let mut res = Vec::new();
        for (sats_tp, sats_range) in process_unpark_eventually_a_b(
            betas,
            time_interval,
            obs_seq,
            lower_park.unwrap()..upper_park.unwrap() + 1,
        ) {
            res.append(&mut eventually_insert_a_b(
                betas,
                sats_tp,
                sats_range.start,
                sats_range.end,
                true,
            ));
        }
        res
    } else {
        let mut res = Vec::new();
        res.append(&mut process_time_eventually_a_b(
            betas,
            time_interval,
            obs_seq,
            lower_sats.unwrap()..upper_sats.unwrap() + 1,
        ));
        for (sats_tp, sats_range) in process_unpark_eventually_a_b(
            betas,
            time_interval,
            obs_seq,
            lower_park.unwrap()..upper_park.unwrap() + 1,
        ) {
            res.append(&mut eventually_insert_a_b(
                betas,
                sats_tp,
                sats_range.start,
                sats_range.end,
                true,
            ));
        }
        res
    }
}

fn process_unpark_eventually_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<(usize, Range<usize>)> {
    process_unpark_a_b_generic(
        &mut betas.parked,
        &mut betas.min_tp_parked,
        &mut betas.max_tp_parked,
        time_interval,
        obs_seq,
        range,
        handle_eventually_time_a_b,
    )
}

fn process_time_eventually_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        let sat = betas.satisfactions[index].clone();
        if sat.lowest_tp == sat.highest_tp {
            if let Some(new_upper) = handle_eventually_time_a_b(
                betas.satisfactions[index].highest_tp,
                obs_seq,
                time_interval,
            ) {
                pending_updates_raw.push((index, new_upper));
            }
        } else {
            if let Some(new_upper) = handle_eventually_time_a_b_2(sat, obs_seq, time_interval) {
                pending_updates_raw.push((index, new_upper));
            }
        }
    }

    if pending_updates_raw.is_empty() {
        return vec![];
    }
    betas.min_tp = min_tp(betas.min_tp, pending_updates_raw.first().unwrap().1.start);
    let (pending_updates, mut decompression_results) =
        compress_updates_ab(pending_updates_raw, &mut betas.satisfactions);
    if pending_updates.is_empty() {
        return decompression_results;
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    let mut results = Vec::new();
    let mut off_set = 0usize;

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start.clone();
        let new_highest = range.end.clone();
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        if adjusted_beta_index == 0 {
            let new_beta = &mut betas.satisfactions[adjusted_beta_index];
            if new_lowest < new_beta.lowest {
                results.push(new_lowest..new_beta.lowest);
                new_beta.lowest = new_lowest;
            }
            if new_highest > new_beta.highest {
                results.push(new_beta.highest + 1..new_highest + 1);
                new_beta.highest = new_highest;
            }
            update_counter += 1;
        } else {
            let (remove_stack, new_offset, new_update_counter) = remove_loop_future_generic(
                &mut betas.satisfactions,
                adjusted_beta_index,
                new_lowest,
            );
            update_counter += new_update_counter;
            off_set += new_offset;

            if remove_stack.is_empty() {
                let new_beta = &mut betas.satisfactions[adjusted_beta_index];
                if new_lowest < new_beta.lowest {
                    results.push(new_lowest..new_beta.lowest);
                    new_beta.lowest = new_lowest;
                }
                if new_highest > new_beta.highest {
                    results.push(new_beta.highest + 1..new_highest + 1);
                    new_beta.highest = new_highest;
                }
            } else {
                let new_ind = beta_index.saturating_sub(off_set);
                let new_beta = betas.satisfactions.get_mut(new_ind).unwrap();
                results.append(&mut merge_bridged_preds_a_b(
                    new_beta,
                    remove_stack,
                    new_lowest,
                    new_highest,
                ));
            }
        }
    }

    results.append(&mut decompression_results);
    results
}

fn handle_eventually_time_a_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    if low_ts < interval.get_start() {
        return None;
    }
    let lowest = up_ts.saturating_sub(interval.get_raw_end());
    let highest = low_ts - interval.get_start();
    if lowest > highest {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
        Literal(b) => Some(b..b),
        Interval(a, b) => Some(a..b),
        InfinityIntervalsReturn::Empty => None,
    }
}

fn handle_eventually_time_a_b_2(
    beta: FutureSatA,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    match (
        handle_eventually_time_a_b(beta.lowest_tp, obs_seq, interval),
        handle_eventually_time_a_b(beta.highest_tp, obs_seq, interval),
    ) {
        (None, None) => None,
        (Some(lower_range), None) => Some(lower_range),
        (None, Some(upper_range)) => Some(upper_range),
        (Some(i), Some(j)) => Some(i.start..j.end),
    }
}

/// Folds bridged predecessor runs into the surviving beta run, mirroring the
/// past dual (process_time_once_a_b's ascending successor fold) downward:
/// nearest-first (descending), because each gap push assumes the pred lies
/// just below the current bottom. The bottom anchor (lowest_tp) follows each
/// absorbed pred and therefore ends at the deepest run's anchor; the beta
/// keeps its own top anchor.
fn merge_bridged_preds_a_b(
    new_beta: &mut FutureSatA,
    remove_stack: Vec<FutureSatA>,
    new_lowest: usize,
    new_highest: usize,
) -> Vec<Range<usize>> {
    let mut results = Vec::new();

    if new_beta.highest < new_highest {
        results.push(new_beta.highest + 1..new_highest + 1);
        new_beta.highest = new_highest;
    }

    for next_pred in remove_stack.into_iter().rev() {
        results.push(next_pred.highest + 1..new_beta.lowest);
        new_beta.lowest_tp = next_pred.lowest_tp;
        new_beta.lowest = next_pred.lowest;
    }

    if new_lowest < new_beta.lowest {
        results.push(new_lowest..new_beta.lowest);
        new_beta.lowest = new_lowest;
    }
    results
}

#[cfg(test)]
mod merge_bridged_tests {
    use super::*;

    fn run(lowest_tp: usize, highest_tp: usize, lowest: usize, highest: usize) -> FutureSatA {
        FutureSatA { lowest_tp, highest_tp, lowest, highest, init: true }
    }

    // Bridge over two disjoint runs with the extension landing inside the
    // deepest one: exactly the two inter-run gaps are emitted (the old seed
    // loop emitted {3,4,5,6} — re-covering already-emitted positions and
    // missing the beta-adjacent gap {8,9} entirely), and the merged run keeps
    // the deepest run's bottom anchor.
    #[test]
    fn two_pred_bridge_emits_exact_gaps_and_keeps_deepest_anchor() {
        let mut beta = run(9, 10, 10, 12);
        let stack = vec![run(1, 1, 2, 3), run(6, 6, 6, 7)];
        let res = merge_bridged_preds_a_b(&mut beta, stack, 3, 12);
        assert_eq!(res, vec![8..10, 4..6]);
        assert_eq!(
            (beta.lowest_tp, beta.highest_tp, beta.lowest, beta.highest),
            (1, 10, 2, 12)
        );
    }

    // Extension in both directions: below every bridged run and above the beta.
    #[test]
    fn extension_below_all_and_above_beta() {
        let mut beta = run(9, 10, 10, 12);
        let stack = vec![run(1, 1, 2, 3), run(6, 6, 6, 7)];
        let res = merge_bridged_preds_a_b(&mut beta, stack, 0, 14);
        assert_eq!(res, vec![13..15, 8..10, 4..6, 0..2]);
        assert_eq!(
            (beta.lowest_tp, beta.highest_tp, beta.lowest, beta.highest),
            (1, 10, 0, 14)
        );
    }
}
