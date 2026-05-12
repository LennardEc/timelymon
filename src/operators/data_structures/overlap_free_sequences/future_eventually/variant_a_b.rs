use std::cmp::{min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionA};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::{find_index_generic, find_neighbours_generic, range_generic};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::compress_updates_ab;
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
    if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if low_ts < interval.get_start() {
            return (0, 0, false);
        }
        let lowest = up_ts.saturating_sub(interval.get_raw_end());
        let highest = low_ts - interval.get_start();
        if lowest > highest {
            return (0, 0, false);
        }
        match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
            Literal(b) => (b, b, true),
            Interval(a, b) => (a, b, true),
            InfinityIntervalsReturn::Empty => (0, 0, false),
        }
    } else {
        (0, 0, false)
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
        return park_a_b(betas, tp, lowest, highest, init);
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
        eventually_insert_a_b_handle_succ(betas, tp, lowest, opt_succ.unwrap())
    } else {
        eventually_handle_pred_succ(betas, lowest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn eventually_handle_pred_succ(
    betas: &mut BetaSatisfactionA,
    lowest: usize,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) =
        remove_loop_future_generic(&mut betas.satisfactions, pred_index + 1, lowest);
    for prev_next in remove_stack.iter() {
        res.push(prev_next.highest + 1..new_elem.lowest);
        new_elem.lowest = prev_next.lowest;
        new_elem.lowest_tp = prev_next.lowest_tp;
    }

    if lowest < new_elem.lowest {
        res.push(lowest..new_elem.lowest);
        new_elem.lowest = lowest;
    }

    let insert_idx = pred_index
        .saturating_sub(offset.saturating_sub(1))
        .min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}

fn park_a_b(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    lowest: usize,
    highest: usize,
    init: bool,
) -> Vec<Range<usize>> {
    betas.min_tp_parked = min_tp(betas.min_tp_parked, tp);
    betas.max_tp_parked = max_tp(betas.max_tp_parked, tp);
    if betas.parked.is_empty() {
        betas
            .parked
            .push(FutureSatA::new((tp, lowest, highest, init)));
    } else {
        let index = find_index_generic(&betas.parked, tp).unwrap();
        betas
            .parked
            .insert(index, FutureSatA::new((tp, lowest, highest, init)));
    }
    vec![]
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

fn eventually_insert_a_b_handle_succ(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    lowest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = &mut betas.satisfactions[index];
    if lowest < succ.lowest {
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }
    succ.lowest_tp = min(succ.lowest_tp, tp);
    ranges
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
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        if let Some(new_upper) =
            handle_eventually_time_a_b(betas.parked[index].highest_tp, obs_seq, time_interval)
        {
            pending_updates.push((betas.parked[index].highest_tp, new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        betas.parked.remove(index - offset);
        offset += 1;
    }

    if betas.parked.is_empty() {
        betas.min_tp_parked = None;
        betas.max_tp_parked = None;
    }

    pending_updates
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
                update_counter += 1;
            } else {
                let new_ind = beta_index.saturating_sub(off_set);
                let beta = &betas.satisfactions[new_ind];
                let mut pred = remove_stack[0].clone();

                if beta.highest < new_highest {
                    results.push(beta.highest + 1..new_highest + 1);
                    pred.highest = new_highest;
                } else {
                    pred.highest = beta.highest;
                }

                for pred_next in remove_stack.iter().skip(1) {
                    results.push(pred_next.highest..pred.lowest);
                    pred.lowest = pred_next.lowest;
                    pred.lowest_tp = pred_next.lowest_tp;
                }

                if new_lowest < pred.lowest {
                    results.push(new_lowest..pred.lowest + 1);
                    pred.lowest = new_lowest;
                }
                pred.highest_tp = beta.highest_tp;
                betas.satisfactions[adjusted_beta_index - off_set] = pred;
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
