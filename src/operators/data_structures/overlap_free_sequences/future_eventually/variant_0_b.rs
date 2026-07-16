use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::shared_functionalities::{
    eventually_handle_pred_succ_generic, eventually_insert_handle_succ_generic,
    find_neighbours_generic, range_generic,
};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::compress_updates_0b;
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_future_generic};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let tmp_sats = process_data_eventually_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tp);
    eventually_insert_0_b(betas, tp, tmp_sats.start, tmp_sats.end)
}

fn process_data_eventually_0_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Range<usize> {
    match handle_eventually_time_0_b(tp, obs_seq, interval) {
        Some(a) => a..tp,
        None => tp..tp,
    }
}

fn eventually_insert_0_b(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    lowest: usize,
    highest: usize,
) -> Vec<Range<usize>> {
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
            .insert(index, FutureSat0::new((tp, lowest, highest)));
        vec![lowest..highest + 1]
    } else if pred_overlap && !succ_overlap {
        eventually_insert_0_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        eventually_insert_handle_succ_generic(&mut betas.satisfactions, tp, lowest, opt_succ.unwrap())
    } else {
        eventually_handle_pred_succ_generic(&mut betas.satisfactions, lowest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn eventually_insert_0_b_handle_pred(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    lowest: usize,
    highest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let pred = &mut betas.satisfactions[index];
    pred.tp = min(tp, pred.tp);
    range.push(pred.highest + 1..highest + 1);
    if lowest < pred.lowest {
        range.push(lowest..pred.lowest);
        pred.lowest = lowest;
    }
    pred.highest = max(pred.highest, highest);
    range
}

pub fn update_variant_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    match range_generic(
        relevant_tp.start,
        relevant_tp.end,
        &betas.satisfactions,
        betas.min_tp,
        betas.max_tp,
    ) {
        (Some(lower_ind), Some(upper_ind)) => {
            process_time_eventually_0_b(betas, time_interval, obs_seq, lower_ind..upper_ind + 1)
        }
        _ => {
            vec![]
        }
    }
}

fn process_time_eventually_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_lower) =
            handle_eventually_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval)
        {
            pending_updates_raw.push((index, new_lower));
        }
    }

    if pending_updates_raw.is_empty() {
        return vec![];
    }
    betas.min_tp = min_tp(betas.min_tp, pending_updates_raw.first().unwrap().1);
    let (pending_updates, mut decompression_results) =
        compress_updates_0b(pending_updates_raw, &mut betas.satisfactions);
    if pending_updates.is_empty() {
        return decompression_results;
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, tmp_off_set, tmp_update_counter) =
            remove_loop_future_generic(&mut betas.satisfactions, adjusted_beta_index, new_lowest);
        off_set += tmp_off_set;
        update_counter += tmp_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut betas.satisfactions[new_ind];

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest + 1..new_beta.lowest);
            new_beta.lowest = next_pred.lowest;
            new_beta.tp = min(next_pred.tp, new_beta.tp);
        }

        if new_lowest < new_beta.lowest {
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
        }
    }

    results.append(&mut decompression_results);
    results
}

fn handle_eventually_time_0_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    // Zero-width escape hatch (mirrors future_until variant_0_b): when the
    // timestamp is exact and the window collapses (EVENTUALLY[0,0], or the
    // subtraction saturated at ts 0), equal-timestamp positions below the
    // beta are still valid outputs; fall through to the exact-ts query.
    // Some(beta_tp) (no downward extension) is only the right answer while
    // the timestamp is unresolved (low_ts < up_ts).
    if up_low >= low_ts && up_ts != low_ts {
        return Some(beta_tp);
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        Literal(a) | Interval(a, _) => Some(a),
        InfinityIntervalsReturn::Empty => None,
    }
}

#[cfg(test)]
mod test {
    use super::handle_eventually_time_0_b;
    use crate::operators::data_structures::observation_sequence::InfinityIntervals::{InfInterval, Interval, Literal};
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::timeunits::{TimeInterval, TS};

    // Sibling of the NegUntil 0_b zero-width hatch (2026-07-16): resolved
    // collapse must fall through to the exact-ts query, not short-circuit.
    #[test]
    fn eventually_saturated_ts0_extends_down() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Literal(1, 0), Literal(2, 0), InfInterval(3, 0),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        assert_eq!(Some(0), handle_eventually_time_0_b(2, &mut obs, interval));
    }

    #[test]
    fn eventually_zero_zero_extends_down() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 5), Literal(1, 5), Literal(2, 5), InfInterval(3, 5),
        ]);
        let interval = TimeInterval::new(0, TS::new(0));
        assert_eq!(Some(0), handle_eventually_time_0_b(2, &mut obs, interval));
    }

    // Unresolved timestamp keeps the conservative no-extension answer.
    #[test]
    fn eventually_unresolved_keeps_conservative_answer() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Interval(1, 2, 0, 3), Literal(3, 3), InfInterval(4, 3),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        assert_eq!(Some(2), handle_eventually_time_0_b(2, &mut obs, interval));
    }
}
