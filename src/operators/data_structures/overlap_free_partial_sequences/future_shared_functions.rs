use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::types::{Intervals, Valuation};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_future_generic};
use crate::timeunits::TimeInterval;
use std::cmp::{max, min};
use std::ops::Range;

#[inline]
pub fn perform_alpha_merge_updates_0(
    sats: &mut FutureSats0,
    pending_updates: Vec<(usize, usize)>,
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
        let (beta_index, new_lowest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) =
            remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.tp = min(next_pred.tp, new_beta.tp);
            new_beta.seq = next_pred.seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }

    results
}

pub fn find_neighbours_sat_0(v: &Vec<FutureSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // Order the single entry with the SAME key its binary search uses
        // (compare_sat_0: the range [lowest_out, tp]); the old `lowest_out > tp`
        // test alone mis-classified a query that falls inside that range as a
        // predecessor, letting insert_into_satisfactions merge two output ranges
        // across a real gap (spurious neg_until verdict). See find_neighbours_sat_a.
        if compare_sat_0(&v[0], tp) == 1 {
            (Some(0), None)
        } else {
            (None, Some(0))
        }
    } else {
        let index = find_index_sat_0(v, tp);
        if index.is_none() {
            (Some(v.len() - 1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind - 1), None)
            } else {
                (Some(ind - 1), Some(ind))
            }
        }
    }
}

pub fn find_index_sat_0(tmp: &Vec<FutureSat0>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat_0(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat_0(tup: &FutureSat0, time_point: usize) -> i8 {
    if time_point > tup.tp {
        1
    } else if time_point < tup.lowest_out {
        -1
    } else {
        0
    }
}

pub fn find_neighbours_sat_a(v: &Vec<FutureSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // Order by the entry's beta-tp range [prev_tp, current_tp] -- the same
        // key find_index_sat_a / compare_sat_a use for len > 1 -- NOT by
        // lowest_out. lowest_out lives in OUTPUT-tp space while `tp` is a beta
        // current_tp; comparing across the two spaces mis-orders an entry whose
        // output range sits below the query even though its beta_tp is above.
        // That returned a phantom predecessor, so insert_into_satisfactions_a
        // merged two output ranges across a real gap and emitted a spurious
        // neg_until verdict in the timepoint between them (delivery-order
        // dependent, since it needs both straddling betas already parked).
        if compare_sat_a(&v[0], tp) == 1 {
            (Some(0), None)
        } else {
            (None, Some(0))
        }
    } else {
        let index = find_index_sat_a(v, tp);
        if index.is_none() {
            (Some(v.len() - 1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind - 1), None)
            } else {
                (Some(ind - 1), Some(ind))
            }
        }
    }
}

pub fn find_index_sat_a(tmp: &Vec<FutureSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat_a(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat_a(tup: &FutureSatA, time_point: usize) -> i8 {
    if time_point > tup.current_tp {
        1
    } else if time_point < tup.prev_tp {
        -1
    } else {
        0
    }
}

pub fn find_index_seq_a(tmp: &Vec<FutureSeqA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_seq_a(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    Some((end + 1) as usize)
}

fn compare_seq_a(tup: &FutureSeqA, time_point: usize) -> i8 {
    if time_point > tup.tp {
        1
    } else if time_point < tup.tp {
        -1
    } else {
        0
    }
}

pub fn insert_into_satisfactions(betas: &mut FutureSats0, sat: FutureSat0) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_0(&betas.satisfactions, sat.tp);

    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, betas.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() {
            0
        } else {
            opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1)
        };
        let res = vec![sat.lowest_out..sat.highest_out + 1];
        betas.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(betas, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(betas, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) =
        remove_loop_future_generic(&mut betas.satisfactions, index, sat.lowest_out);
    offset += tmp_offset;

    let pred = &mut betas.satisfactions[index - offset];
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        range.push(prev_next.highest_out + 1..pred.lowest_out);
        pred.lowest_out = prev_next.lowest_out;
        pred.seq = prev_next.seq;
        pred.tp = prev_next.tp;
    }

    if pred.highest_out < sat.highest_out {
        range.push(pred.highest_out + 1..sat.highest_out + 1);
        pred.highest_out = sat.highest_out;
    }

    if sat.lowest_out < pred.lowest_out {
        range.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
        pred.seq = sat.seq;
    }

    pred.tp = min(pred.tp, sat.tp);
    range
}

fn insert_handle_succ(betas: &mut FutureSats0, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
    let succ = &mut betas.satisfactions[index];
    let mut ranges = Vec::new();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.seq = sat.seq;
    }
    succ.tp = min(succ.tp, sat.tp);
    ranges
}

fn insert_handle_pred_succ(
    betas: &mut FutureSats0,
    sat: FutureSat0,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) =
        remove_loop_future_generic(&mut betas.satisfactions, pred_index + 1, sat.lowest_out);
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        res.push(prev_next.highest_out + 1..new_elem.lowest_out);
        new_elem.lowest_out = prev_next.lowest_out;
        new_elem.seq = prev_next.seq;
        new_elem.tp = prev_next.tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
        new_elem.seq = sat.seq;
    }

    let insert_idx = pred_index
        .saturating_sub(offset.saturating_sub(1))
        .min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}

/// Shared insert-beta for the negative-Until 0-shape variants (0_b, 0_inf).
///
/// The "old" min/max is read BEFORE updating min_tp/max_tp: RangeStats::
/// update_range_general does delta accounting (sum += new - old), so old_min/old_max
/// must be the pre-insert values or a range extension is never registered.
#[inline]
pub fn insert_beta_neg_0(
    subscribers: &mut HashMap<Valuation, FutureSats0>,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(beta) = subscribers.get_mut(tuple) else {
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
        subscribers.insert(tuple.clone(), p);
        return vec![tp..tp + 1];
    };

    let (old_min, old_max) = (beta.min_tp.unwrap_or(0), beta.max_tp.unwrap_or(0));
    let old_len = beta.satisfactions.len();
    beta.min_tp = min_tp(beta.min_tp, tp);
    beta.max_tp = max_tp(beta.max_tp, tp);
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

/// Shared insert-beta for the negative-Until a-shape variants (a_b, a_inf).
/// Fresh parked entries anchor their alpha-sequence at their own `tp` (no
/// alpha coverage observed yet), matching the positive a-variants'
/// `insert_beta_compute_sat` fallback (`seq = tp` when no adjacent alpha).
#[inline]
pub fn insert_beta_neg_a(
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if let Some(beta) = subscribers.get_mut(tuple) {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        beta.min_tp = min_tp(beta.min_tp, tp);
        beta.max_tp = max_tp(beta.max_tp, tp);
        let res = insert_into_park(beta, FutureSeqA { tp, seq: tp });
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
        let p = FutureSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: vec![FutureSeqA { tp, seq: tp }],
        };
        subscribers.insert(tuple.clone(), p);
        vec![]
    }
}

pub fn insert_into_park(sats: &mut FutureSatsA, sat: FutureSeqA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() {
        sats.parked.push(sat);
    } else {
        sats.parked
            .insert(find_index_seq_a(&sats.parked, sat.tp).unwrap(), sat);
    }
    vec![]
}

pub fn insert_into_satisfactions_a(betas: &mut FutureSatsA, sat: FutureSatA) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_a(&betas.satisfactions, sat.current_tp);

    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, betas.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() {
            0
        } else {
            opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1)
        };
        let res = vec![sat.lowest_out..sat.highest_out + 1];
        betas.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred_a(betas, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ_a(betas, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ_a(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred_a(
    betas: &mut FutureSatsA,
    sat: FutureSatA,
    index: usize,
) -> Vec<Range<usize>> {
    let mut range = Vec::new();
    let mut offset: usize = 0;

    let (remove_stack, tmp_offset, _) =
        remove_loop_future_generic(&mut betas.satisfactions, index, sat.lowest_out);
    offset += tmp_offset;

    let pred = &mut betas.satisfactions[index - offset];
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        range.push(prev_next.highest_out + 1..pred.lowest_out);
        pred.lowest_out = prev_next.lowest_out;
        pred.seq = prev_next.seq;
        pred.prev_tp = prev_next.prev_tp;
    }

    if pred.highest_out < sat.highest_out {
        range.push(pred.highest_out + 1..sat.highest_out + 1);
        pred.highest_out = sat.highest_out;
    }

    if sat.lowest_out < pred.lowest_out {
        range.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
        pred.seq = sat.seq;
    }

    pred.prev_tp = min(pred.prev_tp, sat.prev_tp);
    pred.current_tp = max(pred.current_tp, sat.current_tp);
    range
}

fn insert_handle_succ_a(
    betas: &mut FutureSatsA,
    sat: FutureSatA,
    index: usize,
) -> Vec<Range<usize>> {
    let succ = &mut betas.satisfactions[index];
    let mut ranges = Vec::new();
    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.seq = sat.seq;
    }
    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
    ranges
}

fn insert_handle_pred_succ_a(
    betas: &mut FutureSatsA,
    sat: FutureSatA,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let mut new_elem = betas.satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) =
        remove_loop_future_generic(&mut betas.satisfactions, pred_index + 1, sat.lowest_out);
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        res.push(prev_next.highest_out + 1..new_elem.lowest_out);
        new_elem.lowest_out = prev_next.lowest_out;
        new_elem.seq = prev_next.seq;
        new_elem.prev_tp = prev_next.prev_tp;
    }

    if sat.lowest_out < new_elem.lowest_out {
        res.push(sat.lowest_out..new_elem.lowest_out);
        new_elem.lowest_out = sat.lowest_out;
        new_elem.seq = sat.seq;
    }

    let insert_idx = pred_index
        .saturating_sub(offset.saturating_sub(1))
        .min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}

pub fn perform_time_updates_a(
    sats: &mut FutureSatsA,
    pending_updates: Vec<(usize, Range<usize>)>,
) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start;
        let new_highest = range.end;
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

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
            new_beta.seq = next_pred.seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

pub fn overlap_a(
    tp: usize,
    seq_low: usize,
    seq_high: usize,
    out_low: usize,
    out_high: usize,
) -> (Range<usize>, bool) {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper && upper < tp {
        (lower..upper, true)
    } else {
        (seq_low..seq_low, false)
    }
}

pub fn perform_alpha_updates_a(
    sats: &mut FutureSatsA,
    pending_updates: Vec<(usize, usize, usize)>,
) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    let mut results = Vec::new();
    let mut off_set = 0usize;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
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

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest_out + 1..new_beta.lowest_out);
            new_beta.lowest_out = next_pred.lowest_out;
            new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
            new_beta.seq = next_pred.seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }
    }
    results
}

pub fn generic_time_update_sats<F>(
    sats: &mut FutureSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
    compute_sat: F,
) -> Option<(usize, usize)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let (new_low, new_up) = compute_sat(obs_seq, interval, sat.current_tp)?;
        let adj_low = max(new_low, sat.seq);
        let adj_up = min(new_up, sat.current_tp);

        let l = (adj_low < sat.lowest_out).then_some(adj_low);
        let r = (adj_up > sat.highest_out).then_some(adj_up);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x, y)),
            (Some(x), None) | (None, Some(x)) => Some((x, x)),
            (None, None) => None,
        };
    }

    let prev_opt = compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize, new_up: usize| -> (Option<usize>, Option<usize>) {
        let capped_low = new_low.max(sat.seq);
        let l = (capped_low <= sat.current_tp && capped_low < sat.lowest_out).then_some(capped_low);
        let capped_up = new_up.min(sat.current_tp);
        let r = (capped_up <= sat.current_tp && capped_up > sat.highest_out).then_some(capped_up);
        (l, r)
    };

    match (prev_opt, curr_opt) {
        (Some((prev_low, prev_up)), Some((curr_low, curr_up))) => {
            let (ll, lr) = compute_bounds(prev_low, prev_up);
            let (ul, ur) = compute_bounds(curr_low, curr_up);

            let lower = ll.into_iter().chain(lr).min();
            let upper = ul.into_iter().chain(ur).max();

            match (lower, upper) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (Some((new_low, new_up)), None) | (None, Some((new_low, new_up))) => {
            let (l, r) = compute_bounds(new_low, new_up);
            match (l, r) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (None, None) => None,
    }
}

pub fn generic_unpark_sats<F>(
    sats: &mut FutureSatsA,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Vec<FutureSatA>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let (lower, upper) = new_interval.flatten();
    let mut to_remove: Vec<usize> = Vec::new();
    let mut new_sats = Vec::new();

    for index in lower_ind..=upper_ind {
        let Some(sat) = sats.parked.get_mut(index) else {
            continue;
        };

        let connect = sat.tp <= upper
            || sat.tp == upper + 1
            || upper >= sat.seq
            || upper + 1 == sat.seq;
        let relevant = lower <= sat.seq || sat.tp < upper;
        if !(relevant && connect) { continue; }

        sat.seq = min(sat.tp, lower);
        let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.tp) else {
            continue;
        };
        let adj_new_low = max(new_low, sat.seq);
        let adj_new_up = min(new_up, sat.tp);
        let to_high = adj_new_low > new_up || adj_new_up > new_up;
        let to_low = adj_new_low < new_low || adj_new_up < new_low;
        if to_high || to_low {
            continue;
        }

        new_sats.push(FutureSatA {
            prev_tp: sat.tp,
            current_tp: sat.tp,
            seq: sat.seq,
            lowest_out: adj_new_low,
            highest_out: adj_new_up,
        });
        to_remove.push(index);
    }

    // to_remove is ascending; deleting via one retain pass keeps the same
    // survivors in the same order as the old descending remove() loop (pure
    // deletion: new_sats is already built, so removal order is unobservable).
    let mut hit = 0;
    let mut pos = 0;
    sats.parked.retain(|_| {
        let matched = hit < to_remove.len() && to_remove[hit] == pos;
        if matched {
            hit += 1;
        }
        pos += 1;
        !matched
    });
    new_sats
}

pub fn generic_insert_alpha_sats_update_sat_a<F>(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
    compute_sat: F,
) -> Option<(usize, usize)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    let connects_to_tp = upper + 1 == sat.seq || upper >= sat.seq;
    let relevant = lower < sat.seq || sat.current_tp < upper;
    if !(connects_to_tp && relevant) {
        return None;
    }

    let mut lower_op = None;
    let mut upper_op = None;

    if let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.current_tp) {
        sat.seq = min(lower, sat.seq);
        let adj_low = new_low.max(sat.seq);
        let adj_up = new_up.min(sat.current_tp);

        upper_op = (adj_up > sat.highest_out).then_some(adj_up);
        lower_op = (adj_low < sat.lowest_out).then_some(adj_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some((new_low, _)) = compute_sat(obs_seq, interval, sat.prev_tp) {
            let adj_low = new_low.max(sat.seq);
            // Improve-only, matching the past-Since a-variants and
            // generic_time_update_sats: a bound already justified by the
            // current_tp computation must not be discarded when the prev_tp
            // computation yields nothing better.
            if adj_low < sat.lowest_out {
                lower_op = Some(adj_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(x)) | (Some(x), None) => Some((x, x)),
        (None, None) => None,
    }
}

/// Time rule for the bounded NOT UNTIL variants. `dead_below` is the first tp
/// whose timestamp reaches ts(frontier_tp) - b (safe_cut_off). A beta still
/// to come lies above the cut, so its window starts at or above that
/// timestamp: no position below `dead_below` can get a verdict again, which
/// is also where the operator holds its output capability. Runs whose output
/// lies below it, parked betas below it (every position they could emit lies
/// at or below their tp, and compute_sats already ran with all of it known)
/// and the alpha positions below it are dead. Returns whether the key then
/// holds nothing: no subscriber and no alpha at or above `dead_below`. The
/// alpha at `dead_below - 1` can survive only as the start of the last run,
/// which holds_no_alpha_above accounts for.
fn clean_up_neg_future_dead_below<S>(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, S>,
    dead_below: usize,
    mut drain: impl FnMut(&mut S, usize) -> bool,
) -> bool {
    if dead_below == 0 {
        return false;
    }
    subscribers.retain(|_, subs| drain(subs, dead_below));
    satisfactions.clean_up(dead_below - 1);
    subscribers.is_empty() && satisfactions.holds_no_alpha_above(dead_below - 1)
}

#[inline]
pub fn clean_up_neg_future_0(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, FutureSats0>,
    frontier_tp: usize,
    dead_below: Option<usize>,
    stats: &mut RangeStats,
) -> CleanUp {
    if let Some(gap_tp) = satisfactions.has_gap(frontier_tp) {
        subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                // Expire on the OUTPUT top, not on `tp` (see FutureSat0). The
                // neg 0-shape merges through the same insert_into_satisfactions
                // that min-folds `tp`, so it inherits the same hazard: an entry
                // dropped while its emitted output still reaches at or above
                // the gap gets its positions re-derived and re-emitted.
                |beta| beta.highest_out < gap_tp,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        });

        satisfactions.clean_up(gap_tp);
    }
    // The sequence always ends in an unbounded NOT-alpha run, so it is never
    // empty, and without a time bound the key must keep its last alpha: a
    // beta arbitrarily far ahead reaches back to it. Only the bounded
    // variants ever let a key go.
    let done = dead_below.map_or(false, |dead_below| {
        clean_up_neg_future_dead_below(satisfactions, subscribers, dead_below, |subs, dead_below| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |beta| beta.highest_out < dead_below,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        })
    });
    if done {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

#[inline]
pub fn clean_up_neg_future_a(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, FutureSatsA>,
    frontier_tp: usize,
    dead_below: Option<usize>,
    stats: &mut RangeStats,
) -> CleanUp {
    if let Some(gap_tp) = satisfactions.has_gap(frontier_tp) {
        subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |beta| beta.current_tp < gap_tp,
                |fs| fs.prev_tp,
            );
            // Fold the parked minimum back into min_tp (see drain core comment;
            // parked is sorted by tp) — keeps the operator's min_tp()
            // quick-reject sound for parked entries below the alpha frontier.
            if let Some(p) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        });

        satisfactions.clean_up(gap_tp);
    }
    // See clean_up_neg_future_0: only the bounded variants let a key go.
    let done = dead_below.map_or(false, |dead_below| {
        clean_up_neg_future_dead_below(satisfactions, subscribers, dead_below, |subs, dead_below| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                subs.max_tp,
                stats,
                |beta| beta.highest_out < dead_below,
                |fs| fs.prev_tp,
            );
            let parked_before = subs.parked.len();
            subs.parked.retain(|p| p.tp >= dead_below);
            if subs.parked.len() != parked_before {
                subs.min_tp = subs.exact_min_tp();
            } else if let Some(p) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        })
    });
    if done {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

/// Shared negative-Until compute_beta for the 0-lower-bound variants (0_b / 0_inf).
/// `make_update` maps (beta tp, alpha anti-interval) to the variant's update
/// payload (0_b: time-window-capped new lowest; 0_inf: the raw anti-interval);
/// `extract` reduces that payload to the new lowest output tp inside the
/// update loop, at exactly the point the old per-variant update_loop did.
pub(crate) fn compute_beta_neg_0<T, F>(
    subscribers: &mut HashMap<Vec<Constant>, FutureSats0>,
    alpha_sats: &mut AntiPartialSequence,
    cut: &crate::types::SettledCut,
    cursor: Option<&mut usize>,
    stats: &mut RangeStats,
    mut make_update: F,
    mut extract: impl FnMut(T) -> usize,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    T: Clone,
    F: FnMut(usize, AntiIntervals) -> Option<T>,
{
    // Frontier-finality scan cursor (0_inf only; 0_b passes None because its
    // make_update consults obs_seq, whose answers refine over time). The
    // future query future_from_to(b.tp) depends only on the run low bound of
    // the anti-run containing tp; alpha holes below the frontier are
    // permanent, so once an entry with tp < F has been processed its query
    // result is frozen and re-processing is a strict no-op (new_lowest >=
    // lowest_out, no adjacent pred to merge, no emission). The prefix with
    // tp < cursor can therefore be skipped verbatim; dropping its no-op
    // updates leaves update_loop's off_set/emissions byte-identical because
    // remove_loop_future_generic always advances the pending cursor by
    // exactly one and no-ops contribute zero offset.
    let skip_below = cursor.as_ref().map_or(0, |c| **c);
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        let mut updates = Vec::new();
        // Entries are sorted by tp; resume after the frozen prefix (VALUE
        // cursor + partition_point: immune to index shifts from merges and
        // cleanup drains). enumerate().skip keeps absolute indices.
        let start = beta.satisfactions.partition_point(|b| b.tp < skip_below);
        for (index, b) in beta.satisfactions.iter().enumerate().skip(start) {
            // PER-RECORD gate on the evidence BELOW the record. A beta at b.tp
            // satisfies an anchor i < b.tp when alpha is absent on [i, b.tp):
            // its own position is irrelevant (future_from_to already skips an
            // alpha there), but every position the run reaches down to must be
            // settled, or an alpha arriving there later would have cut it.
            // Reading only below `settled_down_from(b.tp)` gives both: the
            // record is admitted while its own position is still live (its
            // claim need not have arrived, the limit does not wait for it), and
            // a live island below it bounds the run instead of being read as
            // alpha-free. The tail's first time-point can still be a record,
            // so the scan stops only above it.
            if b.tp > cut.ceiling() {
                break;
            }
            let low = cut.settled_down_from(b.tp);
            if low < b.tp {
                if let Some(intervals) = alpha_sats.future_from_to(b.tp) {
                    if let Some(update) = make_update(b.tp, intervals.clamp_lower(low)) {
                        updates.push((index, update));
                    }
                }
            }
        }
        let res = update_loop_neg_0(beta, updates, &mut extract);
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
    if let Some(c) = cursor {
        // PERMANENT skip cursor: only below the lowest LIVE time-point, since
        // an entry capped at an island resumes once that island clears.
        *c = max(*c, cut.floor());
    }
    result
}

fn update_loop_neg_0<T: Clone>(
    sats: &mut FutureSats0,
    updates: Vec<(usize, T)>,
    extract: &mut impl FnMut(T) -> usize,
) -> Vec<Range<usize>> {
    if updates.is_empty() {
        return vec![];
    }

    let number_of_updates = updates.len() - 1;
    let mut update_counter = 0;

    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, payload) = updates[update_counter].clone();
        let new_lowest = extract(payload);

        let adjusted_beta_index = beta_index.saturating_sub(off_set);
        let (remove_stack, new_off_set, new_update_counter) =
            remove_loop_future_generic(&mut sats.satisfactions, adjusted_beta_index, new_lowest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_ind = beta_index.saturating_sub(off_set);
        let new_beta = &mut sats.satisfactions[new_ind];

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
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

/// Shared negative-Until update loop for the a-lower-bound variants (a_b / a_inf);
/// the two per-variant local copies were byte-identical.
pub(crate) fn update_loop_neg_a(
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

        // nearest-first (descending): each gap push assumes the pred lies just below
        // the current bottom; ascending order over-emits and strands lowest_out/seq
        for next_pred in remove_stack.into_iter().rev() {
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

#[cfg(test)]
mod merge_update_tests {
    use super::*;

    fn sat(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSat0 {
        FutureSat0 { tp, seq, lowest_out, highest_out }
    }

    fn sats(v: Vec<FutureSat0>) -> FutureSats0 {
        FutureSats0 { satisfactions: v, min_tp: None, max_tp: None }
    }

    // A time update reaching into the deepest of several bridged runs: the merged
    // run must keep the deepest run's bottom and its (tp, seq) anchor pair, and
    // emit exactly the gaps between the bridged runs — nothing twice, nothing
    // inverted.
    #[test]
    fn multi_pred_merge_extension_inside_deepest() {
        let mut s = sats(vec![sat(1, 1, 2, 3), sat(6, 6, 6, 7), sat(10, 9, 10, 12)]);
        let res = perform_alpha_merge_updates_0(&mut s, vec![(2, 3)]);
        assert_eq!(res, vec![8..10, 4..6]);
        assert_eq!(s.satisfactions.len(), 1);
        let m = &s.satisfactions[0];
        assert_eq!((m.tp, m.seq, m.lowest_out, m.highest_out), (1, 1, 2, 12));
    }

    // Extension below every bridged run: the bottom extends to new_lowest, the
    // anchors still come from the deepest run.
    #[test]
    fn multi_pred_merge_extension_below_all() {
        let mut s = sats(vec![sat(1, 1, 2, 3), sat(6, 6, 6, 7), sat(10, 9, 10, 12)]);
        let res = perform_alpha_merge_updates_0(&mut s, vec![(2, 0)]);
        assert_eq!(res, vec![8..10, 4..6, 0..2]);
        let m = &s.satisfactions[0];
        assert_eq!((m.tp, m.seq, m.lowest_out, m.highest_out), (1, 1, 0, 12));
    }
}
