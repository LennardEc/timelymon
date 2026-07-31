use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiIntervals, AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    PastSats0, PastSatsA,
};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::shared_functionalities::{
    max_tp, min_tp, overlaps_or_adjacent, remove_loop_past_generic,
};
use std::cmp::{max, min};
use std::ops::Range;

/// Merge loop shared by the past 0-family `insert_alpha_sats_update`s
/// (variant_0_b and variant_0_inf had byte-identical copies of this loop).
#[inline]
pub fn perform_alpha_merge_updates_0(
    sats: &mut PastSats0,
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
            new_beta.seq = max(new_beta.seq, next_succ.seq);
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}

pub fn find_neighbours_sat_0(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // Order the single entry by the same key its binary search uses
        // (compare_sat_0: [lowest_out, tp]); the bare `lowest_out > tp` test
        // mis-classified an in-range query as a predecessor and let two output
        // ranges merge across a gap. Dual of the future neg_until fix.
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

pub fn find_index_sat_0(tmp: &Vec<PastSat0>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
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
    Some((end + 1) as usize)
}

#[inline]
fn compare_sat_0(tup: &PastSat0, time_point: usize) -> i8 {
    if time_point > tup.tp {
        1
    } else if time_point < tup.lowest_out {
        -1
    } else {
        0
    }
}

pub fn find_neighbours_sat_a(v: &Vec<PastSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // Order by the entry's [prev_tp, current_tp] range (compare_sat_a), not
        // by output-space lowest_out; the cross-space `lowest_out > tp` test
        // returned a phantom predecessor and merged two output ranges across a
        // gap (spurious verdict). Past dual of the future neg_until fix.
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

pub fn find_index_sat_a(tmp: &Vec<PastSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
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
    Some((end + 1) as usize)
}

fn compare_sat_a(tup: &PastSatA, time_point: usize) -> i8 {
    if time_point > tup.current_tp {
        1
    } else if time_point < tup.prev_tp {
        -1
    } else {
        0
    }
}


pub fn find_index_seq_a(tmp: &Vec<PastSeqA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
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

fn compare_seq_a(tup: &PastSeqA, time_point: usize) -> i8 {
    if time_point > tup.tp { 1 } else if time_point < tup.tp { -1 } else { 0 }
}

pub fn insert_into_satisfactions(betas: &mut PastSats0, sat: PastSat0) -> Vec<Range<usize>> {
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

fn insert_handle_pred(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let pred = &mut betas.satisfactions[index];
    pred.tp = max(sat.tp, pred.tp);
    // The merged run must keep the strongest alpha-reach anchor: dropping the
    // fresh sat's seq leaves seq < tp (beta-on-alpha-gap merge) and the
    // relevant_sats_* connect test `seq + 1 >= lower` then skips the run for
    // the very next alpha, losing all verdicts derivable via this beta.
    pred.seq = max(pred.seq, sat.seq);
    let range = pred.highest_out + 1..sat.highest_out + 1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    vec![range]
}

fn insert_handle_succ(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions[index].clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
    }

    for next_succ in
        remove_loop_past_generic(&mut betas.satisfactions, index + 1, sat.highest_out).0
    {
        ranges.push(succ.highest_out + 1..next_succ.lowest_out);
        succ.tp = next_succ.tp;
        succ.seq = max(succ.seq, next_succ.seq);
        succ.highest_out = next_succ.highest_out;
    }

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out + 1..sat.highest_out + 1);
        succ.highest_out = sat.highest_out;
    }

    succ.seq = max(succ.seq, sat.seq);
    betas.satisfactions[index] = succ;
    ranges
}

fn insert_handle_pred_succ(
    betas: &mut PastSats0,
    sat: PastSat0,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest_out + 1..succ.lowest_out);

    let remove_stack =
        remove_loop_past_generic(&mut betas.satisfactions, pred_index, sat.highest_out).0;
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out + 1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.tp = next_succ.tp;
        curr_succ.seq = max(curr_succ.seq, next_succ.seq);
    }

    if sat.highest_out > curr_succ.highest_out {
        res.push(curr_succ.highest_out + 1..sat.highest_out + 1);
        new_elem.highest_out = sat.highest_out;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
    }

    new_elem.tp = curr_succ.tp;
    new_elem.seq = max(new_elem.seq, max(curr_succ.seq, sat.seq));

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}

/// Shared insert-beta for the negative-Since 0-shape variants (0_b, 0_inf).
///
/// The "old" min/max is read BEFORE updating min_tp/max_tp: RangeStats::
/// update_range_general does delta accounting (sum += new - old), so old_min/old_max
/// must be the pre-insert values or a range extension is never registered.
#[inline]
pub fn insert_beta_neg_0(
    subscribers: &mut HashMap<Valuation, PastSats0>,
    tuple: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(beta) = subscribers.get_mut(tuple) else {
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
        subscribers.insert(tuple.clone(), p);
        return vec![tp..tp + 1];
    };

    let (old_min, old_max) = (beta.min_tp.unwrap_or(0), beta.max_tp.unwrap_or(0));
    let old_len = beta.satisfactions.len();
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
}

/// Shared insert-beta for the negative-Since a-shape variants (a_b, a_inf).
/// Fresh parked entries anchor their alpha-sequence at their own `tp` (no
/// alpha coverage observed yet), matching the positive a-variants'
/// `insert_beta_compute_sat` fallback (`seq = tp` when no adjacent alpha).
/// The a-variant `clean_up` reads this via `p.tp.min(p.seq)` to bound the
/// alpha anti-sequence GC; a `0` here would pin `min_tps` to 0 and disable
/// that GC whenever any parked entry exists.
#[inline]
pub fn insert_beta_neg_a(
    subscribers: &mut HashMap<Valuation, PastSatsA>,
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
        let res = insert_into_park(beta, PastSeqA { tp, seq: tp });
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
        let p = PastSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: vec![PastSeqA { tp, seq: tp }],
        };
        subscribers.insert(tuple.clone(), p);
        vec![]
    }
}

pub fn insert_into_park(sats: &mut PastSatsA, sat: PastSeqA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() {
        sats.parked.push(sat);
    } else {
        sats.parked
            .insert(find_index_seq_a(&sats.parked, sat.tp).unwrap(), sat);
    }
    vec![]
}

pub fn insert_into_satisfactions_a(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.satisfactions, sat.current_tp);
    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(sats.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, sats.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if sats.satisfactions.is_empty() {
            0
        } else {
            opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1)
        };
        let res = vec![sat.lowest_out..sat.highest_out + 1];
        sats.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred_a(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ_a(sats, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ_a(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred_succ_a(
    betas: &mut PastSatsA,
    sat: PastSatA,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = vec![new_elem.highest_out + 1..succ.lowest_out];

    let remove_stack =
        remove_loop_past_generic(&mut betas.satisfactions, pred_index, sat.highest_out).0;
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out + 1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.current_tp = next_succ.current_tp;
        curr_succ.seq = max(curr_succ.seq, next_succ.seq);
    }

    if curr_succ.highest_out < sat.highest_out {
        res.push(curr_succ.highest_out + 1..sat.highest_out + 1);
        new_elem.highest_out = sat.highest_out;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
    };

    new_elem.current_tp = max(curr_succ.current_tp, new_elem.current_tp);
    new_elem.seq = max(new_elem.seq, max(curr_succ.seq, sat.seq));

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}

fn insert_handle_pred_a(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let pred = &mut betas.satisfactions[index];
    let mut res = Vec::with_capacity(2);

    if sat.lowest_out < pred.lowest_out {
        res.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
    }

    pred.current_tp = max(pred.current_tp, sat.current_tp);
    pred.seq = max(pred.seq, sat.seq);

    if pred.highest_out < sat.highest_out {
        res.push(pred.highest_out + 1..sat.highest_out + 1);
        pred.highest_out = sat.highest_out
    }

    res
}

fn insert_handle_succ_a(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions[index].clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
    }

    for next_succ in
        remove_loop_past_generic(&mut betas.satisfactions, index + 1, sat.highest_out).0
    {
        ranges.push(succ.highest_out + 1..next_succ.lowest_out);
        succ.current_tp = next_succ.current_tp;
        succ.seq = max(succ.seq, next_succ.seq);
        succ.highest_out = next_succ.highest_out;
    }

    succ.seq = max(succ.seq, sat.seq);

    if succ.current_tp < sat.current_tp {
        ranges.push(succ.highest_out + 1..sat.highest_out + 1);
        succ.current_tp = sat.current_tp;
        succ.highest_out = sat.highest_out;
    }

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out + 1..sat.highest_out + 1);
        succ.highest_out = sat.highest_out;
    }

    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
    betas.satisfactions[index] = succ;
    ranges
}

/// Returns the emitted ranges plus a `dropped` flag: true iff a merge
/// swallowed a successor that had its own pending update. That update's
/// extension is NOT applied this pass, so the caller must rescan to a
/// fixpoint before the state counts as fully extended below the frontier
/// (compute_beta_neg_a does; see the 0-shape twin for the frontier-jump
/// failure this prevents).
pub fn update_loop_a(
    sats: &mut PastSatsA,
    pending_updates: Vec<(usize, usize, usize)>,
) -> (Vec<Range<usize>>, bool) {
    if pending_updates.is_empty() {
        return (vec![], false);
    }
    let mut dropped = false;

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    let mut results = Vec::new();
    let mut off_set = 0usize;
    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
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
                // The swallowed successor's own pending extension is dropped
                // this pass; report it so the caller rescans to a fixpoint.
                dropped = true;
                update_counter += 1;
            } else {
                break;
            }
        }

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        for next_succ in remove_stack {
            results.push(new_beta.highest_out + 1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }
    (results, dropped)
}

/// Shared negative-Since compute_beta for the 0-lower-bound variants (0_b / 0_inf).
/// `make_update` maps (beta tp, alpha anti-interval) to the variant's update
/// payload (0_b: time-window-capped new highest; 0_inf: the raw anti-interval);
/// `extract` reduces that payload to the new highest output tp inside the
/// update loop, at exactly the point the old per-variant update_loop did.
pub(crate) fn compute_beta_neg_0<T, F>(
    subscribers: &mut HashMap<Vec<Constant>, PastSats0>,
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
    // make_update consults obs_seq, whose answers refine as timestamps
    // resolve). The anti-sequence only ever punches alpha holes and alpha
    // data below the frontier is complete, so after a pass at frontier F
    // every scanned entry ends with lower = max(tp, highest_out) either at
    // F - 1 (frontier-capped, still live) or hole-capped: alpha holds at
    // lower + 1 < F, permanently, so past_from_to(lower + 1, _) is None on
    // every later pass. Skipping entries with lower < cursor is therefore
    // output-equivalent. Sole exception: a merge that swallowed a successor
    // whose own pending update was dropped by the index-matching loop leaves
    // a live entity below F - 1; update_loop_neg_0 reports that, and the
    // per-tuple fixpoint loop below immediately rescans until no pending
    // update is dropped, restoring the invariant within this call.
    let skip_below = cursor.as_ref().map_or(0, |c| **c);
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        // Scan + apply to a FIXPOINT within this call: when an extension
        // merges away a successor that had its own pending update,
        // update_loop_neg_0 drops that update and reports it (`dropped`).
        // Deferring the redo to a later invocation is unsound under frontier
        // jumps (reverse delivery is one 0 -> EOS jump): the retained
        // capability is released and clean_up_0_b's gap-gated drain runs
        // before any rescan, silently losing the swallowed anchor's verdicts
        // (missing tp4-6 on data/OpenBugs/t12_min.csv), or a post-EOS rescan
        // emits with `cap = None` and panics. Rescanning re-reads only alpha
        // absence below alpha_frontier - evidence that is already complete -
        // so extra passes can never over-claim; each pass is equivalent to
        // one more invocation at a stationary frontier. Termination: a
        // dropped pass strictly shrank beta.satisfactions (>= 1 successor
        // merged away), so at most len() passes run.
        let mut res = Vec::new();
        loop {
            let mut updates = Vec::new();
            // Entries are sorted with pairwise-disjoint ascending output ranges
            // and ascending tp, so max(tp, highest_out) is monotone and the dead
            // prefix is a true prefix: resume via partition_point (a VALUE
            // cursor, immune to index shifts from merges and cleanup drains).
            let start = beta
                .satisfactions
                .partition_point(|b| max(b.tp, b.highest_out) < skip_below);
            for (index, b) in beta.satisfactions.iter().enumerate().skip(start) {
                let lower = max(b.tp, b.highest_out);
                // PER-RECORD bound. This entry's evidence window starts at
                // `lower + 1`, so its bound is the first live time-point at or
                // above that, and only entries whose window actually crosses a
                // gap are held back. `ceiling` is the tail: `lower` is monotone
                // ascending over the entries, so once it reaches the tail no
                // later entry can progress either and the scan may stop. An
                // entry whose window is empty (`bound == lower + 1`, i.e.
                // `lower + 1` is itself live) is skipped by `past_from_to`
                // returning None, which is how the old `lower >= frontier`
                // guard already handled its boundary case.
                if lower >= cut.ceiling() {
                    break;
                }

                let Some(intervals) = alpha_sats.past_from_to(lower + 1, cut.bound_from(lower + 1))
                else {
                    continue;
                };
                let Some(update) = make_update(b.tp, intervals) else {
                    continue;
                };
                updates.push((index, update));
            }
            let (pass_res, dropped) = update_loop_neg_0(beta, updates, &mut extract);
            res.extend(pass_res);
            if !dropped {
                break;
            }
        }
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
        // Every per-tuple loop above ran to a no-drop fixpoint, so the
        // swallowed-pending-update exception to frontier-finality cannot
        // survive this call and the cursor may always advance.
        // The cursor is PERMANENT, so it may only advance below the lowest
        // live time-point: an entry capped at an island can still progress
        // once that island clears, and skipping it forever would lose its
        // verdicts. With no islands `floor()` is the frontier, unchanged.
        *c = max(*c, cut.floor().saturating_sub(1));
    }
    result
}

fn update_loop_neg_0<T: Clone>(
    sats: &mut PastSats0,
    updates: Vec<(usize, T)>,
    extract: &mut impl FnMut(T) -> usize,
) -> (Vec<Range<usize>>, bool) {
    if updates.is_empty() {
        return (vec![], false);
    }
    let mut dropped = false;

    let number_of_updates = updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, payload) = updates[update_counter].clone();
        let new_highest = extract(payload);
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
                // The swallowed successor had its own pending update whose
                // potential is not fully applied this pass; the merged entity
                // can sit below frontier-1 while still live, so the caller
                // must not advance the frontier-finality cursor.
                dropped = true;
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
    (results, dropped)
}

/// Shared negative-Since compute_beta for the a-lower-bound variants (a_b / a_inf),
/// parameterized by the variant-specific `compute_sats` window computation.
/// The parked scan breaks early on `tp >= cut.ceiling()`: parked is sorted by
/// tp (binary insertion in insert_into_park), so all later entries fail too.
pub(crate) fn compute_beta_neg_a<F>(
    subscribers: &mut HashMap<Vec<Constant>, PastSatsA>,
    alpha_sats: &mut AntiPartialSequence,
    interval: TimeInterval,
    cut: &crate::types::SettledCut,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
    compute_sats: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
{
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        let (old_min, old_max, old_len) = (
            beta.min_tp.unwrap_or(0),
            beta.max_tp.unwrap_or(0),
            beta.satisfactions.len(),
        );
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            if b.tp >= cut.ceiling() {
                break;
            }
            let Some(intervals) = alpha_sats.past_from_to(b.tp + 1, cut.bound_from(b.tp + 1))
            else {
                continue;
            };
            let Some((new_low, new_up)) = compute_sats(obs_seq, interval, b.tp, intervals) else {
                continue;
            };
            remove.push((index, new_low, new_up));
        }

        // Single-pass drain: `remove` holds strictly ascending parked
        // indices, so one retain pass extracts the matched entries (PastSeqA
        // is Copy) and compacts the vec in O(n) — same removed set, same
        // survivor order, and the same ascending emission order as the old
        // remove(index - offset) loop, without its O(n) shift per removal.
        // insert_into_satisfactions_a only touches beta.satisfactions, so
        // extracting first and inserting after is behaviorally identical to
        // the old interleaving.
        let mut extracted = Vec::with_capacity(remove.len());
        let mut hit = 0;
        let mut pos = 0;
        beta.parked.retain(|p| {
            let matched = hit < remove.len() && remove[hit].0 == pos;
            if matched {
                hit += 1;
                extracted.push(*p);
            }
            pos += 1;
            !matched
        });
        for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted) {
            let sat = PastSatA {
                prev_tp: seq.tp,
                current_tp: seq.tp,
                lowest_out: new_low,
                highest_out: new_high,
                seq: seq.seq,
            };
            result.push((tuple.clone(), insert_into_satisfactions_a(beta, sat)));
        }

        // Scan + apply to a fixpoint within this call (same reasoning as the
        // 0-shape compute_beta_neg_0): a dropped pending update leaves a
        // merged run under-extended below the frontier, and under a frontier
        // jump no later invocation can still emit for it (capability
        // released) nor will it survive GC's gap-gated drain. Rescanning
        // re-reads only alpha absence below each entry's own bound (complete
        // evidence), so extra passes cannot over-claim; a dropped pass
        // strictly shrank beta.satisfactions, so at most len() passes run.
        let mut res = Vec::new();
        loop {
            let mut updates = Vec::new();
            for (index, b) in beta.satisfactions.iter().enumerate() {
                let lower = max(b.current_tp, b.highest_out);
                if lower >= cut.ceiling() {
                    break;
                }
                let Some(intervals) = alpha_sats.past_from_to(lower + 1, cut.bound_from(lower + 1))
                else {
                    continue;
                };
                let Some((new_low, new_high)) =
                    time_update_neg(b.prev_tp, b.current_tp, intervals, interval, obs_seq, &compute_sats)
                else {
                    continue;
                };
                updates.push((index, new_low, new_high));
            }

            let (pass_res, dropped) = update_loop_a(beta, updates);
            res.extend(pass_res);
            if !dropped {
                break;
            }
        }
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

#[cfg(test)]
mod insert_merge_seq_tests {
    use super::*;

    // Regression for the 2026-07-15 missing-verdict bug: every insert_handle_*
    // merge must fold the merging sat's (and any absorbed successor's) `seq`
    // with max. Dropping it left merged runs with seq < tp whenever a beta
    // landed on an alpha gap adjacent to the predecessor's output range, and
    // the relevant_sats_* connect test `seq + 1 >= lower` then skipped the run
    // for every later alpha — permanently losing all verdicts derivable via
    // that beta (repro: data/Regression/since_0b_beta_on_alpha_gap.csv).
    //
    // NOTE: PastSat0::eq compares only `tp`, so assert fields individually.

    fn sats0(v: Vec<PastSat0>) -> PastSats0 {
        PastSats0 { satisfactions: v, min_tp: None, max_tp: None }
    }

    // The repro state: pred is the beta@0 run with alphas up to 3 (alpha gap
    // at 4), the fresh sat is beta@4 whose own alpha reach is 4. Adjacency
    // (3 + 1 == 4) routes into insert_handle_pred.
    #[test]
    fn pred_merge_keeps_fresh_sats_seq() {
        let mut betas = sats0(vec![PastSat0 { tp: 0, lowest_out: 0, seq: 3, highest_out: 3 }]);
        let ranges = insert_into_satisfactions(
            &mut betas,
            PastSat0 { tp: 4, lowest_out: 4, seq: 4, highest_out: 4 },
        );
        assert_eq!(ranges, vec![4..5]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (4, 0, 4));
        // Pre-fix this stayed 3 (< tp): the run never connected to alpha 5.
        assert_eq!(run.seq, 4);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    // Succ merge: the fresh sat's alpha reach (8) exceeds the successor
    // run's (6); the merged run must adopt it.
    #[test]
    fn succ_merge_keeps_fresh_sats_seq() {
        let mut betas = sats0(vec![PastSat0 { tp: 6, lowest_out: 5, seq: 6, highest_out: 6 }]);
        let ranges = insert_into_satisfactions(
            &mut betas,
            PastSat0 { tp: 2, lowest_out: 2, seq: 8, highest_out: 4 },
        );
        assert_eq!(ranges, vec![2..5]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (6, 2, 6));
        assert_eq!(run.seq, 8);
    }

    // Succ merge absorbing a further successor: the absorb loop must carry
    // the absorbed run's seq (9), not leave the first successor's (3).
    #[test]
    fn succ_absorb_loop_carries_absorbed_seq() {
        let mut betas = sats0(vec![
            PastSat0 { tp: 3, lowest_out: 3, seq: 3, highest_out: 3 },
            PastSat0 { tp: 8, lowest_out: 6, seq: 9, highest_out: 8 },
        ]);
        let ranges = insert_into_satisfactions(
            &mut betas,
            PastSat0 { tp: 1, lowest_out: 1, seq: 7, highest_out: 7 },
        );
        assert_eq!(ranges, vec![1..3, 4..6]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (8, 1, 8));
        assert_eq!(run.seq, 9);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    // Bridging merge (pred + succ): the surviving element adopts the
    // successor chain's tp, so it must adopt its seq as well.
    #[test]
    fn pred_succ_bridge_carries_succ_seq() {
        let mut betas = sats0(vec![
            PastSat0 { tp: 0, lowest_out: 0, seq: 1, highest_out: 1 },
            PastSat0 { tp: 4, lowest_out: 3, seq: 6, highest_out: 6 },
        ]);
        let ranges = insert_into_satisfactions(
            &mut betas,
            PastSat0 { tp: 2, lowest_out: 2, seq: 2, highest_out: 2 },
        );
        assert_eq!(ranges, vec![2..3]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (4, 0, 6));
        // Pre-fix this stayed 1 (the removed pred's seq): seq < tp again.
        assert_eq!(run.seq, 6);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    fn satsa(v: Vec<PastSatA>) -> PastSatsA {
        PastSatsA { satisfactions: v, parked: vec![], min_tp: None, max_tp: None }
    }

    // Bug 4 twin (2026-07-15): a pending extension that bridges into a
    // successor which ALSO has a pending update must report dropped=true so
    // compute_beta_neg_a rescans to a fixpoint within the same invocation —
    // the deferred-rescan design lost verdicts under frontier jumps (the
    // rescan never came: capability released + GC drained the
    // under-extended run in the same invocation).
    #[test]
    fn update_loop_a_reports_dropped_on_swallowed_pending_update() {
        let mut sats = satsa(vec![
            PastSatA { prev_tp: 1, current_tp: 1, lowest_out: 1, seq: 1, highest_out: 1 },
            PastSatA { prev_tp: 3, current_tp: 3, lowest_out: 3, seq: 3, highest_out: 3 },
            PastSatA { prev_tp: 7, current_tp: 7, lowest_out: 7, seq: 7, highest_out: 7 },
        ]);
        // (index, new_lowest, new_highest): extending run0 to 2 is adjacent to
        // run1 (lowest_out 3) -> run1 swallowed together with its pending (1,3,6).
        let (ranges, dropped) = update_loop_a(&mut sats, vec![(0, 1, 2), (1, 3, 6)]);
        assert!(dropped, "swallowed successor's pending update must be reported");
        assert_eq!(ranges, vec![2..3]);
        assert_eq!(sats.satisfactions.len(), 2);
        assert_eq!(sats.satisfactions[0].current_tp, 3);
        assert_eq!(sats.satisfactions[0].highest_out, 3);
    }

    #[test]
    fn update_loop_a_no_drop_on_disjoint_updates() {
        let mut sats = satsa(vec![
            PastSatA { prev_tp: 1, current_tp: 1, lowest_out: 1, seq: 1, highest_out: 1 },
            PastSatA { prev_tp: 7, current_tp: 7, lowest_out: 7, seq: 7, highest_out: 7 },
        ]);
        let (ranges, dropped) = update_loop_a(&mut sats, vec![(0, 1, 3), (1, 7, 8)]);
        assert!(!dropped);
        assert_eq!(ranges, vec![2..4, 8..9]);
        assert_eq!(sats.satisfactions.len(), 2);
    }
}
