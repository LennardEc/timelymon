use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{insert_into_park, insert_into_satisfactions, insert_into_satisfactions_a};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{PastSats0, PastSatsA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, remove_loop_past_generic};
use crate::types::{Intervals, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::cmp::{max, min};
use std::ops::Range;

/// Drops the alpha positions no verdict can still use. A retained beta at tp j
/// uses only the alpha run above j, and every beta that can still arrive lies
/// above the cut and uses only alpha above itself. So everything at or below
/// min(oldest retained beta - 1, cut) is dead, also when no beta is retained
/// or every retained one lies above the cut: without that, a key that only
/// ever saw alpha facts kept its whole alpha sequence and was never removed.
/// `oldest_beta` is usize::MAX when no beta is retained.
pub fn trim_dead_alpha(satisfactions: &mut PartialSequence, oldest_beta: usize, cut: usize) {
    if oldest_beta == 0 {
        return;
    }
    satisfactions.clean_up((oldest_beta - 1).min(cut));
}

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_suffix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a + 1 == tp {
                    Interval(tp, a)
                } else {
                    Literal(tp)
                }
            }
            Interval(a, b) => {
                if tp + 1 < a || tp >= b {
                    Literal(tp)
                } else {
                    Interval(tp, b)
                }
            }
        },
    }
}

pub fn init_sat_0(tp: usize, lowest_out: usize, seq: usize, highest_out: usize) -> PastSat0 {
    PastSat0 {
        tp,
        lowest_out,
        seq,
        highest_out,
    }
}

pub fn init_sat_a(tp: usize, lowest_out: usize, seq: usize, highest_out: usize) -> PastSatA {
    PastSatA {
        prev_tp: tp,
        current_tp: tp,
        lowest_out,
        seq,
        highest_out,
    }
}

pub fn perform_alpha_updates_a(
    sats: &mut PastSatsA,
    pending_updates: Vec<(usize, usize, usize)>,
) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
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
            new_beta.seq = max(new_beta.seq, next_succ.seq);
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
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
    if lower <= upper && lower > tp {
        (lower..upper, true)
    } else {
        (seq_low..seq_low, false)
    }
}

pub fn perform_time_updates_a(
    sats: &mut PastSatsA,
    pending_updates: Vec<(usize, Range<usize>)>,
) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest = range.start;
        let new_highest = range.end;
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

        // might be out of bounds after modifying the vector add check
        let new_beta = &mut sats.satisfactions[adjusted_beta_index];
        for next_succ in remove_stack {
            results.push(new_beta.highest_out + 1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.seq = max(new_beta.seq, next_succ.seq);
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if new_beta.highest_out < new_highest && new_highest <= new_beta.seq {
            results.push(new_beta.highest_out + 1..new_highest + 1);
            new_beta.highest_out = new_highest;
        }
    }

    results
}

/// Consolidated body of the 0-shape `insert_into_sats` (variant_0_b and variant_0_inf).
/// The "old" stats snapshot is taken BEFORE updating min_tp/max_tp: RangeStats::
/// update_range_general does delta accounting (sum += new - old), so old_min/old_max
/// must be the pre-insert values or a range extension is never registered.
#[inline]
pub fn insert_into_sats_0(
    subscribers: &mut HashMap<Valuation, PastSats0>,
    valuation: &Valuation,
    sat: PastSat0,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let Some(sats) = subscribers.get_mut(valuation) else {
        let res = sat.lowest_out..sat.highest_out + 1;
        let new_sats = PastSats0 {
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions: vec![sat],
        };
        subscribers.insert(valuation.clone(), new_sats);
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

/// Consolidated body of the a-shape `insert_into_sats` (variant_a_b and variant_a_inf).
#[inline]
pub fn insert_into_sats_a(
    subscribers: &mut HashMap<Valuation, PastSatsA>,
    valuation: &Valuation,
    sat: PastSatA,
    init: bool,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    if let Some(sats) = subscribers.get_mut(valuation) {
        let (old_min, old_max, old_len) = (
            sats.min_tp.unwrap_or(0),
            sats.max_tp.unwrap_or(0),
            sats.satisfactions.len(),
        );
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        let res = if init {
            insert_into_satisfactions_a(sats, sat)
        } else {
            insert_into_park(sats, PastSeqA { tp: sat.current_tp, seq: sat.seq })
        };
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
    } else {
        if init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = PastSatsA {
                parked: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                satisfactions: vec![sat],
            };
            subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let new_sats = PastSatsA {
                satisfactions: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: vec![PastSeqA { tp: sat.current_tp, seq: sat.seq }],
            };
            subscribers.insert(valuation.clone(), new_sats);
            vec![]
        }
    }
}

/// Shared alpha-insert update for the past a-family variants (`a_b` / `a_inf`).
/// The two former copies were byte-identical apart from which `relevant_*` scans
/// and which file-local `unpark_sats` / `insert_alpha_sats_update_sat` they used;
/// those are plugged in as function pointers.
#[inline]
pub fn insert_alpha_sats_update_a_generic(
    sats: &mut PastSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_seqs: fn(&[PastSeqA], Intervals) -> Option<(usize, usize)>,
    relevant_sats: fn(&[PastSatA], Intervals) -> Option<(usize, usize)>,
    unpark_sats: fn(
        &mut PastSatsA,
        usize,
        usize,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
    ) -> Vec<PastSatA>,
    update_sat: fn(
        &mut PastSatsA,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
        usize,
    ) -> Option<(usize, usize)>,
) -> Vec<Range<usize>> {
    let park_a_op = relevant_seqs(&sats.parked, new_interval);
    let mut res = Vec::new();
    if park_a_op.is_some() {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in unpark_sats(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions_a(sats, sat));
        }
    }

    let ind_a_op = relevant_sats(&sats.satisfactions, new_interval);
    if ind_a_op.is_none() {
        return res;
    }

    let (lower_ind, upper_ind) = ind_a_op.unwrap();
    let update_distance = lower_ind..upper_ind + 1;
    let mut pending_updates = Vec::with_capacity(update_distance.len());
    for index in update_distance {
        if let Some((new_lower, new_upper)) =
            update_sat(sats, new_interval, interval, obs_seq, index)
        {
            pending_updates.push((index, new_lower, new_upper));
        }
    }

    if pending_updates.is_empty() {
        return res;
    }

    let mut results = perform_alpha_updates_a(sats, pending_updates);
    results.append(&mut res);
    results
}
