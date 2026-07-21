use std::cmp::{max, min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::insert_into_satisfactions_a;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_a, relevant_seqs_a, PastSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequenceA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{init_sat_a, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, insert_into_sats_a, overlap_a, perform_time_updates_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{compressed_updates_past_ab, drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    valuation: &Valuation,
    tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let (sat, init) = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    // Agenda ceiling fold (PO-S1): covers both the live insert and the parked
    // PastSeqA { seq: sat.seq, .. } analogue.
    beta_alpha.seq_ceiling = beta_alpha.seq_ceiling.max(sat.seq);
    insert_into_sats_a(&mut beta_alpha.subscribers, valuation, sat, init, stats)
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> (PastSatA, bool) {
    let seq_up = if let Interval(_, seq_up) = relevant_seq {
        seq_up
    } else {
        tp
    };

    let (out_low, out_up) = insert_alpha_compute_sat(obs_seq, interval, tp).unwrap_or((tp, tp));

    let (actual_out, init) = overlap_a(tp, tp, seq_up, out_low, out_up);
    (
        init_sat_a(tp, actual_out.start, seq_up, actual_out.end),
        init,
    )
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    // Agenda ceiling fold (PO-S1): each merged interval's upper bounds the
    // `max(upper, seq)` raise and the unpark raise downstream.
    for iv in &new_intervals {
        beta_alpha.seq_ceiling = beta_alpha.seq_ceiling.max(iv.flatten().1);
    }

    let interval = beta_alpha.interval;
    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        stats,
        |sats| {
            (
                sats.min_tp.unwrap_or(0),
                sats.max_tp.unwrap_or(0),
                sats.satisfactions.len(),
            )
        },
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                relevant_seqs_a,
                relevant_sats_a,
                unpark_sats,
                insert_alpha_sats_update_sat,
            )
        },
    )
}

fn insert_alpha_sats_update_sat(
    sats: &mut PastSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    let mut lower_op = None;
    let mut upper_op = None;

    if let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
        sat.seq = max(upper, sat.seq);
        upper_op = (new_up > sat.highest_out).then(|| new_up.min(sat.seq));
        lower_op = (new_low < sat.lowest_out).then_some(new_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some((new_low, _)) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
            if new_low < sat.lowest_out {
                lower_op = Some(new_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (Some(x), None) | (None, Some(x)) => Some((x, x)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<(usize, usize)> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        InfinityIntervalsReturn::Literal(b) => Some((b, b)),
        InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequenceA,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }

    let new_interval_op = beta_alpha.satisfactions.get_suffix(tp);
    // Agenda ceiling fold (PO-S1c): provably redundant — every alpha-interval
    // upper was already folded at insert_alpha (induction over range_insert
    // returns; clean_up only truncates lower bounds) — but kept as defense
    // against future writers so the shadow oracle's edge-equality stays sound.
    if let Some(iv) = new_interval_op {
        beta_alpha.seq_ceiling = beta_alpha.seq_ceiling.max(iv.flatten().1);
    }
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        stats,
        |sats| sats.satisfactions.is_empty() && sats.parked.is_empty(),
        |sats| (sats.min_tp.unwrap_or(0), sats.max_tp.unwrap_or(0), sats.satisfactions.len()),
        |sats| update_time_sats(sats, new_interval_op, interval, obs_seq, &relevant_range, tp),
    )
}

fn update_time_sats(
    sats: &mut PastSatsA,
    new_interval_op: Option<Intervals>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
    _tp: usize,
) -> Vec<Range<usize>> {
    update_time_sats_a_skeleton(
        sats,
        new_interval_op,
        interval,
        obs_seq,
        relevant_range,
        |s, relevant_interval| relevant_sats_a(&s.satisfactions, relevant_interval),
        |s, relevant_interval, _new_interval| relevant_seqs_a(&s.parked, relevant_interval),
        unpark_sats,
        time_update_sats,
        compressed_updates_past_ab,
        perform_time_updates_a,
        insert_into_satisfactions_a,
    )
}

fn time_update_sats(
    sats: &mut PastSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let (new_low, new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)?;
        let l = (new_low < sat.lowest_out).then_some(new_low);
        // Cap by the contiguous alpha reach like compute_bounds in the
        // prev_tp != current_tp branch below (and like this file's
        // insert_alpha_sats_update_sat): an uncapped window bound lets
        // perform_time_updates_a's remove_loop_past_generic bridge successor
        // runs across alpha gaps, emitting spurious verdicts (S9 twin).
        let capped_up = new_up.min(sat.seq);
        let r = (capped_up > sat.highest_out).then_some(capped_up);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x, y)),
            (Some(x), None) | (None, Some(x)) => Some((x, x)),
            (None, None) => None,
        };
    }

    // Handle prev_tp and current_tp separately
    let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize, new_up: usize| -> (Option<usize>, Option<usize>) {
        let l = (new_low <= sat.seq && new_low < sat.lowest_out).then_some(new_low);
        let capped_up = new_up.min(sat.seq);
        let r = (capped_up <= sat.seq && capped_up > sat.highest_out).then_some(capped_up);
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

fn unpark_sats(
    sats: &mut PastSatsA,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<PastSatA> {
    let (lower, upper) = new_interval.flatten();
    let mut to_remove = Vec::new();
    let mut new_sats = Vec::new();

    for index in lower_ind..=upper_ind {
        let Some(sat) = sats.parked.get_mut(index) else { continue; };

        let not_connect = (sat.seq < lower && sat.seq + 1 != lower) || sat.seq > upper;
        let not_relevant = lower >= sat.tp && sat.tp >= upper;
        if not_relevant || not_connect {
            continue;
        }

        sat.seq = max(upper, sat.seq);
        let Some((new_low, new_up)) = insert_alpha_compute_sat(obs_seq, interval, sat.tp) else { continue; };

        let adj_new_low = max(new_low, sat.tp);
        let adj_new_up = min(new_up, sat.seq);
        let to_high = adj_new_low > new_up || adj_new_up > new_up;
        let to_low = adj_new_low < new_low || adj_new_up < new_low;
        if to_high || to_low { continue; }

        new_sats.push(PastSatA {
            prev_tp: sat.tp,
            current_tp: sat.tp,
            lowest_out: adj_new_low,
            seq: sat.seq,
            highest_out: adj_new_up,
        });
        to_remove.push(index);
    }


    for i in to_remove.into_iter().rev() { sats.parked.remove(i); }
    new_sats
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceA,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    stats: &mut RangeStats,
) -> CleanUp {
    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }

    let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
    let has_gap = has_gap_opt.is_some();

    // tp-based equivalent of observations[find_index_tp(&observations, frontier_tp)]
    let frontier_ts_opt = _extract_ts(obs_seq.interval_at(frontier_tp));

    if frontier_ts_opt.is_none() {
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();

    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            subs.max_tp,
            stats,
            |sub| {
                if has_gap && sub.seq < has_gap_opt.unwrap() {
                    true
                } else if sub.current_tp < frontier_tp {
                    // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
                    // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)]
                    // (the bound was a search optimization; sub.current_tp < frontier_tp here,
                    // so this is exactly the segment containing sub.current_tp)
                    let beta_ts = _extract_ts(
                        obs_seq.interval_at_capped(sub.current_tp, frontier_tp),
                    )
                    .unwrap();
                    beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts
                } else {
                    false
                }
            },
            |fs| fs.prev_tp,
        );
        subs.parked.retain(|p| {
            if p.tp >= frontier_tp {
                return true;
            }
            // same bounded-lookup replacement as above (p.tp < frontier_tp here)
            match _extract_ts(obs_seq.interval_at_capped(p.tp, frontier_tp)) {
                Some(p_ts) => p_ts + beta_alpha.interval.get_raw_end() >= frontier_ts,
                None => true,
            }
        });
        // drain_expired_sats_prefix recomputes min_tp from the surviving
        // satisfactions only; parked entries are live state covered by min_tp
        // too (insert lowers it for parked inserts), so fold the surviving
        // parked minimum (parked is sorted by tp) back in.
        if let Some(p) = subs.parked.first() {
            subs.min_tp = Some(subs.min_tp.map_or(p.tp, |m| m.min(p.tp)));
        }
        !subs.satisfactions.is_empty() || !subs.parked.is_empty()
    });
    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        Keep
    };

    let min_tps = beta_alpha
        .subscribers
        .values()
        .flat_map(|subs| {
            subs.satisfactions
                .first()
                .map(|s| s.prev_tp)
                .into_iter()
                .chain(subs.parked.iter().map(|p| p.tp.min(p.seq)).min())
        })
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
