use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{overlap_0, update_time_subscribers};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::perform_alpha_merge_updates_0;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{relevant_sats_0, PastSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence, insert_into_sats_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::shared_functionalities::remove_loop_past_generic;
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
    // Agenda ceiling fold (PO-S1): covers seq init incl. the OOO `seq = tp`
    // fallback.
    beta_alpha.seq_ceiling = beta_alpha.seq_ceiling.max(sat.seq);
    insert_into_sats_0(&mut beta_alpha.subscribers, valuation, sat, stats)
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

    let (out_low, out_up) = match insert_alpha_compute_sat(obs_seq, interval, tp) {
        Some(b) => (tp, b),
        None => (tp, tp),
    };

    let actual_out = overlap_0(tp, seq, out_low, out_up);
    init_sat_0(tp, actual_out.start, seq, actual_out.end)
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

    // Agenda ceiling fold (PO-S1): each merged interval's upper is the exact
    // bound of the guarded `sat.seq = upper` raise below.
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
        |sats, new_interval| relevant_sats_0(&sats.satisfactions, new_interval),
        |sats, (lower, upper), new_interval| {
            insert_alpha_sats_update(sats, lower, upper, new_interval, interval, obs_seq)
        },
    )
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
    perform_alpha_merge_updates_0(sats, pending_updates)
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
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        stats,
        |_| false,
        |sats| (sats.min_tp.unwrap_or(0), sats.max_tp.unwrap_or(0), sats.satisfactions.len()),
        |sats| update_time_sats(sats, interval, obs_seq, &relevant_range),
    )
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
            new_beta.seq = new_beta.seq.max(next_succ.seq);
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
        // An output range can never extend past the contiguous alpha reach
        // (`sat.seq`): uncapped, update_time_sats' remove_loop_past_generic
        // absorbs successor runs across alpha gaps and emits the bridging
        // range as (spurious) verdicts. Mirrors the cap the alpha-insert
        // path (insert_alpha_sats_update_multiple) already applies.
        .map(|new_up| new_up.min(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0,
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
                } else if sub.tp < frontier_tp {
                    // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
                    // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)]
                    // (sub.tp < frontier_tp here, so this is exactly the containing segment)
                    // Unresolved ts: cannot prove this entry is out of
                    // window, so report NOT-expired rather than unwrapping
                    // None (conservative: GC deferred, live state kept).
                    // Pre-fix this unwrap aborted the worker at w>1.
                    match _extract_ts(obs_seq.interval_at_capped(sub.tp, frontier_tp)) {
                        Some(beta_ts) => {
                            beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts
                        }
                        None => false,
                    }
                } else {
                    false
                }
            },
            |fs| fs.tp,
        );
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
