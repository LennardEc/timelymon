use std::cmp::{max};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{window_offsets, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions};
use crate::operators::data_structures::runs::rules::{Since, SinceTime};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::{alike_answers, before_cuts, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{trim_dead_alpha, init_sat_a, generic_insert_unparked, generic_unpark_sats, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, overlap_a, placement_a};
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

/// A beta holds its record or parks (`placement_a`). Inside a piece
/// (`alike_until`) the betas that hold their records come first, and those
/// records rise with them: their positions start at the first time
/// point after the beta whose timestamp lies a above the beta's or later and
/// end at the end of the alpha stretch after the beta, and these are equal
/// inside a timestamp span and move with the betas, or stay, inside a piece
/// of a span answered by number. The betas that park do so with the end of
/// that alpha stretch, the beta itself or one time point for the whole
/// piece.
impl SubscriberKey for BetaAlphaSequenceAInf {
    type Entry = PastSatsA;
    type Rules = Since;
    /// The alpha runs and the interval.
    type Shared<'a> = (&'a PartialSequence, TimeInterval);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSatsA>) {
        ((&self.satisfactions, self.interval), &mut self.subscribers)
    }

    fn place((alpha, interval): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<PastSatA, StretchBound> {
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        let (sat, init) = insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp);
        placement_a(sat, init)
    }

    /// A beta's record reads the alpha stretch after it, the timestamp of its
    /// time point and the timestamp a above it.
    fn alike_until((alpha, interval): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &window_offsets(*interval, Past)).min(alpha.piece_end(from))
    }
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

    let (out_low, out_up) = match insert_alpha_compute_sat(obs_seq, interval, tp) {
        Some(a) => (a, seq_up),
        None => (tp, tp),
    };
    let (actual_out, init) = overlap_a(tp, tp, seq_up, out_low, out_up);
    (
        init_sat_a(tp, actual_out.start, seq_up, actual_out.end),
        init,
    )
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let interval = beta_alpha.interval;
    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                Band::SinceOpen,
                unpark_sats,
                insert_unparked,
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

    if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
        sat.seq = max(upper, sat.seq);
        upper_op = (sat.highest_out < upper).then_some(upper);
        lower_op = (new_low < sat.lowest_out).then_some(new_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
            if new_low < sat.lowest_out {
                lower_op = Some(new_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(x)) | (Some(x), None) => Some((x, x)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<usize> {
    let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    tp: usize,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }

    let new_interval_op = beta_alpha.satisfactions.get_suffix(tp);
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        |sats| sats.satisfactions.is_empty() && sats.parked.is_empty(),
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
        |s, relevant_interval| select(&s.satisfactions, Band::SinceOpen, relevant_interval),
        |s, _relevant_interval, new_interval| select_parked(&s.parked, Band::SinceOpen, new_interval),
        unpark_sats,
        time_update_sats,
        |s, pending| group_extensions::<_, SinceTime>(&mut s.satisfactions, pending),
        |s, pending| fold_extend::<_, SinceTime>(&mut s.satisfactions, pending).emitted,
        |s, run, obs_seq| insert_unparked(s, run, interval, obs_seq),
    )
}

pub(crate) fn time_update_sats(
    sats: &mut PastSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let new_low = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)?;
        let l = (new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.seq).then_some(sat.seq);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x, y)),
            (Some(x), None) | (None, Some(x)) => Some((x, x)),
            (_, _) => None,
        };
    }

    let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize| -> (Option<usize>, Option<usize>) {
        let l = (new_low <= sat.seq && new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.seq).then_some(sat.seq);
        (l, r)
    };

    match (prev_opt, curr_opt) {
        (Some(prev_new_low), Some(curr_new_low)) => {
            let (ll, rr) = compute_bounds(prev_new_low);
            let (lr, r) = compute_bounds(curr_new_low);

            let lower = ll.into_iter().chain(lr).min();
            let upper = rr.into_iter().chain(r).max();

            match (lower, upper) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (Some(new_low), None) | (None, Some(new_low)) => {
            let (l, r) = compute_bounds(new_low);

            match (l, r) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (_, _) => None,
            }
        }
        (None, None) => None,
    }
}

/// The record of the parked beta at `tp` that the alpha stretch after it,
/// reaching `seq`, places: its positions from the first that both the beta
/// and its window reach up to `seq`; `None` when the window starts above
/// `seq`.
pub(crate) fn unparked_record(tp: usize, seq: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<PastSatA> {
    let new_low = insert_alpha_compute_sat(obs_seq, interval, tp)?;
    let adj_new_low = max(new_low, tp);
    if adj_new_low < new_low || seq < new_low {
        return None;
    }
    Some(PastSatA {
        prev_tp: tp,
        current_tp: tp,
        lowest_out: adj_new_low,
        seq,
        // [lowest_out, highest_out] is the emitted range and everything in
        // [adj_new_low, seq] is proven (ts monotone at or past new_low,
        // alphas contiguous from the beta up to seq); seq is the end of the
        // alpha stretch the unpark raised it to, and lies at or above
        // lowest_out.
        highest_out: seq,
    })
}

/// The parked betas `members` that the alpha stretch `new_interval` places
/// leave the list ([`generic_unpark_sats`]): every stretch concerns every
/// beta.
pub(crate) fn unpark_sats(
    sats: &mut PastSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<ParkedRun<StretchBound>> {
    let (lower, upper) = new_interval.flatten();
    let cuts = [lower.saturating_sub(1), upper.saturating_add(1)];
    generic_unpark_sats(sats, members, new_interval, interval, obs_seq, &cuts, |_| true, unparked_record)
}

/// The parked betas `run` that an alpha stretch placed go into the
/// subscriber's run list ([`generic_insert_unparked`]).
pub(crate) fn insert_unparked(
    sats: &mut PastSatsA,
    run: ParkedRun<StretchBound>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    generic_insert_unparked(sats, run, interval, obs_seq, unparked_record)
}

/// Whether the parked beta at `tp` can still produce a verdict. Its run
/// reaches as far as the alphas after it are contiguous; once that reach lies
/// below the cut, the alpha after it has arrived and is absent, so the run is
/// final. A parked beta has emitted nothing, so it owes verdicts exactly when
/// the window opens inside the final run: ts(reach) >= ts(tp) + a. Timestamps
/// at or below the cut are known; a lookup that finds none keeps the beta.
pub(crate) fn parked_owes(
    alphas: &PartialSequence,
    obs_seq: &mut ObservationSequence,
    a: usize,
    tp: usize,
    frontier_tp: usize,
) -> bool {
    let reach = match insert_beta_relevant_sequence(alphas, tp) {
        Interval(_, end) => end,
        Literal(_) => tp,
    };
    if reach >= frontier_tp {
        return true;
    }
    match (
        obs_seq.new_associated_interval_tp(tp),
        obs_seq.new_associated_interval_tp(reach),
    ) {
        (Some((beta_ts, _)), Some((_, reach_ts))) => reach_ts >= beta_ts.saturating_add(a),
        _ => true,
    }
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceAInf,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
) -> CleanUp {
    // A key without any alpha has no alpha at or below the cut, and all of it
    // has arrived: every retained beta's run, parked or not, is broken right
    // after its reach, exactly as behind a gap. has_gap answers None for a
    // sequence that never held a run, so without this such beta-only keys were
    // never removed.
    let alpha_empty = beta_alpha.satisfactions.is_empty();
    let alpha_gap = alpha_empty || beta_alpha.satisfactions.has_gap(frontier_tp).is_some();
    let verdict = if alpha_gap {
        let alphas = &beta_alpha.satisfactions;
        let a = beta_alpha.interval.get_start();
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |sub| sub.current_tp < frontier_tp && sub.seq < frontier_tp,
                |fs| fs.prev_tp,
            );
            let parked_before = subs.parked.len();
            // Inside a piece of the alpha stretch after the beta and of its
            // timestamp, below the frontier or at and above it, a parked beta
            // reads its reach as itself or one time point for the whole
            // piece, and the timestamps are equal or move with the betas, so
            // the betas that still owe a verdict come first.
            subs.parked.drop_dead(|rest, bound| {
                let end = obs_seq.window_piece_end(rest.lo, rest.hi, &[0]).min(alphas.piece_end(rest.lo));
                alike_answers(rest.lo, before_cuts(rest.lo, end, &[frontier_tp]), bound, |tp, _| {
                    if parked_owes(alphas, obs_seq, a, tp, frontier_tp) {
                        Probe::<()>::Waiting
                    } else {
                        Probe::Dead
                    }
                })
            });
            if subs.parked.len() != parked_before {
                subs.min_tp = subs.exact_min_tp();
            }
            // Fold the parked minimum back into min_tp (see drain core comment;
            // the parked list ascends by tp).
            if let Some((tp, _)) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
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
        .values()
        .flat_map(|subs| subs.satisfactions.first().map(|s| s.prev_tp).into_iter().chain(subs.parked.min_anchor()))
        .min()
        .unwrap_or(usize::MAX);

    trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
