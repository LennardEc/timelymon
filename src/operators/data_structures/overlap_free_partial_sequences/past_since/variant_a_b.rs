use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{window_offsets, InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions};
use crate::operators::data_structures::runs::rules::{Since, SinceTime};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::{alike_answers, before_cuts, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequenceA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{trim_dead_alpha, init_sat_a, generic_insert_unparked, generic_unpark_sats, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, overlap_a, placement_a};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

/// A beta holds its record or parks (`placement_a`). Inside a piece
/// (`alike_until`) the betas that hold their records come first, and those
/// records rise with them: their positions start at the first time point
/// after the beta that the window certainly holds and end at the last one
/// that both the window and the alpha stretch after the beta reach, and these
/// are equal inside a timestamp span and move with the betas, or stay, inside
/// a piece of a span answered by number. The betas that park do so with the
/// end of that alpha stretch, the beta itself or one time point for the whole
/// piece.
impl SubscriberKey for BetaAlphaSequenceA {
    type Entry = PastSatsA;
    type Rules = Since;
    /// The alpha runs, the interval and the agenda ceiling.
    type Shared<'a> = (&'a PartialSequence, TimeInterval, &'a mut usize);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSatsA>) {
        ((&self.satisfactions, self.interval, &mut self.seq_ceiling), &mut self.subscribers)
    }

    fn place((alpha, interval, _): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<PastSatA, StretchBound> {
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        let (sat, init) = insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp);
        placement_a(sat, init)
    }

    /// The agenda ceiling takes in the end of the beta's alpha stretch, of a
    /// record and of a parked beta alike.
    fn fold((_, _, seq_ceiling): &mut Self::Shared<'_>, tp: usize, p: &Placement<PastSatA, StretchBound>) {
        let seq = match p {
            Placement::Places(sat) => sat.seq,
            Placement::Parks(bound) => bound.at(tp),
            Placement::Drops => return,
        };
        **seq_ceiling = (**seq_ceiling).max(seq);
    }

    /// A beta's record reads the alpha stretch after it, the timestamp of its
    /// time point and the timestamps a and b above it.
    fn alike_until((alpha, interval, _): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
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
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                Band::SinceReachByFirst,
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
        |s, relevant_interval| select(&s.satisfactions, Band::SinceReachByFirst, relevant_interval),
        |s, relevant_interval, _new_interval| select_parked(&s.parked, Band::SinceReachByFirst, relevant_interval),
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
        let (new_low, new_up) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)?;
        let l = (new_low < sat.lowest_out).then_some(new_low);
        // Cap by the contiguous alpha reach like compute_bounds in the
        // prev_tp != current_tp branch below (and like this file's
        // insert_alpha_sats_update_sat): an uncapped window bound lets
        // the time update's fold bridge successor runs across alpha gaps,
        // emitting spurious verdicts (S9 twin).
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

/// The record of the parked beta at `tp` that the alpha stretch after it,
/// reaching `seq`, places: its positions from the first that both the beta
/// and its window reach up to the last that both its window and the stretch
/// reach; `None` when they do not fit in the window.
pub(crate) fn unparked_record(tp: usize, seq: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<PastSatA> {
    let (new_low, new_up) = insert_alpha_compute_sat(obs_seq, interval, tp)?;
    let adj_new_low = max(new_low, tp);
    let adj_new_up = min(new_up, seq);
    let to_high = adj_new_low > new_up || adj_new_up > new_up;
    let to_low = adj_new_low < new_low || adj_new_up < new_low;
    (!(to_high || to_low)).then_some(PastSatA {
        prev_tp: tp,
        current_tp: tp,
        lowest_out: adj_new_low,
        seq,
        highest_out: adj_new_up,
    })
}

/// The parked betas `members` that the alpha stretch `new_interval` places
/// leave the list ([`generic_unpark_sats`]): a stretch of the beta's own time
/// point alone does not concern it, so their answers also change where the
/// stretch ends and just past where it starts.
pub(crate) fn unpark_sats(
    sats: &mut PastSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<ParkedRun<StretchBound>> {
    let (lower, upper) = new_interval.flatten();
    let cuts = [lower.saturating_sub(1), upper, upper.saturating_add(1), lower.saturating_add(1)];
    generic_unpark_sats(sats, members, new_interval, interval, obs_seq, &cuts, |tp| !(lower >= tp && tp >= upper), unparked_record)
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

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceA,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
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
            |sub| {
                if has_gap && sub.seq < has_gap_opt.unwrap() {
                    true
                } else if sub.current_tp < frontier_tp {
                    // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
                    // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)]
                    // (the bound was a search optimization; sub.current_tp < frontier_tp here,
                    // so this is exactly the segment containing sub.current_tp). A beta below
                    // the clean-up frontier has its timestamp: only a time point settled
                    // without one could lack it, and the timestamp contract rules that out.
                    let beta_ts = _extract_ts(
                        obs_seq.interval_at_capped(sub.current_tp, frontier_tp),
                    )
                    .expect(
                        "SINCE [a,b] clean-up: a beta below the clean-up frontier has no timestamp; \
                         the input breaks the timestamp contract (a time point settles only with its timestamp)",
                    );
                    beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts
                } else {
                    false
                }
            },
            |fs| fs.prev_tp,
        );
        // A parked beta below the frontier goes once its timestamp plus b
        // lies below the frontier's; one without a timestamp stays. Inside a
        // piece of the beta's timestamp below the frontier the timestamps
        // are equal or move with the betas, so those that go come first.
        subs.parked.drop_dead(|rest, bound| {
            let end = before_cuts(rest.lo, obs_seq.window_piece_end(rest.lo, rest.hi, &[0]), &[frontier_tp]);
            alike_answers(rest.lo, end, bound, |tp, _| {
                if tp >= frontier_tp {
                    return Probe::<()>::Waiting;
                }
                // same bounded-lookup replacement as above (tp < frontier_tp here)
                match _extract_ts(obs_seq.interval_at_capped(tp, frontier_tp)) {
                    Some(p_ts) if p_ts + beta_alpha.interval.get_raw_end() < frontier_ts => Probe::Dead,
                    _ => Probe::Waiting,
                }
            })
        });
        // drain_expired_sats_prefix recomputes min_tp from the surviving
        // satisfactions only; parked entries are live state covered by min_tp
        // too (insert lowers it for parked inserts), so fold the surviving
        // parked minimum (the parked list ascends by tp) back in.
        if let Some((tp, _)) = subs.parked.first() {
            subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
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
