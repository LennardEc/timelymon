use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{window_offsets, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::{Future};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_alpha_sats_update_sat_a, generic_insert_unparked, generic_time_update_sats, overlap_a, generic_unpark_sats};
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::runs::parked::{alike_answers, before_cuts, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceA};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{flush_parked_a_generic, resolve_parked_a_generic, init_sat_a, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, placement_a};
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

/// A beta holds its record or parks (`placement_a`), or drops: at time point
/// 0, since a window that starts above 0 holds only time points below the
/// beta, and where `insert_beta_compute_sat` finds that its window lies below
/// timestamp 0. Inside a piece (`alike_until`) the betas that drop come
/// first and the betas that hold their records come last, with records that
/// rise with them: their positions start at the first time
/// point that both the window and the alpha stretch before the beta reach
/// and end at the last one before the beta that the window certainly holds,
/// and these are equal inside a timestamp span and move with the betas, or
/// stay, inside a piece of a span answered by number. The betas that park do
/// so with the start of that alpha stretch, the beta itself or one time
/// point for the whole piece.
impl SubscriberKey for BetaAlphaSequenceA {
    type Entry = FutureSatsA;
    type Rules = Until;
    /// The alpha runs, the interval and the agenda ceiling.
    type Shared<'a> = (&'a PartialSequence, TimeInterval, &'a mut usize);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSatsA>) {
        ((&self.satisfactions, self.interval, &mut self.tp_ceiling), &mut self.subscribers)
    }

    fn place((alpha, interval, _): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<FutureSatA, StretchBound> {
        if tp == 0 {
            return Placement::Drops;
        }
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        match insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp) {
            Some((sat, init)) => placement_a(sat, init),
            None => Placement::Drops,
        }
    }

    /// The agenda ceiling takes in every beta's time point, also of a beta
    /// that drops: a ceiling that stays too high costs time, never a verdict.
    fn fold((_, _, tp_ceiling): &mut Self::Shared<'_>, _tuple: &Valuation, tp: usize, _p: &Placement<FutureSatA, StretchBound>) {
        **tp_ceiling = (**tp_ceiling).max(tp);
    }

    /// A beta's record reads the alpha stretch before it, the timestamp of
    /// its time point and the timestamps a and b below it.
    fn alike_until((alpha, interval, _): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &window_offsets(*interval, Future)).min(alpha.piece_end(from))
    }
}

fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<(FutureSatA, bool)> {
    let seq_low = if let Interval(seq_low, _) = relevant_seq {
        seq_low
    } else {
        tp
    };
    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if low_ts < interval.get_start() && up_ts < interval.get_start() {
            return None;
        }

        let lowest = up_ts.saturating_sub(interval.get_raw_end());
        let highest = low_ts.saturating_sub(interval.get_start());
        let valid = (lowest < highest) || (up_ts == low_ts && up_ts >= interval.get_start());
        if valid {
            match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
                InfinityIntervalsReturn::Literal(b) => (b, b),
                InfinityIntervalsReturn::Interval(a, b) => (a, b),
                InfinityIntervalsReturn::Empty => (tp, tp),
            }
        } else {
            (tp, tp)
        }
    } else {
        (tp, tp)
    };

    let (actual_out, init) = overlap_a(tp, seq_low, tp, out_low, out_up);
    Some((
        init_sat_a(tp, seq_low, actual_out.start, actual_out.end),
        init,
    ))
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
                Band::UntilReach,
                unpark_sats,
                insert_unparked,
                insert_alpha_sats_update_sat,
            )
        },
    )
}

fn insert_alpha_sats_update_sat(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    generic_insert_alpha_sats_update_sat_a(
        sats,
        new_interval,
        interval,
        obs_seq,
        index,
        insert_alpha_compute_sat,
    )
}

pub(crate) fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<(usize, usize)> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let lower = up_ts.saturating_sub(interval.get_raw_end());
    let upper = low_ts.saturating_sub(interval.get_start());
    let valid = (lower < upper) || (up_ts == low_ts && up_ts >= interval.get_start());
    if !valid {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(lower, upper, Future) {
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

    let new_interval_op = beta_alpha.satisfactions.get_prefix(tp);
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        |sats| sats.satisfactions.is_empty() && sats.parked.is_empty(),
        |sats| update_time_sats(sats, new_interval_op, interval, obs_seq, &relevant_range, tp),
    )
}

fn update_time_sats(
    sats: &mut FutureSatsA,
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
        |s, relevant_interval| select(&s.satisfactions, Band::UntilReach, relevant_interval),
        |s, relevant_interval, _new_interval| select_parked(&s.parked, Band::UntilReach, relevant_interval),
        unpark_sats,
        time_update_sats,
        |s, pending| group_extensions::<_, Until>(&mut s.satisfactions, pending),
        |s, pending| fold_extend::<_, Until>(&mut s.satisfactions, pending).emitted,
        |s, run, obs_seq| insert_unparked(s, run, interval, obs_seq),
    )
}

fn time_update_sats(
    sats: &mut FutureSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<(usize, usize)> {
    generic_time_update_sats(sats, interval, obs_seq, index, insert_alpha_compute_sat)
}

fn unpark_sats(
    sats: &mut FutureSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<ParkedRun<StretchBound>> {
    generic_unpark_sats(
        sats,
        members,
        new_interval,
        interval,
        obs_seq,
        insert_alpha_compute_sat,
    )
}

fn insert_unparked(
    sats: &mut FutureSatsA,
    run: ParkedRun<StretchBound>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    generic_insert_unparked(sats, run, interval, obs_seq, insert_alpha_compute_sat)
}

/// End-of-stream parked-beta conversion; see flush_parked_a_generic.
pub fn flush_parked(
    beta_alpha: &mut BetaAlphaSequenceA,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    flush_parked_a_generic(
        &beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        beta_alpha.interval,
        obs_seq,
        insert_alpha_compute_sat,
    )
}

/// Due-window resolution of the parked betas whose outcome is final under
/// `cut`; see resolve_parked_a_generic.
pub fn resolve_parked(
    beta_alpha: &mut BetaAlphaSequenceA,
    obs_seq: &mut ObservationSequence,
    cut: &SettledCut,
    convert: bool,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    resolve_parked_a_generic(
        &beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        beta_alpha.interval,
        obs_seq,
        cut,
        convert,
        insert_alpha_compute_sat,
    )
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequenceA,
    frontier_tp: usize,
) -> CleanUp {
    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            |beta| beta.current_tp < frontier_tp,
            |fs| fs.prev_tp,
        );
        // the parked betas below the frontier go
        subs.parked.drop_dead(|rest, bound| {
            alike_answers(rest.lo, before_cuts(rest.lo, rest.hi, &[frontier_tp]), bound, |tp, _| {
                if tp >= frontier_tp {
                    Probe::<()>::Waiting
                } else {
                    Probe::Dead
                }
            })
        });
        // Fold the surviving parked minimum back into min_tp (see drain core
        // comment; the parked list ascends by tp).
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
    if frontier_tp > 0 {
        beta_alpha.satisfactions.clean_up(frontier_tp - 1);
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
