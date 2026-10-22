use std::cmp::{min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{window_offsets, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_alpha_sats_update_sat_a, generic_insert_unparked, generic_time_update_sats, generic_unpark_sats};
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{flush_parked_a_generic, resolve_parked_a_generic, init_sat_a, insert_alpha_sats_update_a_generic, insert_beta_relevant_sequence, placement_a};
use crate::operators::data_structures::runs::parked::{ParkedRun, StretchBound};
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, insert_alpha_subscribers_generic, update_time_sats_a_skeleton, update_time_subscribers};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

/// A beta holds its record or parks (`placement_a`), or drops: at time point
/// 0, since a window that starts above 0 holds only time points below the
/// beta, and where `insert_beta_compute_sat` finds that its window lies below
/// timestamp 0. Inside a piece (`alike_until`) the betas that drop come
/// first and the betas that hold their records come last, with records that
/// rise with them: their positions start at the start of the
/// alpha stretch before the beta and end at the last time point whose
/// timestamp lies a below the beta's or earlier, and these are equal inside
/// a timestamp span and move with the betas, or stay, inside a piece of a
/// span answered by number. The betas that park do so with the start of
/// that alpha stretch, the beta itself or one time point for the whole
/// piece.
impl SubscriberKey for BetaAlphaSequenceAInf {
    type Entry = FutureSatsA;
    type Rules = Until;
    /// The alpha runs and the interval.
    type Shared<'a> = (&'a PartialSequence, TimeInterval);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSatsA>) {
        ((&self.satisfactions, self.interval), &mut self.subscribers)
    }

    fn place((alpha, interval): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<FutureSatA, StretchBound> {
        if tp == 0 {
            return Placement::Drops;
        }
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        match insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp) {
            Some((sat, init)) => placement_a(sat, init),
            None => Placement::Drops,
        }
    }

    /// A beta's record reads the alpha stretch before it, the timestamp of
    /// its time point and the timestamp a below it.
    fn alike_until((alpha, interval): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &window_offsets(*interval, Future)).min(alpha.piece_end(from))
    }
}

fn overlap_a_inf(
    tp: usize,
    seq_low: usize,
    seq_high: usize,
    out_high: usize,
) -> (Range<usize>, bool) {
    let upper = min(seq_high, out_high);
    if upper >= seq_low && upper < tp {
        (seq_low..upper, true)
    } else {
        (seq_low..seq_low, false)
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

    let out_up = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        if low_ts < interval.get_start() && up_ts < interval.get_start() {
            return None;
        }
        if low_ts < interval.get_start() {
            // The beta's ts-uncertainty straddles the interval start: the
            // window anchor is unresolved, so park it (sentinel out_up == tp
            // makes overlap_a_inf return init == false) until the timestamp
            // resolves — exactly what the a_b sibling does. Computing from
            // the saturated bound emits positions that are not yet
            // definitively inside [a,*).
            tp
        } else {
            match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
                InfinityIntervalsReturn::Literal(up)
                | InfinityIntervalsReturn::Interval(_, up) => up,
                InfinityIntervalsReturn::Empty => tp,
            }
        }
    } else {
        tp
    };

    let (actual_out, init) = overlap_a_inf(tp, seq_low, tp, out_up);
    Some((
        init_sat_a(tp, seq_low, actual_out.start, actual_out.end),
        init,
    ))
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
                Band::UntilOpen,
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
    let (low_ts, _) = obs_seq.new_associated_interval_tp(tp)?;
    if low_ts < interval.get_start() {
        return None;
    }
    match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
        InfinityIntervalsReturn::Literal(b) | InfinityIntervalsReturn::Interval(_, b) => {
            Some((0, b))
        }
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
        |s, relevant_interval| select(&s.satisfactions, Band::UntilOpen, relevant_interval),
        |s, relevant_interval, _new_interval| select_parked(&s.parked, Band::UntilOpen, relevant_interval),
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
    beta_alpha: &mut BetaAlphaSequenceAInf,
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
    beta_alpha: &mut BetaAlphaSequenceAInf,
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
    beta_alpha: &mut BetaAlphaSequenceAInf,
    frontier_tp: usize,
) -> CleanUp {
    // has_gap answers None for a sequence that never held a run: it cannot
    // tell one that holds none yet. Read where everything up to it is
    // settled, as at the cut here and in the operators' release and
    // capability folds (`settled_gap`), every alpha up to the time point has
    // arrived, and with none there is no alpha run a beta still to come could
    // reach back through: the time point itself is the gap. Without this, a
    // key that only ever saw betas was never removed.
    let gap = beta_alpha
        .satisfactions
        .has_gap(frontier_tp)
        .or_else(|| beta_alpha.satisfactions.is_empty().then_some(frontier_tp));
    if let Some(gap_tp) = gap {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |beta| beta.current_tp < gap_tp,
                |fs| fs.prev_tp,
            );
            // Fold the parked minimum back into min_tp (see drain core comment;
            // the parked list ascends by tp).
            if let Some((tp, _)) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
            }

            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        });

        beta_alpha.satisfactions.clean_up(gap_tp);
        if beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    }
}
