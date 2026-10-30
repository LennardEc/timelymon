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

    /// A beta may park dominated, or dominate betas of its subscriber parked
    /// before it.
    fn after_insert(&mut self, tuple: &Valuation) {
        if let Some(sats) = self.subscribers.get_mut(tuple) {
            drop_dominated_parked(&self.satisfactions, sats);
        }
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

    let BetaAlphaSequenceAInf { satisfactions: alphas, subscribers, interval } = beta_alpha;
    let (alphas, interval) = (&*alphas, *interval);
    insert_alpha_subscribers_generic(
        subscribers,
        new_intervals,
        |sats, _new_interval| {
            (!(sats.satisfactions.is_empty() && sats.parked.is_empty())).then_some(())
        },
        |sats, (), new_interval| {
            let emitted = insert_alpha_sats_update_a_generic(
                sats,
                new_interval,
                interval,
                obs_seq,
                Band::SinceOpen,
                unpark_sats,
                insert_unparked,
                insert_alpha_sats_update_sat,
            );
            // The new alphas can join a parked beta's stretch to an earlier
            // beta's.
            drop_dominated_parked(alphas, sats);
            emitted
        },
    )
}

/// Drops the parked betas of a subscriber that an earlier beta of it
/// dominates. A beta at j dominates a later one at k once the alphas after j
/// reach k (all of (j, k] holds): wherever k holds, j holds too, since j's
/// alphas cover k's run and ts(j) <= ts(k) opens j's window, unbounded above,
/// no later. Alphas never leave while a beta below them is kept, so the
/// domination is final. The earlier beta is a parked one that stays, or the
/// last beta of a run, whose record emits all that beta derives. Without
/// this, a key with a B at every time point parks one beta per time point
/// while their window is closed, and every alpha probes them all: quadratic
/// in the time points. A bounded window keeps every beta: there the earlier
/// one leaves the window first.
pub(crate) fn drop_dominated_parked(alphas: &PartialSequence, sats: &mut PastSatsA) {
    let PastSatsA { satisfactions, parked, .. } = sats;
    if parked.is_empty() || (satisfactions.is_empty() && parked.len() < 2) {
        return;
    }
    let reach = |tp: usize| match insert_beta_relevant_sequence(alphas, tp) {
        Interval(_, end) => end,
        Literal(_) => tp,
    };
    let mut runs = satisfactions.iter().peekable();
    // The furthest reach of the betas below the member asked about, and of
    // the kept members at the last time point asked about: copies of one
    // time point do not dominate each other.
    let mut below: Option<usize> = None;
    let mut at: Option<(usize, usize)> = None;
    parked.drop_dead(|rest, _bound| {
        let tp = rest.lo;
        if let Some((_, r)) = at.filter(|(t, _)| *t < tp) {
            below = below.max(Some(r));
            at = None;
        }
        while let Some(run) = runs.next_if(|run| run.current_tp < tp) {
            below = below.max(Some(reach(run.current_tp)));
        }
        if let Some(r) = below.filter(|r| *r >= tp) {
            return (rest.hi.min(r), Probe::<()>::Dead);
        }
        // The member at tp stays, and so does every member up to the first
        // alpha above it: no alpha after them reaches the next one.
        let last = if reach(tp) > tp {
            tp
        } else {
            alphas.get_suffix(tp.saturating_add(1)).map_or(rest.hi, |run| rest.hi.min(run.minimum_of() - 1))
        };
        let r = reach(last);
        at = Some((last, at.map_or(r, |(_, kept)| kept.max(r))));
        (last, Probe::Waiting)
    });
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

#[cfg(test)]
mod dominance_tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast;
    use crate::operators::past_temporal::past_shared_functionalities::since_message_selector;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::time_message::TimeMessage;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::TS;
    use std::collections::BTreeMap;

    fn key(a: usize) -> BetaAlphaSequenceAInf {
        BetaAlphaSequenceAInf {
            satisfactions: PartialSequence::empty(),
            subscribers: HashMap::default(),
            interval: TimeInterval::new(a, TS::INFINITY),
        }
    }

    fn parked(seq: &BetaAlphaSequenceAInf) -> usize {
        seq.subscribers.values().map(|s| s.parked.len()).sum()
    }

    /// The time message of `tp` at `ts`, swept over the key as the operator
    /// sweeps it.
    fn timestamp(seq: &mut BetaAlphaSequenceAInf, obs: &mut ObservationSequence, tp: usize, ts: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let m = TimeMessage::point(tp, ts);
        obs.name(&m);
        match since_message_selector(&m, seq.interval, obs) {
            Some(band) => seq.insert_time_message(obs, band, &m),
            None => Vec::new(),
        }
    }

    /// A B and an A at every time point, timestamp = time point.
    fn every_time_point(a: usize, tps: usize) -> (Vec<usize>, usize) {
        let mut seq = key(a);
        let mut obs = ObservationSequence::init();
        let beta = vec![Int(1)];
        let mut verdicts = Vec::new();
        let mut max_parked = 0;
        for tp in 0..tps {
            for (_, rs) in timestamp(&mut seq, &mut obs, tp, tp) {
                verdicts.extend(rs.into_iter().flatten());
            }
            verdicts.extend(seq.insert_betas(&beta, &[Single(tp)], &mut obs).into_iter().flatten());
            for (_, rs) in seq.insert_alpha(vec![Single(tp)], &mut obs) {
                verdicts.extend(rs.into_iter().flatten());
            }
            max_parked = max_parked.max(parked(&seq));
        }
        verdicts.sort();
        (verdicts, max_parked)
    }

    // The B at 0 dominates every later one, so at most one beta waits for
    // its window at any time, and the verdicts are those of the B at 0 alone:
    // A SINCE [3,*) B holds from timestamp 3 on, each time point once.
    #[test]
    fn a_key_with_a_beta_at_every_time_point_parks_one() {
        let (closed, parked) = every_time_point(100, 50);
        assert_eq!(closed, Vec::<usize>::new());
        assert!(parked <= 2, "parked {parked} betas");
        let (open, parked) = every_time_point(3, 50);
        assert_eq!(open, (3..50).collect::<Vec<_>>());
        assert!(parked <= 2, "parked {parked} betas");
    }

    // A hole in the alphas ends a domination; a copy of a time point does not
    // dominate the other copy; a late earlier beta drops later ones parked
    // before it came.
    #[test]
    fn a_beta_dominates_the_later_ones_its_alphas_reach() {
        let mut seq = key(100);
        let mut obs = ObservationSequence::init();
        let beta = vec![Int(1)];
        for tp in 0..10 {
            timestamp(&mut seq, &mut obs, tp, tp);
        }
        for tp in [1, 2, 3, 5, 6] {
            seq.insert_alpha(vec![Single(tp)], &mut obs);
        }
        // 2 and 3 lie in the alphas after 1; 4 has no alpha, so 5 stays; 6
        // lies in the alphas after 5
        seq.insert_betas(&beta, &[Multiple(2, 3), Single(5), Single(6)], &mut obs);
        seq.insert_betas(&beta, &[Single(5)], &mut obs);
        let members = |seq: &BetaAlphaSequenceAInf| seq.subscribers[&beta].parked.members().map(|(tp, _)| tp).collect::<Vec<_>>();
        assert_eq!(members(&seq), vec![2, 5, 5]);
        seq.insert_betas(&beta, &[Single(1)], &mut obs);
        assert_eq!(members(&seq), vec![1, 5, 5]);
        // the alpha at 4 joins 5's stretch to 1's
        seq.insert_alpha(vec![Single(4)], &mut obs);
        assert_eq!(members(&seq), vec![1]);
    }

    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Event {
        Timestamp(usize),
        Alpha(usize, usize),
        Beta(usize, usize, usize),
    }

    /// Where `subscriber`'s betas make A SINCE [a,*) B hold, from the whole
    /// trace: a beta at j and alphas on all of (j, i] with ts(i) - ts(j) >= a.
    fn holds(ts: &[usize], alphas: &[bool], betas: &[bool], a: usize) -> Vec<usize> {
        (0..ts.len())
            .filter(|&i| (0..=i).rev().take_while(|&j| j == i || alphas[j + 1]).any(|j| betas[j] && ts[i] - ts[j] >= a))
            .collect()
    }

    /// Whether a parked beta of `sats` is dominated: an earlier parked beta,
    /// or the last beta of a run, whose alphas reach it.
    fn keeps_a_dominated_beta(alphas: &PartialSequence, sats: &PastSatsA) -> bool {
        let reach = |tp: usize| match insert_beta_relevant_sequence(alphas, tp) {
            Interval(_, end) => end,
            Literal(_) => tp,
        };
        let earlier: Vec<usize> = sats.satisfactions.iter().map(|r| r.current_tp).chain(sats.parked.members().map(|(tp, _)| tp)).collect();
        sats.parked.members().any(|(k, _)| earlier.iter().any(|&j| j < k && reach(j) >= k))
    }

    // Random keys with two subscribers, every fact and timestamp arriving in
    // a random order (betas and alphas in ranges): each subscriber's verdicts
    // are those of the whole trace, each position once, and after every
    // event no parked beta is dominated. The tally counts the betas that an
    // earlier beta of their subscriber dominates in the whole trace: the
    // cases meet the domination.
    #[test]
    fn a_key_that_drops_dominated_betas_emits_every_verdict_once() {
        let mut rng = Lcg(0x5eed);
        let mut dominated = 0;
        for case in 0..3000 {
            let n = 4 + rng.below(16);
            let a = 1 + rng.below(4);
            let mut ts = Vec::with_capacity(n);
            for tp in 0..n {
                ts.push(if tp == 0 { rng.below(2) } else { ts[tp - 1] + rng.below(3) });
            }
            let alphas: Vec<bool> = (0..n).map(|_| rng.below(4) != 0).collect();
            let betas: Vec<Vec<bool>> = (0..2).map(|_| (0..n).map(|_| rng.below(3) == 0).collect()).collect();
            let mut events: Vec<Event> = (0..n).map(Event::Timestamp).collect();
            let runs = |set: &[bool], event: &dyn Fn(usize, usize) -> Event, events: &mut Vec<Event>, rng: &mut Lcg| {
                let mut tp = 0;
                while tp < n {
                    if !set[tp] {
                        tp += 1;
                        continue;
                    }
                    let mut hi = tp;
                    while hi + 1 < n && set[hi + 1] && rng.below(3) != 0 {
                        hi += 1;
                    }
                    events.push(event(tp, hi));
                    tp = hi + 1;
                }
            };
            runs(&alphas, &|lo, hi| Event::Alpha(lo, hi), &mut events, &mut rng);
            for (s, set) in betas.iter().enumerate() {
                runs(set, &|lo, hi| Event::Beta(s, lo, hi), &mut events, &mut rng);
            }
            for i in (1..events.len()).rev() {
                events.swap(i, rng.below(i + 1));
            }
            let mut seq = key(a);
            let mut obs = ObservationSequence::init();
            let tuple = |s: usize| vec![Int(1), Int(s as i64)];
            let range = |lo: usize, hi: usize| if lo == hi { Single(lo) } else { Multiple(lo, hi) };
            let mut emitted: Vec<BTreeMap<usize, usize>> = vec![BTreeMap::new(); 2];
            let count = |out: Vec<(Valuation, Vec<Range<usize>>)>, emitted: &mut Vec<BTreeMap<usize, usize>>| {
                for (v, rs) in out {
                    let s = if v == tuple(0) { 0 } else { 1 };
                    for tp in rs.into_iter().flatten() {
                        *emitted[s].entry(tp).or_default() += 1;
                    }
                }
            };
            for e in &events {
                match *e {
                    Event::Timestamp(tp) => count(timestamp(&mut seq, &mut obs, tp, ts[tp]), &mut emitted),
                    Event::Alpha(lo, hi) => count(seq.insert_alpha(vec![range(lo, hi)], &mut obs), &mut emitted),
                    Event::Beta(s, lo, hi) => {
                        let out = seq.insert_betas(&tuple(s), &[range(lo, hi)], &mut obs);
                        count(vec![(tuple(s), out)], &mut emitted);
                    }
                }
                for sats in seq.subscribers.values() {
                    assert!(!keeps_a_dominated_beta(&seq.satisfactions, sats), "case {case}: after {e:?} {:?}", sats.parked);
                }
            }
            for s in 0..2 {
                let want: BTreeMap<usize, usize> = holds(&ts, &alphas, &betas[s], a).into_iter().map(|tp| (tp, 1)).collect();
                assert_eq!(emitted[s], want, "case {case}, subscriber {s}: ts {ts:?} alphas {alphas:?} betas {:?} a {a} events {events:?}", betas[s]);
            }
            for set in &betas {
                dominated += (0..n).filter(|&k| set[k] && (0..k).any(|j| set[j] && (j + 1..=k).all(|t| alphas[t]))).count();
            }
        }
        assert!(dominated > 1000, "the cases meet only {dominated} dominated betas");
    }
}
