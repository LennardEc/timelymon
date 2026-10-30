use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{find_index_neg, AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAInf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_a, negated_beta_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::runs::parked::{one_by_one, Probe, StretchBound};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::runs::rules::Since;

/// Every beta parks (`negated_beta_a`).
impl SubscriberKey for NegativeBetaAlphaSequenceAInf {
    type Entry = PastSatsA;
    type Rules = Since;
    type Shared<'a> = ();

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSatsA>) {
        ((), &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<PastSatA, StretchBound> {
        negated_beta_a(tp)
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAInf,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    drop_dominated_parked(betas, cut);
    compute_beta_neg_a(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        betas.interval,
        cut,
        obs_seq,
        compute_sats,
    )
}

/// Drops the parked betas that an earlier beta of their subscriber dominates
/// (`PastSatsA::drop_dominated`). A beta at j dominates a later one at k once
/// no alpha lies in (j, k] and the alpha input has settled all of it: wherever
/// k holds, j holds too, since j's NOT-alpha run covers k's and ts(j) <=
/// ts(k) opens j's window, unbounded above, no later. An absence is final only
/// where it is settled. Without this, a key with a B at every time point and
/// no A parks one beta per time point while their window is closed, and every
/// activation probes them all: quadratic in the time points. A bounded window
/// keeps every beta: there the earlier one leaves the window first.
fn drop_dominated_parked(betas: &mut NegativeBetaAlphaSequenceAInf, cut: &SettledCut) {
    let NegativeBetaAlphaSequenceAInf { satisfactions: alpha, subscribers, .. } = betas;
    let alpha = &*alpha;
    for sats in subscribers.values_mut() {
        // The end of the settled NOT-alpha run right after tp.
        let reach = |tp: usize| {
            let alpha_after = alpha.first_alpha_after(tp).unwrap_or(usize::MAX);
            alpha_after.min(cut.bound_from(tp + 1)) - 1
        };
        // Up to the first absence of an alpha above tp, every member has an
        // alpha right after it.
        let own_until = |tp: usize| match find_index_neg(&alpha.satisfactions, tp + 1).and_then(|i| alpha.satisfactions.get(i)) {
            Some(run) => run.low().max(tp + 1) - 1,
            None => usize::MAX,
        };
        sats.drop_dominated(reach, own_until);
    }
}

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let tmp_res = match obs_seq.associated_lower_bound_ts(up_ts + interval.get_start()) {
        InfinityIntervalsReturn::Literal(b) => Some(b),
        InfinityIntervalsReturn::Interval(a, _) => Some(a),
        _ => None,
    };

    let new_low = tmp_res?;
    match intervals {
        AntiIntervals::Literal(low) => {
            if low >= new_low {
                Some((low, low))
            } else {
                None
            }
        }
        AntiIntervals::Interval(low, up) => {
            if new_low > up {
                None
            } else {
                Some((if new_low >= low { new_low } else { low }, up))
            }
        }
        _ => None,
    }
}

/// Whether the parked beta at `tp` can still produce a verdict. Its run is the
/// NOT-alpha run right after it; once an alpha at or below the cut ends that
/// run, the run is final. A parked beta has emitted nothing, so it owes
/// verdicts exactly when the window opens inside the final run:
/// ts(reach) >= ts(tp) + a. Timestamps at or below the cut are known; a lookup
/// that finds none keeps the beta. Mirror of the positive SINCE [a,*) rule.
fn parked_owes(
    alpha: &mut AntiPartialSequence,
    obs_seq: &mut ObservationSequence,
    a: usize,
    tp: usize,
    frontier_tp: usize,
) -> bool {
    if tp >= frontier_tp {
        return true;
    }
    // The run from tp + 1, clipped to the cut; None: alpha at tp + 1.
    let reach = match alpha.past_from_to(tp + 1, frontier_tp + 1) {
        None => tp,
        Some(AntiIntervals::Literal(end)) | Some(AntiIntervals::Interval(_, end)) => end,
        Some(AntiIntervals::InfInterval(_)) => return true,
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

pub fn clean_up_a_inf(
    beta_alpha: &mut NegativeBetaAlphaSequenceAInf,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    window: bool,
) -> CleanUp {
    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        let alpha = &mut beta_alpha.satisfactions;
        let a = beta_alpha.interval.get_start();
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |sub| sub.current_tp < frontier_tp && sub.highest_out < frontier_tp,
                |fs| fs.prev_tp,
            );
            let parked_before = subs.parked.len();
            subs.parked.drop_dead(one_by_one(|tp, _: &mut StretchBound| {
                if parked_owes(alpha, obs_seq, a, tp, frontier_tp) {
                    Probe::<()>::Waiting
                } else {
                    Probe::Dead
                }
            }));
            if subs.parked.len() != parked_before {
                subs.min_tp = subs.exact_min_tp();
            }
            // Fold the parked minimum back into min_tp (see drain core comment;
            // the parked list ascends by tp) — keeps the key's slot
            // quick-reject sound for parked entries below the alpha frontier.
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

    combined_verdict(
        verdict,
        alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
    )
}

#[cfg(test)]
mod dominance_tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{open, view_of};
    use crate::progress::settled::SettledView;
    use crate::progress::time_message::TimeMessage;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::TS;
    use std::collections::BTreeMap;

    fn key(a: usize) -> NegativeBetaAlphaSequenceAInf {
        NegativeBetaAlphaSequenceAInf {
            satisfactions: AntiPartialSequence::empty(),
            subscribers: HashMap::default(),
            interval: TimeInterval::new(a, TS::INFINITY),
        }
    }

    fn parked(seq: &NegativeBetaAlphaSequenceAInf) -> usize {
        seq.subscribers.values().map(|s| s.parked.len()).sum()
    }

    /// The activation once every time point below `settled` is settled.
    fn activate(seq: &mut NegativeBetaAlphaSequenceAInf, obs: &mut ObservationSequence, settled: usize, eos: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        activate_on(seq, obs, &SettledView::scalar(settled), eos)
    }

    /// The activation with the settled set `view`.
    fn activate_on(seq: &mut NegativeBetaAlphaSequenceAInf, obs: &mut ObservationSequence, view: &SettledView, eos: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        seq.compute_sats(&view.cut(eos), obs)
    }

    /// The settled set whose time points below `settled.len()` are those
    /// `settled` marks, live from `settled.len()` on.
    fn view_marking(settled: &[bool]) -> SettledView {
        let mut live = Vec::new();
        for (tp, done) in settled.iter().enumerate() {
            match live.last_mut() {
                Some((_, hi)) if !*done && *hi + 1 == tp => *hi = tp,
                _ if !*done => live.push((tp, tp)),
                _ => {}
            }
        }
        live.push(open(settled.len()));
        view_of(&live)
    }

    /// A B at every time point (timestamp = time point), an A at `alphas`,
    /// every time point settled right after its facts.
    fn every_time_point(a: usize, tps: usize, alphas: &[usize]) -> (Vec<usize>, usize) {
        let mut seq = key(a);
        let mut obs = ObservationSequence::init();
        let beta = vec![Int(1)];
        let mut verdicts = Vec::new();
        let mut max_parked = 0;
        for tp in 0..tps {
            obs.name(&TimeMessage::point(tp, tp));
            if alphas.contains(&tp) {
                seq.insert_alphas(&[Single(tp)], &mut obs);
            }
            verdicts.extend(seq.insert_betas(&beta, &[Single(tp)], &mut obs).into_iter().flatten());
            for (_, rs) in activate(&mut seq, &mut obs, tp + 1, tp + 1) {
                verdicts.extend(rs.into_iter().flatten());
            }
            max_parked = max_parked.max(parked(&seq));
        }
        verdicts.sort();
        (verdicts, max_parked)
    }

    // The B at 0 dominates every later B up to the first A; the A at 20 ends
    // that, and the B at 20 starts the next run: (NOT A) SINCE [3,*) B holds
    // on 3..=19 and from 23 on.
    #[test]
    fn a_key_with_a_beta_at_every_time_point_parks_few() {
        let (closed, parked) = every_time_point(100, 50, &[]);
        assert_eq!(closed, Vec::<usize>::new());
        assert!(parked <= 2, "parked {parked} betas");
        let (open, parked) = every_time_point(3, 50, &[20]);
        assert_eq!(open, (3..20).chain(23..50).collect::<Vec<_>>());
        assert!(parked <= 2, "parked {parked} betas");
    }

    // An absence dominates only where it is settled; an alpha ends it, also
    // one that arrives late inside the settled stretch it waited for.
    #[test]
    fn a_beta_dominates_the_later_ones_only_over_a_settled_absence() {
        let mut seq = key(100);
        let mut obs = ObservationSequence::init();
        let beta = vec![Int(1)];
        for tp in 0..12 {
            obs.name(&TimeMessage::point(tp, tp));
        }
        seq.insert_alphas(&[Single(4)], &mut obs);
        seq.insert_betas(&beta, &[Multiple(1, 3), Multiple(5, 7), Single(9)], &mut obs);
        let members = |seq: &NegativeBetaAlphaSequenceAInf| seq.subscribers[&beta].parked.members().map(|(tp, _)| tp).collect::<Vec<_>>();
        // nothing settled: every beta stays
        activate(&mut seq, &mut obs, 0, 12);
        assert_eq!(members(&seq), vec![1, 2, 3, 5, 6, 7, 9]);
        // 0..=6 settled: 1 dominates 2 and 3, the alpha at 4 ends that, 5
        // dominates 6; 7 lies past the settled stretch
        activate(&mut seq, &mut obs, 7, 12);
        assert_eq!(members(&seq), vec![1, 5, 7, 9]);
        // everything settled: 5's absence reaches 9
        activate(&mut seq, &mut obs, 12, 12);
        assert_eq!(members(&seq), vec![1, 5]);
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
        /// Every time point of `lo..hi` whose facts and timestamp have come is
        /// settled.
        Settle(usize, usize),
    }

    /// Where `subscriber`'s betas make (NOT A) SINCE [a,*) B hold, from the
    /// whole trace: a beta at j, no alpha on (j, i] and ts(i) - ts(j) >= a.
    fn holds(ts: &[usize], alphas: &[bool], betas: &[bool], a: usize) -> Vec<usize> {
        (0..ts.len())
            .filter(|&i| (0..=i).rev().take_while(|&j| j == i || !alphas[j + 1]).any(|j| betas[j] && ts[i] - ts[j] >= a))
            .collect()
    }

    /// Whether a parked beta of `sats` is dominated: an earlier parked beta,
    /// or the last beta of a run, whose settled absence of alphas reaches it.
    /// `settled` marks the settled time points.
    fn keeps_a_dominated_beta(alphas: &[bool], settled: &[bool], sats: &PastSatsA) -> bool {
        let reach = |j: usize| (j + 1..settled.len()).take_while(|t| settled[*t] && !alphas[*t]).last().unwrap_or(j);
        let earlier: Vec<usize> = sats.satisfactions.iter().map(|r| r.current_tp).chain(sats.parked.members().map(|(tp, _)| tp)).collect();
        sats.parked.members().any(|(k, _)| earlier.iter().any(|&j| j < k && reach(j) >= k))
    }

    // Random keys with two subscribers, every fact and timestamp arriving in
    // a random order, and stretches settling once their facts and timestamps
    // have come, also above a live stretch: each subscriber's verdicts are
    // those of the whole trace, each position once, and after every
    // activation no parked beta is dominated over a settled absence. The
    // tallies count the betas that an earlier beta of their subscriber
    // dominates in the whole trace, and the activations whose settled set has
    // a settled stretch above a live one.
    #[test]
    fn a_key_that_drops_dominated_betas_emits_every_verdict_once() {
        let mut rng = Lcg(0x5eed);
        let (mut dominated, mut above_live) = (0, 0);
        for case in 0..3000 {
            let n = 4 + rng.below(16);
            let a = 1 + rng.below(4);
            let mut ts = Vec::with_capacity(n);
            for tp in 0..n {
                ts.push(if tp == 0 { rng.below(2) } else { ts[tp - 1] + rng.below(3) });
            }
            let alphas: Vec<bool> = (0..n).map(|_| rng.below(4) == 0).collect();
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
            for _ in 0..rng.below(6) {
                let lo = rng.below(n + 1);
                events.push(Event::Settle(lo, lo + rng.below(n + 1 - lo)));
            }
            for i in (1..events.len()).rev() {
                events.swap(i, rng.below(i + 1));
            }
            // A time point settles only once its facts and its timestamp have
            // come: every settle waits for them.
            let mut last_of = vec![0; n];
            for (i, e) in events.iter().enumerate() {
                match *e {
                    Event::Timestamp(tp) => last_of[tp] = last_of[tp].max(i),
                    Event::Alpha(lo, hi) | Event::Beta(_, lo, hi) => (lo..=hi).for_each(|tp| last_of[tp] = last_of[tp].max(i)),
                    Event::Settle(..) => {}
                }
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
            let mut settled = vec![false; n];
            for (i, e) in events.iter().enumerate() {
                match *e {
                    Event::Timestamp(tp) => obs.name(&TimeMessage::point(tp, ts[tp])),
                    Event::Alpha(lo, hi) => {
                        seq.insert_alphas(&[range(lo, hi)], &mut obs);
                    }
                    Event::Beta(s, lo, hi) => {
                        let out = seq.insert_betas(&tuple(s), &[range(lo, hi)], &mut obs);
                        count(vec![(tuple(s), out)], &mut emitted);
                    }
                    Event::Settle(lo, hi) => (lo..hi).filter(|tp| last_of[*tp] < i).for_each(|tp| settled[tp] = true),
                }
                if settled.windows(2).any(|w| !w[0] && w[1]) {
                    above_live += 1;
                }
                count(activate_on(&mut seq, &mut obs, &view_marking(&settled), n), &mut emitted);
                for sats in seq.subscribers.values() {
                    assert!(!keeps_a_dominated_beta(&alphas, &settled, sats), "case {case}: after {e:?} settled {settled:?} {:?}", sats.parked);
                }
            }
            count(activate(&mut seq, &mut obs, n, n), &mut emitted);
            for s in 0..2 {
                let want: BTreeMap<usize, usize> = holds(&ts, &alphas, &betas[s], a).into_iter().map(|tp| (tp, 1)).collect();
                assert_eq!(emitted[s], want, "case {case}, subscriber {s}: ts {ts:?} alphas {alphas:?} betas {:?} a {a} events {events:?}", betas[s]);
            }
            for set in &betas {
                dominated += (0..n).filter(|&k| set[k] && (0..k).any(|j| set[j] && (j + 1..=k).all(|t| !alphas[t]))).count();
            }
        }
        assert!(dominated > 1000, "the cases meet only {dominated} dominated betas");
        assert!(above_live > 1000, "only {above_live} activations settle a stretch above a live one");
    }
}
