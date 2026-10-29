use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::overlap_0;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::select;
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{trim_dead_alpha, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Since;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::state::agenda::{AgendaSlot, Banded, Stale};
use crate::state::store::KeyedStore;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

/// Every beta holds a record: its positions run from the beta up to the
/// last time point that both its window and the alpha stretch after it
/// reach. Inside a piece (`alike_until`) the last time points that the
/// betas' windows reach are equal or move with the betas, and so are the
/// ends of their alpha stretches, so the records rise with the betas.
impl SubscriberKey for BetaAlphaSequence0 {
    type Entry = PastSats0;
    type Rules = Since;
    /// The alpha runs, the interval, the agenda ceiling and the subscribers'
    /// reach, if the key keeps one.
    type Shared<'a> = (&'a PartialSequence, TimeInterval, &'a mut usize, &'a mut Option<KeyedStore<Valuation, Reach>>);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSats0>) {
        ((&self.satisfactions, self.interval, &mut self.seq_ceiling, &mut self.reach), &mut self.subscribers)
    }

    fn place((alpha, interval, _, _): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<PastSat0, ()> {
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        Placement::Places(insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp))
    }

    /// The agenda ceiling and the subscriber's reach, if the key keeps one,
    /// take in the end of the record's alpha stretch, also where it is the
    /// beta itself because no alpha follows it.
    fn fold((_, _, seq_ceiling, reach): &mut Self::Shared<'_>, tuple: &Valuation, _tp: usize, p: &Placement<PastSat0, ()>) {
        if let Placement::Places(sat) = p {
            **seq_ceiling = (**seq_ceiling).max(sat.seq);
            if let Some(reach) = reach.as_mut() {
                reach.upsert(tuple, Reach::default, |r, _| r.raise(sat.seq));
            }
        }
    }

    /// A beta's record reads the alpha stretch after it, the timestamp of
    /// its time point and that of the last time point its timestamp plus b
    /// reaches.
    fn alike_until((alpha, interval, _, _): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &[0, interval.get_raw_end() as isize]).min(alpha.piece_end(from))
    }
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
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    // Agenda ceiling fold: each merged interval's upper is the exact
    // bound of the guarded `sat.seq = upper` raise below.
    for iv in &new_intervals {
        beta_alpha.seq_ceiling = beta_alpha.seq_ceiling.max(iv.flatten().1);
    }

    // The insert raises the stretch end of a run it selects to the
    // interval's end, never beyond, and the subscriber's reach takes that
    // end in.
    let interval = beta_alpha.interval;
    let mut results = Vec::new();
    for new_interval in new_intervals {
        let (lower, upper) = new_interval.flatten();
        visit_reaching(beta_alpha, lower, upper, "SINCE [0,b] alpha", |valuation, sats| {
            let span = select(&sats.satisfactions, Band::SinceReach, new_interval)?;
            results.push((valuation.clone(), insert_alpha_sats_update(sats, span, new_interval, interval, obs_seq)));
            Some(upper)
        });
    }
    results
}

fn insert_alpha_sats_update(
    sats: &mut PastSats0,
    span: Range<usize>,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_upper) =
            insert_alpha_sats_update_multiple(sats, new_interval, interval, obs_seq, index)
        {
            pending.push(Pending::up(index, new_upper));
        }
    }
    fold_extend::<_, Since>(&mut sats.satisfactions, &pending).emitted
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
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }
    // A time update raises no alpha stretch end, so every subscriber stays
    // where it is filed.
    let interval = beta_alpha.interval;
    let mut result = Vec::new();
    visit_reaching(beta_alpha, relevant_range.start, relevant_range.end, "SINCE [0,b] time", |valuation, sats| {
        let res = update_time_sats(sats, interval, obs_seq, &relevant_range);
        if !res.is_empty() {
            result.push((valuation.clone(), res));
        }
        None
    });
    result
}

/// Visits the subscribers of `beta_alpha` whose runs a band from `lo` to
/// `hi` can select, and raises the reach of each to the stretch end that
/// `visit` returns. A key with a reach visits the subscribers filed at
/// `lo - 1` or above, in the order of their reach. A key without one (its
/// verdicts go to a sink that takes them in order: SUM and AVG fold their
/// terms in the order they come) visits every subscriber in the map's order,
/// as the operator visits its keys for such a sink. `op` names the caller in
/// the message of the check of debug builds.
fn visit_reaching(
    beta_alpha: &mut BetaAlphaSequence0,
    lo: usize,
    hi: usize,
    op: &str,
    mut visit: impl FnMut(&Valuation, &mut PastSats0) -> Option<usize>,
) {
    let BetaAlphaSequence0 { subscribers, reach, .. } = beta_alpha;
    let Some(reach) = reach else {
        for (valuation, sats) in subscribers.iter_mut() {
            #[cfg(test)]
            VISITED_HERE.with(|n| n.set(n.get() + 1));
            visit(valuation, sats);
        }
        return;
    };
    reach.walk_band(lo.saturating_sub(1), hi, Stale::Abort, op, |valuation, r| {
        let Some(sats) = subscribers.get_mut(valuation) else {
            return;
        };
        #[cfg(test)]
        VISITED_HERE.with(|n| n.set(n.get() + 1));
        if let Some(end) = visit(valuation, sats) {
            r.raise(end);
        }
    });
}

#[cfg(test)]
thread_local! {
    /// The subscribers the walks of this thread visited: tests run in
    /// parallel, so a test pins the visits of its own walks here.
    static VISITED_HERE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A subscriber's reach in a SINCE [0,b] key, its slot in the key's store of
/// subscribers: at least the end of the alpha stretch (`seq`) of each of its
/// runs. A band from `lo` selects a run only when its stretch reaches
/// `lo - 1` (`Band::SinceReach`), so a time update or an alpha insert visits
/// the subscribers filed at `lo - 1` or above and passes over the others
/// without a look (`visit_reaching`). Until clean-up a key keeps every
/// subscriber it ever had, and the stretches of almost all of them may have
/// ended long ago: a user who creates a page every few seconds is one key
/// with a subscriber per page.
/// Whatever raises a `seq` raises the reach: a beta's record (the fold) and
/// an alpha insert. A merge of runs keeps the farther end of their two
/// stretches, which raises nothing beyond them, and a run that clean-up drops
/// leaves the reach high, which costs a visit and never skips a subscriber.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Reach(usize);

impl Reach {
    fn raise(&mut self, seq: usize) {
        self.0 = self.0.max(seq);
    }
}

impl AgendaSlot for Reach {
    fn slot(&self) -> Option<usize> {
        Some(self.0)
    }
}

/// A subscriber filed below `lower` has no run whose stretch reaches `lower`.
impl Banded for Reach {
    fn band_reject(&self, lower: usize, _upper: usize) -> bool {
        self.0 < lower
    }
}

/// Asserts that `reach` files every subscriber of `subscribers` and nothing
/// else, each at a reach that no `seq` of its runs exceeds.
#[cfg(any(test, debug_assertions, feature = "checks"))]
pub(crate) fn check_reach(reach: &KeyedStore<Valuation, Reach>, subscribers: &HashMap<Valuation, PastSats0>) {
    reach.check_coherent("SINCE [0,b] subscribers");
    assert_eq!(reach.len(), subscribers.len(), "SINCE [0,b] files {} subscribers of {}", reach.len(), subscribers.len());
    for (valuation, sats) in subscribers {
        let Some(filed) = reach.get(valuation) else {
            panic!("SINCE [0,b] does not file the subscriber {valuation:?}");
        };
        if let Some(sat) = sats.satisfactions.iter().find(|sat| sat.seq > filed.0) {
            panic!("SINCE [0,b] files the subscriber {valuation:?} at {}, below the stretch end of its run {sat:?}", filed.0);
        }
    }
}

fn update_time_sats(
    sats: &mut PastSats0,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let Some(span) = select(&sats.satisfactions, Band::SinceReach, new_interval) else {
        return vec![];
    };
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_upper) = time_update(sats, new_interval, interval, obs_seq, index) {
            pending.push(Pending::up(index, new_upper));
        }
    }
    fold_extend::<_, Since>(&mut sats.satisfactions, &pending).emitted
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
        // (`sat.seq`): uncapped, the fold swallows successor runs across
        // alpha gaps and emits the bridging range as (spurious) verdicts.
        // Mirrors the cap the alpha-insert path
        // (insert_alpha_sats_update_multiple) already applies.
        .map(|new_up| new_up.min(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0,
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

    let reach = &mut beta_alpha.reach;
    beta_alpha.subscribers.retain(|valuation, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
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
        let keep = !subs.satisfactions.is_empty();
        if !keep {
            if let Some(reach) = reach.as_mut() {
                reach.retain_key(valuation, |_| false);
            }
        }
        keep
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

    trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}

#[cfg(test)]
mod tests {
    //! The walks over the subscribers filed at a band's start, and those in
    //! the map's order, against the walks over every subscriber that they
    //! replaced, on random scripts; where a subscriber is filed; and which
    //! subscribers an alpha insert and a time update visit.

    use super::*;
    use crate::operators::data_structures::observation_sequence::TimestampLookup;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
        init_overlap_free_partial_since, OverlapFreePartialSequencesPast,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{insert_alpha_subscribers_generic, update_time_subscribers};
    use crate::operators::past_temporal::past_shared_functionalities::since_message_selector;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::progress::time_message::TimeMessage;
    use crate::timeunits::TS;
    use crate::types::TransmissionRange::{Multiple, Single};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::BTreeMap;

    /// The alpha insert as it was before the subscribers were filed: it
    /// visits every subscriber, in the map's order.
    fn alphas_over_every(
        key: &mut BetaAlphaSequence0,
        tps: Vec<TransmissionRange>,
        obs: &mut ObservationSequence,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let new_intervals: Vec<_> = tps.into_iter().filter_map(|range| key.satisfactions.range_insert(range)).collect();
        for iv in &new_intervals {
            key.seq_ceiling = key.seq_ceiling.max(iv.flatten().1);
        }
        let interval = key.interval;
        insert_alpha_subscribers_generic(
            &mut key.subscribers,
            new_intervals,
            |sats, iv| select(&sats.satisfactions, Band::SinceReach, iv),
            |sats, span, iv| insert_alpha_sats_update(sats, span, iv, interval, obs),
        )
    }

    /// The time update as it was before the subscribers were filed: it visits
    /// every subscriber, in the map's order.
    fn time_over_every(
        key: &mut BetaAlphaSequence0,
        obs: &mut ObservationSequence,
        relevant: Range<usize>,
    ) -> Vec<(Valuation, Vec<Range<usize>>)> {
        if key.satisfactions.is_empty() {
            return Vec::new();
        }
        let interval = key.interval;
        update_time_subscribers(&mut key.subscribers, |_| false, |sats| update_time_sats(sats, interval, obs, &relevant))
    }

    /// The positions of `out` by subscriber, each with how often it came out.
    fn positions(out: &[(Valuation, Vec<Range<usize>>)]) -> BTreeMap<(Valuation, usize), usize> {
        let mut m = BTreeMap::new();
        for (valuation, ranges) in out {
            for p in ranges.iter().cloned().flatten() {
                *m.entry((valuation.clone(), p)).or_insert(0) += 1;
            }
        }
        m
    }

    /// The runs of every subscriber, by subscriber.
    fn runs(key: &BetaAlphaSequence0) -> BTreeMap<Valuation, String> {
        key.subscribers.iter().map(|(v, s)| (v.clone(), format!("{:?}", s.satisfactions))).collect()
    }

    fn reach_of(key: &BetaAlphaSequence0, valuation: &Valuation) -> Option<usize> {
        key.reach.as_ref()?.get(valuation).map(|r| r.0)
    }

    /// How many subscribers the walks of `f` visit.
    fn visits(f: impl FnOnce()) -> usize {
        let before = VISITED_HERE.with(|n| n.get());
        f();
        VISITED_HERE.with(|n| n.get()) - before
    }

    /// Random scripts of time messages, alphas, betas of four subscribers and
    /// clean-ups at settled frontiers over twelve time points, under windows
    /// [0,b], against the key that visits every subscriber (betas one by
    /// one). Every other script runs a key with a reach, the others a key
    /// whose verdicts go to a sink that takes them in order; betas go in
    /// through the range driver, every operation with the structure's checks,
    /// which include that every subscriber is filed at or above every `seq`
    /// of its runs. The key with a reach emits every position as often; the
    /// other emits the same verdicts in the same order on an alpha insert and
    /// a time update. Both leave the same runs. Data and time messages arrive
    /// in any order, and nothing arrives below a frontier once the key has
    /// been cleaned up there.
    #[test]
    fn the_walks_emit_as_the_walk_over_every_subscriber() {
        const TPS: usize = 12;
        let mut rng = StdRng::seed_from_u64(0x5ab5_c41b);
        let mut cleaned = 0;
        for case in 0..1200 {
            let order_sensitive = case % 2 == 1;
            let b = [0, 1, 2, 3, 5, 8][rng.random_range(0..6)];
            let interval = TimeInterval::new(0, TS::new(b));
            let mut stamps = Vec::with_capacity(TPS);
            let mut ts = rng.random_range(0..3);
            for _ in 0..TPS {
                stamps.push(ts);
                ts += rng.random_range(0..3);
            }
            let (mut key, mut reference) = (BetaAlphaSequence0::new(interval, order_sensitive), BetaAlphaSequence0::new(interval, true));
            let (mut obs, mut obs_ref) =
                (ObservationSequence::new(TimestampLookup::Given), ObservationSequence::new(TimestampLookup::Given));
            let mut named = vec![false; TPS];
            let mut frontier = 0;
            let mut script = Vec::new();
            for _ in 0..40 {
                let tp = rng.random_range(frontier..TPS);
                let hi = (tp + rng.random_range(0..3)).min(TPS - 1);
                let range = if tp == hi { Single(tp) } else { Multiple(tp, hi) };
                // an alpha insert and a time update of a key without a reach
                // emit in the reference's order; the range driver splits a
                // subscriber's betas into other ranges
                let mut same_order = order_sensitive;
                let (out, out_ref) = match rng.random_range(0..9) {
                    0..=2 => {
                        let open: Vec<usize> = (frontier..TPS).filter(|&t| !named[t]).collect();
                        if open.is_empty() {
                            continue;
                        }
                        let t = open[rng.random_range(0..open.len())];
                        named[t] = true;
                        script.push(format!("name {t}@{}", stamps[t]));
                        let m = TimeMessage { lo: t, hi: t, ts: stamps[t] };
                        obs.name(&m);
                        obs_ref.name(&m);
                        let out = since_message_selector(&m, interval, &mut obs)
                            .map_or_else(Vec::new, |r| key.insert_time_message(&mut obs, r, &m));
                        let out_ref = since_message_selector(&m, interval, &mut obs_ref)
                            .map_or_else(Vec::new, |r| time_over_every(&mut reference, &mut obs_ref, r));
                        (out, out_ref)
                    }
                    3..=4 => {
                        script.push(format!("alphas {range:?}"));
                        (key.insert_alpha(vec![range.clone()], &mut obs), alphas_over_every(&mut reference, vec![range], &mut obs_ref))
                    }
                    5..=7 => {
                        let valuation = vec![Constant::Int(rng.random_range(0..4))];
                        script.push(format!("betas {valuation:?} {range:?}"));
                        same_order = false;
                        let out = key.insert_betas(&valuation, &[range], &mut obs);
                        let out_ref: Vec<Range<usize>> =
                            (tp..=hi).flat_map(|t| reference.insert_subscriber_beta(&valuation, t, &mut obs_ref)).collect();
                        (vec![(valuation.clone(), out)], vec![(valuation, out_ref)])
                    }
                    _ => {
                        // a frontier below which every time point is named
                        // and nothing more arrives
                        let settled = named.iter().position(|n| !n).unwrap_or(TPS);
                        if settled <= frontier + 1 {
                            continue;
                        }
                        frontier = rng.random_range(frontier + 1..settled);
                        script.push(format!("clean {frontier}"));
                        cleaned += 1;
                        key.clean_up(frontier, &mut obs);
                        clean_up(&mut reference, frontier, &mut obs_ref);
                        (Vec::new(), Vec::new())
                    }
                };
                let ctx = || format!("case {case}, in order {order_sensitive}, b {b}, stamps {stamps:?}: {script:?}");
                if same_order {
                    assert_eq!(out, out_ref, "{}", ctx());
                } else {
                    assert_eq!(positions(&out), positions(&out_ref), "{}", ctx());
                }
                assert_eq!(runs(&key), runs(&reference), "{}", ctx());
                assert_eq!(key.seq_ceiling, reference.seq_ceiling, "{}", ctx());
            }
        }
        assert!(cleaned > 1200, "the scripts clean up only {cleaned} times");
    }

    /// A subscriber is filed at the end of the alpha stretch of its runs: a
    /// beta's record files it there, an alpha insert that extends the
    /// stretch files it higher, an alpha stretch that starts above it leaves
    /// it where it is, and clean-up takes it out with its last run. An alpha
    /// insert or a time update whose band starts more than one above the end
    /// of a subscriber's stretch passes it over.
    #[test]
    fn a_subscriber_is_filed_at_the_end_of_its_alpha_stretch() {
        let mut key = BetaAlphaSequence0::new(TimeInterval::new(0, TS::new(3)), false);
        let mut obs = ObservationSequence::new(TimestampLookup::Identity);
        let (early, late) = (vec![Constant::Int(1)], vec![Constant::Int(2)]);
        key.insert_alpha(vec![Multiple(2, 4)], &mut obs);
        // the stretch 2..=4 follows the beta at 1; no alpha follows 7
        key.insert_beta(&early, 1, &mut obs);
        key.insert_beta(&late, 7, &mut obs);
        assert_eq!((reach_of(&key, &early), reach_of(&key, &late)), (Some(4), Some(7)));
        // the alpha at 8 extends the stretch of the beta at 7 alone, and
        // visits its subscriber alone
        assert_eq!(visits(|| drop(key.insert_alpha(vec![Single(8)], &mut obs))), 1);
        assert_eq!((reach_of(&key, &early), reach_of(&key, &late)), (Some(4), Some(8)));
        // an alpha stretch from 11 on reaches no run: it visits no
        // subscriber, and neither moves
        assert_eq!(visits(|| drop(key.insert_alpha(vec![Multiple(11, 12)], &mut obs))), 0);
        assert_eq!((reach_of(&key, &early), reach_of(&key, &late)), (Some(4), Some(8)));
        // a time update over a band from 6 visits the subscribers filed at 5
        // or above
        assert_eq!(visits(|| drop(key.insert_time(&mut obs, 6..9, 6))), 1);
        // below the frontier 6 the stretch after the beta at 1 has ended
        key.clean_up(6, &mut obs);
        assert_eq!((reach_of(&key, &early), reach_of(&key, &late)), (None, Some(8)));
        assert_eq!(key.reach.as_ref().map(KeyedStore::len), Some(1));
    }

    /// A key whose verdicts go to a sink that takes them in order, as the
    /// SINCE family builds it for SUM and AVG, keeps no reach: an alpha insert
    /// and a time update visit every subscriber, also one whose stretch ended
    /// long before the band, where a key with a reach visits one. The alpha
    /// insert hands the verdicts out in the order of the subscribers' map,
    /// which differs from the order of their valuations.
    #[test]
    fn a_key_for_a_sink_that_takes_verdicts_in_order_walks_in_the_maps_order() {
        let interval = TimeInterval::new(0, TS::new(3));
        let (early, late) = (vec![Constant::Int(1)], vec![Constant::Int(2)]);
        for order_sensitive in [false, true] {
            let mut key = init_overlap_free_partial_since(interval, order_sensitive);
            let mut obs = ObservationSequence::new(TimestampLookup::Identity);
            key.insert_alpha(vec![Multiple(2, 4)], &mut obs);
            key.insert_beta(&early, 1, &mut obs);
            key.insert_beta(&late, 7, &mut obs);
            let visited = if order_sensitive { 2 } else { 1 };
            assert_eq!(visits(|| drop(key.insert_alpha(vec![Single(8)], &mut obs))), visited, "in order {order_sensitive}");
            assert_eq!(visits(|| drop(key.insert_time(&mut obs, 6..9, 6))), visited, "in order {order_sensitive}");
        }

        let mut key = BetaAlphaSequence0::new(interval, true);
        let mut obs = ObservationSequence::new(TimestampLookup::Identity);
        let mut subscribers: Vec<Valuation> = (0..16).map(|x| vec![Constant::Int(x)]).collect();
        for subscriber in &subscribers {
            key.insert_beta(subscriber, 1, &mut obs);
        }
        let emitted: Vec<Valuation> = key.insert_alpha(vec![Single(2)], &mut obs).into_iter().map(|(v, _)| v).collect();
        let order: Vec<Valuation> = key.subscribers.keys().cloned().collect();
        assert_eq!(emitted, order);
        subscribers.sort();
        assert_ne!(order, subscribers, "the map's order is the order of the valuations");
    }
}
