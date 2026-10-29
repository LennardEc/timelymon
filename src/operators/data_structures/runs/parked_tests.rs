//! PREVIOUS and NEXT on [`super::parked`] against their frozen parked lists
//! (`legacy_parked`), on every small script.
//!
//! A script is one key's life in its operator: timestamps arrive (each
//! followed by the operator's update over the time point and its two
//! neighbours), betas arrive, and after an event the operator may clean up
//! at the settled frontier, the highest time point below every event still
//! to come, then prune its timestamps below the frontier's predecessor, as
//! the PREVIOUS operator does. A time point whose timestamp never arrives
//! settles without one. A key the clean-up finishes is gone; a later beta
//! starts a new one, and an update skips it.

use std::ops::Range;

use super::legacy_parked::{next as frozen_next, prev as frozen_prev};
use super::parked::Probe;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::NoReport;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general as next;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general as prev;
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::{TimeInterval, TS};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    /// The time point's timestamp arrives.
    Ts(usize),
    /// A beta arrives at the time point.
    Beta(usize),
}

impl Event {
    fn tp(self) -> usize {
        match self {
            Event::Ts(tp) | Event::Beta(tp) => tp,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Family {
    Previous,
    Next,
}

/// The live key structure of a family.
enum Live {
    Previous(PrevSatisfactionsGeneral),
    Next(NextSatisfactionsGeneral),
}

/// The frozen key structure of a family.
enum Frozen {
    Previous(frozen_prev::PrevSatisfactionsGeneral),
    Next(frozen_next::NextSatisfactionsGeneral),
}

impl Live {
    fn new(family: Family, interval: TimeInterval) -> Live {
        match family {
            Family::Previous => Live::Previous(PrevSatisfactionsGeneral::new(interval)),
            Family::Next => Live::Next(NextSatisfactionsGeneral::new(interval)),
        }
    }
    fn insert(&mut self, tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        match self {
            Live::Previous(k) => prev::prev_general_insert(k, tp, interval, obs),
            Live::Next(k) => next::next_general_insert(k, tp, interval, obs),
        }
    }
    fn update(&mut self, interval: TimeInterval, obs: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
        match self {
            Live::Previous(k) => prev::prev_general_update(k, interval, obs, range),
            Live::Next(k) => next::next_general_update(k, interval, obs, range),
        }
    }
    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence) -> CleanUp {
        match self {
            Live::Previous(k) => prev::clean_up(k, frontier, obs, &mut NoReport),
            Live::Next(k) => next::clean_up(k, frontier, obs),
        }
    }
    fn parked(&self) -> Vec<usize> {
        let parked = match self {
            Live::Previous(k) => &k.parked,
            Live::Next(k) => &k.parked,
        };
        parked.members().map(|(tp, ())| tp).collect()
    }
}

impl Frozen {
    fn new(family: Family, interval: TimeInterval) -> Frozen {
        match family {
            Family::Previous => {
                Frozen::Previous(frozen_prev::PrevSatisfactionsGeneral { satisfactions: vec![], parked: vec![], interval })
            }
            Family::Next => Frozen::Next(frozen_next::NextSatisfactionsGeneral { satisfactions: vec![], parked: vec![], interval }),
        }
    }
    fn insert(&mut self, tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        match self {
            Frozen::Previous(k) => frozen_prev::prev_general_insert(k, tp, interval, obs),
            Frozen::Next(k) => frozen_next::next_general_insert(k, tp, interval, obs),
        }
    }
    fn update(&mut self, interval: TimeInterval, obs: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
        match self {
            Frozen::Previous(k) => frozen_prev::prev_general_update(k, interval, obs, range),
            Frozen::Next(k) => frozen_next::next_general_update(k, interval, obs, range),
        }
    }
    fn clean(&mut self, frontier: usize) -> CleanUp {
        match self {
            Frozen::Previous(k) => frozen_prev::clean_up(k, frontier, &mut NoReport),
            Frozen::Next(k) => frozen_next::clean_up(k, frontier),
        }
    }
    fn parked(&self) -> &[usize] {
        match self {
            Frozen::Previous(k) => &k.parked,
            Frozen::Next(k) => &k.parked,
        }
    }
}

/// The live probe of `tp` (NEXT probes time points above 0 only).
fn probe(family: Family, tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Probe<()> {
    match family {
        Family::Previous => prev::probe(tp, interval, obs),
        Family::Next => next::probe(tp, interval, obs),
    }
}

/// The frozen classification of `tp`, as a probe.
fn frozen_probe(family: Family, tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Probe<()> {
    let answer = match family {
        Family::Previous => frozen_prev::compute_satisfaction(tp, interval, obs),
        Family::Next => frozen_next::compute_satisfaction(tp, interval, obs),
    };
    match answer {
        Some(true) => Probe::Placed(()),
        Some(false) => Probe::Waiting,
        None => Probe::Dead,
    }
}

fn positions(ranges: Vec<Range<usize>>) -> Vec<usize> {
    ranges.into_iter().flatten().collect()
}

/// The operators' update range for a timestamp at `tp`.
fn update_range(tp: usize) -> Range<usize> {
    tp.saturating_sub(1)..tp + 1
}

#[derive(Default)]
struct Tally {
    scripts: usize,
    /// Scripts in which the frozen clean-up finished a key that still held a
    /// waiting point.
    frozen_dropped_waiting: usize,
    /// Verdicts the frozen code lost in them.
    frozen_lost: usize,
    /// Dead points the live clean-up dropped.
    dead_dropped: usize,
}

/// One script, live and frozen in lock step, and the live run without
/// clean-ups as the reference. Asserts:
///
/// - the live probe classifies every time point as the frozen code did, in
///   every state of the timestamps;
/// - live and frozen emit the same at every step until the frozen clean-up
///   finishes a key that still holds a waiting point, and after that the
///   frozen code emits only what the live code emits; but the frozen code
///   emitted a repeated beta's positions again, which the live code emits
///   once;
/// - the live clean-up drops only dead points, keeps a key exactly while it
///   holds a run or a parked point, and never changes what is emitted: the
///   live run emits what the reference emits.
fn run_script(family: Family, events: &[Event], ts: &[usize], interval: TimeInterval, cleans: bool, tally: &mut Tally) {
    let tps = ts.len();
    let mut obs = ObservationSequence::init();
    let mut live: Option<Live> = None;
    let mut frozen: Option<Frozen> = None;
    let mut reference_obs = ObservationSequence::init();
    let mut reference: Option<Live> = None;
    let (mut live_out, mut frozen_out, mut reference_out) = (Vec::new(), Vec::new(), Vec::new());
    let mut diverged = false;
    let mut cleaned_to: Option<usize> = None;
    for (i, &event) in events.iter().enumerate() {
        let (l, f, r) = match event {
            Event::Ts(tp) => {
                obs.insert(tp, ts[tp]);
                reference_obs.insert(tp, ts[tp]);
                let l = live.as_mut().map_or(vec![], |k| k.update(interval, &mut obs, update_range(tp)));
                let f = frozen.as_mut().map_or(vec![], |k| k.update(interval, &mut obs, update_range(tp)));
                let r = reference.as_mut().map_or(vec![], |k| k.update(interval, &mut reference_obs, update_range(tp)));
                (l, f, r)
            }
            Event::Beta(tp) => {
                let l = live.get_or_insert_with(|| Live::new(family, interval)).insert(tp, interval, &mut obs);
                let f = frozen.get_or_insert_with(|| Frozen::new(family, interval)).insert(tp, interval, &mut obs);
                let r = reference
                    .get_or_insert_with(|| Live::new(family, interval))
                    .insert(tp, interval, &mut reference_obs);
                (l, f, r)
            }
        };
        let (l, f, r) = (positions(l), positions(f), positions(r));
        if !diverged {
            let first: Vec<usize> = f.iter().copied().filter(|tp| !frozen_out.contains(tp)).collect();
            assert_eq!(l, first, "{family:?} {interval:?} ts={ts:?} {events:?} at {i}");
        }
        live_out.extend(l);
        frozen_out.extend(f);
        reference_out.extend(r);

        for tp in (family == Family::Next) as usize..=tps {
            assert_eq!(
                probe(family, tp, interval, &mut obs),
                frozen_probe(family, tp, interval, &mut obs),
                "{family:?} {interval:?} ts={ts:?} {events:?} at {i}, tp {tp}"
            );
        }

        // the settled frontier: the highest time point below every event to come
        let frontier = match events[i + 1..].iter().map(|e| e.tp()).min() {
            Some(0) => None,
            Some(lowest) => Some(lowest - 1),
            None => Some(tps - 1),
        };
        let Some(frontier) = frontier.filter(|f| cleans && cleaned_to.map_or(true, |c| *f > c)) else {
            continue;
        };
        cleaned_to = Some(frontier);
        if let Some(key) = live.as_mut() {
            let before: Vec<usize> = key.parked();
            let finished = key.clean(frontier, &mut obs) == CleanUp::CleanUp;
            let after: Vec<usize> = if finished { vec![] } else { key.parked() };
            for tp in before.iter().filter(|tp| !after.contains(tp)) {
                assert_eq!(probe(family, *tp, interval, &mut obs), Probe::Dead, "{events:?} at {i}: dropped {tp}");
                tally.dead_dropped += 1;
            }
            assert_eq!(before.len() - after.len(), before.iter().filter(|tp| probe(family, **tp, interval, &mut obs) == Probe::Dead).count());
            if finished {
                live = None;
            }
        }
        if let Some(key) = frozen.as_mut() {
            let waiting = key.parked().iter().any(|tp| probe(family, *tp, interval, &mut obs) != Probe::Dead);
            if key.clean(frontier) == CleanUp::CleanUp {
                if waiting {
                    diverged = true;
                }
                frozen = None;
            }
        }
        // a key is kept exactly while it holds something
        if let Some(key) = live.as_ref() {
            let runs = match key {
                Live::Previous(k) => k.satisfactions.len(),
                Live::Next(k) => k.satisfactions.len(),
            };
            assert!(runs > 0 || !key.parked().is_empty(), "{events:?} at {i}: an empty key kept");
        }
        if frontier > 0 {
            obs.clean_up_tp(frontier - 1);
        }
    }

    live_out.sort_unstable();
    frozen_out.sort_unstable();
    reference_out.sort_unstable();
    assert_eq!(live_out, reference_out, "{family:?} {interval:?} ts={ts:?} {events:?}: the clean-up changed the verdicts");
    assert!(live_out.windows(2).all(|w| w[0] < w[1]), "{family:?} {interval:?} ts={ts:?} {events:?}: emitted twice: {live_out:?}");
    // the frozen verdicts, each once (it emitted a repeated beta's again),
    // are a subset of the live ones
    frozen_out.dedup();
    let mut rest = live_out.clone();
    for p in &frozen_out {
        let at = rest.binary_search(p).unwrap_or_else(|_| panic!("{family:?} {interval:?} ts={ts:?} {events:?}: frozen emitted {p} extra"));
        rest.remove(at);
    }
    assert!(rest.is_empty() || diverged, "{family:?} {interval:?} ts={ts:?} {events:?}: lost {rest:?} without a dropped key");
    tally.scripts += 1;
    if diverged {
        tally.frozen_dropped_waiting += 1;
        tally.frozen_lost += rest.len();
    }
}

/// Calls `f` with every distinct ordering of `events` (sorted on entry).
fn orderings(mut events: Vec<Event>, f: &mut impl FnMut(&[Event])) {
    events.sort();
    loop {
        f(&events);
        // next permutation
        let Some(i) = (1..events.len()).rev().find(|&i| events[i - 1] < events[i]) else {
            return;
        };
        let j = (i..events.len()).rev().find(|&j| events[j] > events[i - 1]).unwrap();
        events.swap(i - 1, j);
        events[i..].reverse();
    }
}

/// Every script over time points 0..=3 in which at most one timestamp never
/// arrives and at most three time points hold a beta, or two timestamps
/// never arrive and any time point holds one: the events in every order, and
/// the operator cleans up after every event that raises the settled frontier,
/// or never. Five timestamp patterns and windows, so that probes place, wait
/// and find dead, also a point whose timestamp bounds narrow without an
/// update reaching it: gaps 1/1/1 under [1,*), 2/1/3 under [1,2] and under
/// [0,1], 0/3/1 under [0,1], 0/0/0 under [1,2].
#[test]
fn previous_and_next_keep_a_key_while_a_point_waits() {
    let settings: [(&[usize], TimeInterval); 5] = [
        (&[0, 1, 2, 3], TimeInterval::new(1, TS::INFINITY)),
        (&[0, 2, 3, 6], TimeInterval::new(1, TS::new(2))),
        (&[0, 2, 3, 6], TimeInterval::new(0, TS::new(1))),
        (&[1, 1, 4, 5], TimeInterval::new(0, TS::new(1))),
        (&[3, 3, 3, 3], TimeInterval::new(1, TS::new(2))),
    ];
    let tps = 4usize;
    for family in [Family::Previous, Family::Next] {
        let mut tally = Tally::default();
        for missing in 0u32..(1 << tps) {
            let max_betas = match missing.count_ones() {
                0 | 1 => 3,
                2 => tps as u32,
                _ => continue,
            };
            for betas in (0u32..(1 << tps)).filter(|b| b.count_ones() <= max_betas) {
                let mut events: Vec<Event> = (0..tps).filter(|tp| missing & (1 << tp) == 0).map(Event::Ts).collect();
                events.extend((0..tps).filter(|tp| betas & (1 << tp) != 0).map(Event::Beta));
                orderings(events, &mut |order| {
                    for (ts, interval) in settings {
                        for cleans in [false, true] {
                            run_script(family, order, ts, interval, cleans, &mut tally);
                        }
                    }
                });
            }
        }
        eprintln!(
            "{family:?}: {} scripts; the frozen clean-up finished a key holding a waiting point in {} and lost {} \
             verdicts; {} dead points dropped",
            tally.scripts, tally.frozen_dropped_waiting, tally.frozen_lost, tally.dead_dropped
        );
        match family {
            // the defect the parked points fix
            Family::Previous => assert!(tally.frozen_lost > 0),
            // NEXT kept such keys before
            Family::Next => assert_eq!(tally.frozen_lost, 0),
        }
        assert!(tally.dead_dropped > 0);
    }
}

/// A beta that arrives twice at one time point is parked once and placed
/// once; the frozen code placed it once per arrival. Every order of two
/// betas at one time point and the timestamps of it and its neighbours,
/// cleaning up never.
#[test]
fn previous_and_next_with_a_repeated_beta() {
    let windows = [TimeInterval::new(0, TS::new(1)), TimeInterval::new(1, TS::new(2))];
    for family in [Family::Previous, Family::Next] {
        let mut tally = Tally::default();
        let events = vec![Event::Ts(0), Event::Ts(1), Event::Ts(2), Event::Beta(1), Event::Beta(1)];
        orderings(events, &mut |order| {
            for interval in windows {
                run_script(family, order, &[0, 1, 3], interval, false, &mut tally);
            }
        });
        assert_eq!(tally.scripts, 2 * 60);
    }
}

mod bounded {
    //! ONCE and EVENTUALLY with a window `[a, b]`, `a > 0`, on
    //! [`super::super::parked`] against their frozen parked records.

    use super::{orderings, positions, Event};
    use crate::operators::data_structures::observation_sequence::{
        InfinityIntervalsReturn, ObservationSequence, TimeMode, TimeSeq,
    };
    use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
        BetaSatisfactionA as EvKey, OverlapFreeSequencesFuture,
    };
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
        BetaSatisfactionA as OnceKey, OverlapFreeSequencesPast,
    };
    use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{
        band_edge, band_rejects, run_band,
    };
    use crate::operators::data_structures::overlap_free_sequences::types::PastSatA;
    use crate::operators::data_structures::runs::legacy_parked::{eventually_a_b, generic, once_a_b};
    use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
    use crate::core::run::Run;
    use crate::operators::data_structures::runs::parked::{one_by_one, Parked, Probe, SettledRuns};
    use crate::operators::data_structures::runs::record::Band;
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::future_temporal::future_shared_functionalities::{
        eventually_message_selector, eventually_relevant_range_a_b, eventually_relevant_range_a_b_special,
    };
    use crate::operators::past_temporal::past_shared_functionalities::{
        once_message_selector, once_relevant_range_a_b, once_relevant_range_a_b_special,
    };
    use crate::operators::temporal_shared_functions::with_undated_neighbours;
    use crate::progress::time_message::TimeMessage;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;
    use std::collections::BTreeSet;
    use std::ops::Range;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    // Probes that never answer dead, keyed by tp % 3 and rotated by k, as the
    // frozen release's function pointers.
    fn answer(k: usize, tp: usize) -> Option<Range<usize>> {
        ((tp + k) % 3 == 0).then(|| tp * 10..tp * 10 + 1)
    }
    fn frozen_probe_0(tp: usize, _: &mut ObservationSequence, _: TimeInterval) -> Option<Range<usize>> {
        answer(0, tp)
    }
    fn frozen_probe_1(tp: usize, _: &mut ObservationSequence, _: TimeInterval) -> Option<Range<usize>> {
        answer(1, tp)
    }
    fn frozen_probe_2(tp: usize, _: &mut ObservationSequence, _: TimeInterval) -> Option<Range<usize>> {
        answer(2, tp)
    }

    /// The band of the parked points against the frozen records with their
    /// bounds: every script of up to four operations, an operation parking a
    /// time point in 0..=4 (twice is possible) or releasing one of seven
    /// bands with one of three probes that never answer dead, selects,
    /// skips, places and keeps the same time points, and gives the same slot
    /// (`band_edge`).
    #[test]
    fn the_band_selects_as_the_frozen_records_did() {
        #[derive(Clone, Copy, Debug)]
        enum Op {
            Park(usize),
            Release(usize, usize, usize),
        }
        let mut ops: Vec<Op> = (0..=4).map(Op::Park).collect();
        for (lo, hi) in [(0, 4), (1, 2), (2, 2), (3, 4), (0, 0), (4, 5), (5, 7)] {
            for k in 0..3 {
                ops.push(Op::Release(lo, hi, k));
            }
        }
        let probes = [frozen_probe_0, frozen_probe_1, frozen_probe_2];
        let interval = TimeInterval::new(1, TS::new(2));
        let mut obs = ObservationSequence::init();
        let mut scripts: Vec<Vec<Op>> = vec![vec![]];
        let mut cases = 0usize;
        while let Some(script) = scripts.pop() {
            let mut live = Parked::new();
            let (mut records, mut min, mut max): (Vec<PastSatA>, Option<usize>, Option<usize>) = (vec![], None, None);
            for op in &script {
                match *op {
                    Op::Park(tp) => {
                        live.park(Run::point(tp), ());
                        generic::park_a_b_generic(&mut records, &mut min, &mut max, tp, PastSatA::new((tp, 0, 0)));
                    }
                    Op::Release(lo, hi, k) => {
                        assert_eq!(live.band_rejects(lo, hi), band_rejects(&records, min, max, lo, hi), "{script:?}");
                        // the selection of the operators: nothing outside the span
                        let band = if live.band_rejects(lo, hi) { None } else { live.band(Band::Witnesses, lo, hi) };
                        let selected: BTreeSet<usize> = band.map_or(BTreeSet::new(), |m| {
                            let inside = m.first.tp..=m.last.tp;
                            live.members().map(|(tp, ())| tp).filter(|tp| inside.contains(tp)).collect()
                        });
                        let frozen_span = run_band(lo, hi, &records, Band::Witnesses, min, max);
                        let frozen_selected: BTreeSet<usize> = frozen_span
                            .clone()
                            .map_or(BTreeSet::new(), |at| records[at].iter().map(|r| r.highest_tp).collect());
                        assert_eq!(selected, frozen_selected, "{script:?}");
                        let placed: BTreeSet<usize> = match band {
                            Some(m) => live
                                .release(m, one_by_one(|tp, _| answer(k, tp).map_or(Probe::Waiting, Probe::Placed)))
                                .into_iter()
                                .map(|(placed, _)| placed.betas.lo)
                                .collect(),
                            None => BTreeSet::new(),
                        };
                        let frozen_placed: BTreeSet<usize> = match frozen_span {
                            Some(at) => generic::process_unpark_a_b_generic(
                                &mut records,
                                &mut min,
                                &mut max,
                                interval,
                                &mut obs,
                                at,
                                probes[k],
                            )
                            .into_iter()
                            .map(|(tp, _)| tp)
                            .collect(),
                            None => BTreeSet::new(),
                        };
                        assert_eq!(placed, frozen_placed, "{script:?}");
                    }
                }
                let kept: BTreeSet<usize> = records.iter().map(|r| r.highest_tp).collect();
                let members: Vec<usize> = live.members().map(|(tp, ())| tp).collect();
                assert_eq!(members, kept.iter().copied().collect::<Vec<_>>(), "{script:?}");
                assert_eq!(live.band_edge(), band_edge(&records, min, max), "{script:?}");
            }
            cases += 1;
            if script.len() < 4 {
                for op in &ops {
                    let mut grown = script.clone();
                    grown.push(*op);
                    scripts.push(grown);
                }
            }
        }
        assert_eq!(cases, 1 + 26 + 26 * 26 + 26 * 26 * 26 + 26 * 26 * 26 * 26);
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Family {
        Once,
        Eventually,
    }

    enum Live {
        Once(OnceKey),
        Eventually(EvKey),
    }

    enum Frozen {
        Once(once_a_b::BetaSatisfactionA),
        Eventually(eventually_a_b::BetaSatisfactionA),
    }

    impl Live {
        fn insert(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            match self {
                Live::Once(k) => k.insert_beta(tp, obs),
                Live::Eventually(k) => k.insert_beta(tp, obs),
            }
        }
        fn update(&mut self, obs: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
            match self {
                Live::Once(k) => k.update(obs, range),
                Live::Eventually(k) => k.update(obs, range),
            }
        }
        fn parked(&self) -> BTreeSet<usize> {
            let parked = match self {
                Live::Once(k) => &k.parked,
                Live::Eventually(k) => &k.parked,
            };
            parked.members().map(|(tp, ())| tp).collect()
        }
    }

    impl Frozen {
        fn insert(&mut self, tp: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            match self {
                Frozen::Once(k) => once_a_b::insert_variant_a_b(k, tp, interval, obs),
                Frozen::Eventually(k) => eventually_a_b::insert_variant_a_b(k, tp, interval, obs),
            }
        }
        fn update(&mut self, interval: TimeInterval, obs: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
            match self {
                Frozen::Once(k) => once_a_b::update_variant_a_b(k, interval, obs, range),
                Frozen::Eventually(k) => eventually_a_b::update_variant_a_b(k, interval, obs, range),
            }
        }
        fn parked(&self) -> BTreeSet<usize> {
            match self {
                Frozen::Once(k) => k.parked.iter().map(|r| r.highest_tp).collect(),
                Frozen::Eventually(k) => k.parked.iter().map(|r| r.highest_tp).collect(),
            }
        }
    }

    impl Live {
        fn probe(&self, tp: usize, obs: &mut ObservationSequence) -> Probe<Range<usize>> {
            match self {
                Live::Once(k) => k.probe(tp, obs),
                Live::Eventually(k) => k.probe(tp, obs),
            }
        }
        /// The clean-up rule at `frontier`, as `caller` runs it.
        fn clean(&mut self, caller: Caller, frontier: usize, obs: &mut ObservationSequence) -> CleanUp {
            let mut statistics = TemporalStateCleanerSpecial::init(0.0, 0.025);
            match (self, caller) {
                (Live::Once(k), Caller::Operator) => k.clean_below(frontier, obs),
                (Live::Once(k), Caller::Merged) => k.clean_up(frontier, obs, &mut statistics),
                (Live::Eventually(k), Caller::Operator) => k.clean_below(frontier, obs),
                (Live::Eventually(k), Caller::Merged) => k.clean_up(frontier, obs, &mut statistics),
            }
        }
        fn settled(&self) -> &SettledRuns {
            match self {
                Live::Once(k) => &k.settled,
                Live::Eventually(k) => &k.settled,
            }
        }
    }

    /// The update range of the operator for the timestamp `ts` of `tp`.
    fn update_range(family: Family, tp: usize, ts: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        let (a, b) = (interval.get_start(), interval.get_raw_end());
        let range = match family {
            Family::Once => once_relevant_range_a_b(ts.checked_sub(a), ts.checked_sub(b), obs, tp),
            Family::Eventually => eventually_relevant_range_a_b(ts + a, ts + b, obs, tp),
        };
        range.map(|r| with_undated_neighbours(r, tp, obs))
    }

    #[derive(Default)]
    struct Tally {
        scripts: usize,
        /// Scripts in which a dead point left the live list.
        with_dead: usize,
        /// Scripts in which some time point probed dead.
        probed_dead: usize,
        /// Scripts whose verdicts differ from the frozen ones.
        differ: usize,
    }

    /// One script, live and frozen in lock step (one key, no clean-up).
    /// Asserts that a probe places exactly where the frozen release placed,
    /// that a dead point never becomes placeable later in the script, and
    /// that live and frozen emit the same at every step while their parked
    /// sets agree (they differ only by dead points). Counts the scripts whose
    /// verdicts differ in the end.
    fn run_script(family: Family, events: &[Event], ts: &[usize], interval: TimeInterval, tally: &mut Tally) {
        let mut obs = ObservationSequence::init();
        let mut live = match family {
            Family::Once => Live::Once(OnceKey::new(interval)),
            Family::Eventually => Live::Eventually(EvKey::new(interval)),
        };
        let mut frozen = match family {
            Family::Once => Frozen::Once(once_a_b::BetaSatisfactionA::new(interval)),
            Family::Eventually => Frozen::Eventually(eventually_a_b::BetaSatisfactionA::new(interval)),
        };
        let (mut live_out, mut frozen_out) = (Vec::new(), Vec::new());
        let mut dead: BTreeSet<usize> = BTreeSet::new();
        let mut dropped = false;
        for (i, &event) in events.iter().enumerate() {
            let agree = live.parked() == frozen.parked();
            dropped |= !agree;
            let (l, f) = match event {
                Event::Ts(tp) => {
                    obs.insert(tp, ts[tp]);
                    match update_range(family, tp, ts[tp], interval, &mut obs) {
                        Some(range) => (live.update(&mut obs, range.clone()), frozen.update(interval, &mut obs, range)),
                        None => (vec![], vec![]),
                    }
                }
                Event::Beta(tp) => (live.insert(tp, &mut obs), frozen.insert(tp, interval, &mut obs)),
            };
            let (l, f) = (positions(l), positions(f));
            if agree {
                assert_eq!(l, f, "{family:?} {interval:?} ts={ts:?} {events:?} at {i}");
            }
            live_out.extend(l);
            frozen_out.extend(f);
            for tp in 0..ts.len() {
                match live.probe(tp, &mut obs) {
                    Probe::Dead => {
                        dead.insert(tp);
                    }
                    Probe::Placed(_) => {
                        assert!(!dead.contains(&tp), "{family:?} {interval:?} ts={ts:?} {events:?} at {i}: dead {tp} placed")
                    }
                    Probe::Waiting => {}
                }
            }
        }
        live_out.sort_unstable();
        frozen_out.sort_unstable();
        tally.scripts += 1;
        dropped |= live.parked() != frozen.parked();
        tally.with_dead += dropped as usize;
        tally.probed_dead += (!dead.is_empty()) as usize;
        tally.differ += (live_out != frozen_out) as usize;
    }

    /// Every script over time points 0..=3 with at most one timestamp that
    /// never arrives, betas at any time points (EVENTUALLY: above 0), in
    /// every order, under two timestamp patterns and three windows each.
    #[test]
    fn bounded_once_and_eventually_drop_only_dead_points() {
        let settings: [(&[usize], TimeInterval); 4] = [
            (&[0, 1, 4, 5], TimeInterval::new(1, TS::new(2))),
            (&[0, 3, 4, 8], TimeInterval::new(1, TS::new(1))),
            (&[2, 2, 6, 7], TimeInterval::new(2, TS::new(3))),
            (&[0, 3, 4, 8], TimeInterval::new(2, TS::new(3))),
        ];
        let tps = 4usize;
        for family in [Family::Once, Family::Eventually] {
            let mut tally = Tally::default();
            for missing in (0..=tps).map(|m| (m < tps).then_some(m)) {
                for betas in 0u32..(1 << tps) {
                    if betas.count_ones() > 3 || (family == Family::Eventually && betas & 1 != 0) {
                        continue;
                    }
                    let mut events: Vec<Event> = (0..tps).filter(|tp| Some(*tp) != missing).map(Event::Ts).collect();
                    events.extend((0..tps).filter(|tp| betas & (1 << tp) != 0).map(Event::Beta));
                    orderings(events, &mut |order| {
                        for (ts, interval) in settings {
                            run_script(family, order, ts, interval, &mut tally);
                        }
                    });
                }
            }
            eprintln!(
                "{family:?} [a,b]: {} scripts, {} with a time point probed dead, {} in which a dead point left the \
                 list, {} whose verdicts differ from the frozen ones",
                tally.scripts, tally.probed_dead, tally.with_dead, tally.differ
            );
            assert!(tally.with_dead > 0);
            assert_eq!(tally.differ, 0);
        }
    }

    /// The two callers that drive a key of ONCE or EVENTUALLY [a, b]: the
    /// operator, and the merged connectives. These sweep a time message with
    /// the window query of the time point alone and widen its range to no
    /// neighbour (`init_relevant_range_connective` gives them
    /// `once_relevant_range_a_b_special` and
    /// `eventually_relevant_range_a_b_special`), and clean through the
    /// statistics trigger (`clean_up`) where the operator cleans by its due
    /// windows (`clean_below`); both apply the same clean-up rule.
    #[derive(Clone, Copy, Debug)]
    enum Caller {
        Operator,
        Merged,
    }

    /// The band `caller` sweeps for the time message of `tp`'s timestamp `ts`
    /// (`once_message_selector`, `eventually_message_selector` for the
    /// operator).
    fn message_band(
        family: Family,
        caller: Caller,
        tp: usize,
        ts: usize,
        interval: TimeInterval,
        obs: &mut ObservationSequence,
    ) -> Option<Range<usize>> {
        match (caller, family) {
            (Caller::Operator, Family::Once) => once_message_selector(&TimeMessage::point(tp, ts), interval, obs),
            (Caller::Operator, Family::Eventually) => eventually_message_selector(&TimeMessage::point(tp, ts), interval, obs),
            (Caller::Merged, Family::Once) => once_relevant_range_a_b_special(ts, interval, obs, tp),
            (Caller::Merged, Family::Eventually) => eventually_relevant_range_a_b_special(ts, interval, obs, tp),
        }
    }

    /// A time point's own timestamp sweeps its own parked beta. ONCE and
    /// EVENTUALLY park betas only under a window [a, b] with a > 0 (from 0 a
    /// beta covers its own time point and is placed at once), and there the
    /// window query never leaves the selector without a range: it falls back
    /// to a range when no time point has a timestamp in the window
    /// (`relevant_range_since_a_b` from 0 to the time point,
    /// `eventually_relevant_range_a_b` the time point itself), and a range
    /// the query found is stretched to the time point (`build_range`). The
    /// operator's sweep widens it further, to the time point and its
    /// neighbours without a timestamp (`with_undated_neighbours`); the merged
    /// connectives' sweep keeps it, so its range can end at the time point
    /// (`0..tp`). A key reads a band with both ends (`Parked::band`), so under
    /// both callers the band of every timestamp holds its own time point. Under
    /// the timestamp contract this is what lets the clean-up rule take off a
    /// run once its window has settled: no time point whose timestamp can
    /// place a parked beta onto the run's positions is left there, and each
    /// one's sweep left nothing placeable parked. Every script over time
    /// points 0..=3 in which each time point gets its timestamp and at most
    /// two hold a beta, in every order (data before its timestamp included),
    /// under both callers: after every timestamp the band holds the time point,
    /// and after the sweep no parked beta can be placed. The scripts include a
    /// beta whose own timestamp arrives where no time point has a timestamp in
    /// the window it reaches, and that timestamp places it.
    #[test]
    fn a_time_points_own_timestamp_sweeps_its_parked_beta() {
        let settings: [(&[usize], TimeInterval); 5] = [
            (&[0, 1, 4, 5], TimeInterval::new(1, TS::new(2))),
            (&[0, 3, 4, 8], TimeInterval::new(1, TS::new(1))),
            (&[2, 2, 6, 7], TimeInterval::new(2, TS::new(3))),
            (&[0, 3, 4, 8], TimeInterval::new(2, TS::new(3))),
            (&[0, 1, 2, 4], TimeInterval::new(1, TS::new(3))),
        ];
        let tps = 4usize;
        let callers = [Caller::Operator, Caller::Merged];
        for (caller, family) in callers.into_iter().flat_map(|caller| [(caller, Family::Once), (caller, Family::Eventually)]) {
            let (mut scripts, mut own_without_window) = (0usize, 0usize);
            for betas in 0u32..(1 << tps) {
                if betas.count_ones() > 2 || (family == Family::Eventually && betas & 1 != 0) {
                    continue;
                }
                let mut events: Vec<Event> = (0..tps).map(Event::Ts).collect();
                events.extend((0..tps).filter(|tp| betas & (1 << tp) != 0).map(Event::Beta));
                orderings(events, &mut |order| {
                    for (ts, interval) in settings {
                        let mut obs = ObservationSequence::init();
                        let mut live = match family {
                            Family::Once => Live::Once(OnceKey::new(interval)),
                            Family::Eventually => Live::Eventually(EvKey::new(interval)),
                        };
                        for (i, &event) in order.iter().enumerate() {
                            match event {
                                Event::Ts(tp) => {
                                    let parked_here = live.parked().contains(&tp);
                                    obs.insert(tp, ts[tp]);
                                    let reaches_none = window_holds_no_timestamp(family, ts[tp], interval, &mut obs);
                                    let band = message_band(family, caller, tp, ts[tp], interval, &mut obs);
                                    let Some(band) = band.filter(|band| band.start <= tp && tp <= band.end) else {
                                        panic!("{caller:?} {family:?} {interval:?} ts={ts:?} {order:?} at {i}: no band holds {tp}");
                                    };
                                    let placed = !positions(live.update(&mut obs, band)).is_empty();
                                    own_without_window += (parked_here && reaches_none && placed) as usize;
                                }
                                Event::Beta(tp) => {
                                    live.insert(tp, &mut obs);
                                }
                            }
                            for tp in live.parked() {
                                assert!(
                                    !matches!(live.probe(tp, &mut obs), Probe::Placed(_)),
                                    "{caller:?} {family:?} {interval:?} ts={ts:?} {order:?} at {i}: {tp} stays parked but can be placed"
                                );
                            }
                        }
                        scripts += 1;
                    }
                });
            }
            assert!(own_without_window > 0, "{caller:?} {family:?}: no script placed a beta by its own timestamp outside every window");
            eprintln!("{caller:?} {family:?} [a,b]: {scripts} scripts, {own_without_window} own-timestamp placements outside every window");
        }
    }

    /// ONCE [1,3] under the merged connectives' sweep, on timestamps 0, 1, 2,
    /// 4, 6 and 20 at time points 0 to 5. The beta at 1 arrives before its
    /// timestamp and parks; the beta at 2 places position 3. The timestamp of
    /// 1 asks the window query, which finds time point 0 and stretches its
    /// range to `0..1`: read with both ends, the band holds 1, and the sweep
    /// places the beta at 1 onto positions 2 and 3, emitting only 2. The
    /// clean-up at 4 then takes off the run (its last beta's window ends
    /// below timestamp 6), and the sweep of 5's timestamp, which falls back
    /// to `0..5`, finds nothing parked: no position comes twice, and the check
    /// of the released betas against the settled runs stays silent.
    #[test]
    fn the_merged_sweep_places_a_parked_beta_by_its_own_timestamp() {
        let interval = TimeInterval::new(1, TS::new(3));
        let mut obs = ObservationSequence::init();
        let mut key = OnceKey::new(interval);
        let sweep = |key: &mut OnceKey, obs: &mut ObservationSequence, tp: usize, ts: usize| {
            obs.insert(tp, ts);
            let band = once_relevant_range_a_b_special(ts, interval, obs, tp).unwrap();
            (band.clone(), positions(key.update(obs, band)))
        };
        let mut emitted = Vec::new();
        sweep(&mut key, &mut obs, 0, 0);
        sweep(&mut key, &mut obs, 3, 4);
        assert!(positions(key.insert_beta(1, &mut obs)).is_empty());
        assert_eq!(key.parked.members().map(|(tp, ())| tp).collect::<Vec<_>>(), [1]);
        emitted.extend(sweep(&mut key, &mut obs, 2, 2).1);
        emitted.extend(positions(key.insert_beta(2, &mut obs)));
        assert_eq!(emitted, [3]);
        let (band, placed) = sweep(&mut key, &mut obs, 1, 1);
        assert_eq!(band, 0..1);
        assert_eq!(placed, [2]);
        assert!(key.parked.is_empty());
        emitted.extend(placed);
        sweep(&mut key, &mut obs, 4, 6);
        let mut statistics = TemporalStateCleanerSpecial::init(0.0, 0.025);
        assert_eq!(key.clean_up(4, &mut obs, &mut statistics), CleanUp::CleanUp);
        let (band, placed) = sweep(&mut key, &mut obs, 5, 20);
        assert_eq!(band, 0..5);
        assert!(placed.is_empty());
        emitted.sort_unstable();
        assert_eq!(emitted, [2, 3]);
    }

    /// The clean-up rule keeps the positions of the runs it takes off, under
    /// both callers, and the check of the released betas catches a parked
    /// beta placed onto one of them. ONCE [1,3] on timestamps 0 to 4: the
    /// beta at 0 holds positions 1 to 3, and the clean-up at 4 takes its run
    /// off. EVENTUALLY [1,2] on timestamps 0 to 3: the beta at 2 holds
    /// positions 0 and 1, and the clean-up at 3 takes its run off. A release
    /// onto one of those positions is caught, one onto the position next to
    /// them is not.
    #[test]
    fn the_clean_up_keeps_the_runs_it_takes_off() {
        let cases = [
            (Family::Once, TimeInterval::new(1, TS::new(3)), 4, 0, 1..=3, 4),
            (Family::Eventually, TimeInterval::new(1, TS::new(2)), 3, 2, 0..=1, 2),
        ];
        for (family, interval, frontier, beta, held, next) in cases {
            for caller in [Caller::Operator, Caller::Merged] {
                let mut obs = ObservationSequence::init();
                for tp in 0..=frontier {
                    obs.insert(tp, tp);
                }
                let mut live = match family {
                    Family::Once => Live::Once(OnceKey::new(interval)),
                    Family::Eventually => Live::Eventually(EvKey::new(interval)),
                };
                assert_eq!(positions(live.insert(beta, &mut obs)), held.clone().collect::<Vec<_>>());
                assert_eq!(live.clean(caller, frontier, &mut obs), CleanUp::CleanUp, "{caller:?} {family:?}");
                let mut caught = |position: usize| {
                    let placed = [TransmissionRange::Single(beta)];
                    let check = || live.settled().check_released(&placed, &mut obs, |_, _| Probe::Placed(position..position));
                    catch_unwind(AssertUnwindSafe(check)).is_err()
                };
                for position in held.clone() {
                    assert!(caught(position), "{caller:?} {family:?}: placed at {position}, not caught");
                }
                assert!(!caught(next), "{caller:?} {family:?}: placed at {next}, caught");
            }
        }
    }

    /// Whether no time point has a timestamp in the window the timestamp
    /// `ts` reaches: the window query alone finds none.
    fn window_holds_no_timestamp(family: Family, ts: usize, interval: TimeInterval, obs: &mut ObservationSequence) -> bool {
        let (a, b) = (interval.get_start(), interval.get_raw_end());
        let window = match family {
            Family::Once => ts.checked_sub(a).map(|hi| (ts.saturating_sub(b), hi)),
            Family::Eventually => Some((ts + a, ts + b)),
        };
        let mode = match family {
            Family::Once => TimeMode::Past,
            Family::Eventually => TimeMode::Future,
        };
        window.is_none_or(|(lo, hi)| matches!(obs.associated_interval_ts_exact(lo, hi, mode), InfinityIntervalsReturn::Empty))
    }
}
