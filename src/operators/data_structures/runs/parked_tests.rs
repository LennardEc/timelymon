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
    fn parked(&self) -> &[usize] {
        match self {
            Live::Previous(k) => k.parked.as_slice(),
            Live::Next(k) => k.parked.as_slice(),
        }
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
///   frozen code emits only what the live code emits;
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
            assert_eq!(l, f, "{family:?} {interval:?} ts={ts:?} {events:?} at {i}");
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
            let before: Vec<usize> = key.parked().to_vec();
            let finished = key.clean(frontier, &mut obs) == CleanUp::CleanUp;
            let after: Vec<usize> = if finished { vec![] } else { key.parked().to_vec() };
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
    // the frozen verdicts are a sub-multiset of the live ones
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
/// once per arrival, as before: every order of two betas at one time point
/// and the timestamps of it and its neighbours, cleaning up never.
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
