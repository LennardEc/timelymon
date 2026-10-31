//! Under `--tp-eq-ts` the operators that look timestamps up by
//! `IdentityInTrace` read a range of time points as one time message and
//! sweep once for it. These tests check that one sweep over a range leaves
//! the same state and emits the same verdicts as the sweeps over its time
//! points one at a time, which is what the time stream gave before ranges.
//!
//! Each test drives two instances with the same records: one with the store
//! the time messages fill, fed one message per time point and swept per time
//! point; the other with `IdentityInTrace`, fed one message per range and
//! swept per range. The source names the trace by ranges next to it,
//! upwards and downwards; its messages reach the operator later, several per
//! activation, read in the order of their stamps. Records arrive at random
//! time points the source has named, also before their time message. After
//! every step the union of what each instance emitted and every key's state
//! must agree, up to the number of runs a key or a subscriber holds: one
//! sweep over a range can merge two runs whose outputs meet that sweeps one
//! time point at a time leave apart, which covers the same time points.
//!
//! Outside tp = ts, ONCE and EVENTUALLY sweep the time messages of an
//! activation once, over the hull of their bands (`SweepMode::Activation`).
//! A second driver checks, after every step, that this emits at least what
//! the sweeps one message at a time emit, each position once and only what
//! holds in the whole trace, and, once every time point is named, exactly
//! what holds. Before that the states and the emitted sets may differ: the
//! hull can place a parked beta, or find it dead, sooner than any single
//! message's band reaches it. So the driver does not compare states.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimestampLookup};
use crate::operators::framework::temporal::PendingSweep;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
    init_overlap_free_partial_future, OverlapFreePartialSequencesFuture,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
    init_overlap_free_partial_since, OverlapFreePartialSequencesPast,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
    init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast,
};
use crate::operators::future_temporal::future_shared_functionalities::{
    eventually_message_selector, until_message_selector,
};
use crate::operators::past_temporal::past_shared_functionalities::{
    once_message_selector, since_message_selector,
};
use crate::operators::skipped_sweep::SweepState;
use crate::operators::temporal_shared_functions::step_selector;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::time_message::TimeMessage;
use crate::timeunits::{TimeInterval, TS};
use crate::types::TransmissionRange;

struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: usize) -> usize {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        (x % n.max(1) as u64) as usize
    }
}

/// A record: for a key, a beta at a time point, or (SINCE, UNTIL) a beta
/// tuple or an alpha stretch.
#[derive(Clone, Copy, Debug)]
enum Record {
    Beta(u8, u8, usize),
    Alpha(u8, usize, usize),
}

/// What a family of operators does with a record and with a time message.
trait Family {
    type Key: SweepState;
    fn new_key(interval: TimeInterval) -> Self::Key;
    /// The sweep of the time message `m`, as the operator runs it: the
    /// verdicts it emits, by beta tuple.
    fn sweep(key: &mut Self::Key, obs: &mut ObservationSequence, m: &TimeMessage, interval: TimeInterval)
        -> Vec<(u8, Vec<Range<usize>>)>;
    /// The state of a key as the test compares it.
    fn compared(key: &mut Self::Key) -> String {
        format!("{:?}", key.sweep_state())
    }
    /// A record, given the highest time point the time messages named.
    fn record(
        key: &mut Self::Key,
        obs: &mut ObservationSequence,
        record: Record,
        highest: usize,
        interval: TimeInterval,
    ) -> Vec<(u8, Vec<Range<usize>>)>;
}

fn tuple(t: u8) -> Vec<Constant> {
    vec![Constant::Int(t as i64)]
}

/// A family whose sweep reads its band alone: the band of a time message,
/// read right after the message named its timestamp, and a key's update over
/// a band.
trait BandFamily: Family {
    fn band(m: &TimeMessage, interval: TimeInterval, obs: &mut ObservationSequence) -> Option<Range<usize>>;
    fn update(key: &mut Self::Key, obs: &mut ObservationSequence, band: Range<usize>) -> Vec<(u8, Vec<Range<usize>>)>;
}

/// ONCE and PREVIOUS, EVENTUALLY and NEXT: a beta goes in as `beta` puts it,
/// a time message is swept over the selector `select` picks.
macro_rules! sequence_family {
    ($name:ident, $trait:ident, $init:expr,
     beta: |$key:ident, $bobs:ident, $tp:ident, $highest:ident, $binterval:ident| $beta:expr,
     select: |$m:ident, $interval:ident, $obs:ident| $select:expr
     $(, compared: |$ckey:ident| $compared:expr)?) => {
        struct $name;
        impl BandFamily for $name {
            fn band($m: &TimeMessage, $interval: TimeInterval, $obs: &mut ObservationSequence) -> Option<Range<usize>> {
                $select
            }
            fn update(key: &mut Self::Key, obs: &mut ObservationSequence, band: Range<usize>) -> Vec<(u8, Vec<Range<usize>>)> {
                vec![(0, key.update(obs, band))]
            }
        }
        impl Family for $name {
            type Key = Box<dyn $trait>;
            $(fn compared($ckey: &mut Self::Key) -> String {
                $compared
            })?
            fn new_key(interval: TimeInterval) -> Self::Key {
                $init(interval)
            }
            fn sweep(
                key: &mut Self::Key,
                obs: &mut ObservationSequence,
                m: &TimeMessage,
                interval: TimeInterval,
            ) -> Vec<(u8, Vec<Range<usize>>)> {
                Self::band(m, interval, obs).map_or(Vec::new(), |range| Self::update(key, obs, range))
            }
            fn record(
                $key: &mut Self::Key,
                $bobs: &mut ObservationSequence,
                record: Record,
                $highest: usize,
                $binterval: TimeInterval,
            ) -> Vec<(u8, Vec<Range<usize>>)> {
                match record {
                    Record::Beta(_, _, $tp) => vec![(0, $beta)],
                    Record::Alpha(..) => Vec::new(),
                }
            }
        }
    };
}

// ONCE: a window without an end raises the key's highest time point to the
// highest named one first (once over such a window).
sequence_family!(Once, OverlapFreeSequencesPast, init_overlap_free_past_once,
    beta: |key, obs, tp, highest, interval| {
        if interval.is_infinite() {
            key.set_max_tp(highest.max(tp));
        }
        key.insert_beta(tp, obs)
    },
    select: |m, interval, obs| once_message_selector(m, interval, obs),
    compared: |key| {
        let (min, max, _runs) = key.min_max_len();
        format!("{:?}", (key.slot(), min, max))
    });
// The ONCE aggregation in LETPAST: every window raises it.
sequence_family!(OnceInLetPast, OverlapFreeSequencesPast, init_overlap_free_past_once,
    beta: |key, obs, tp, highest, _interval| {
        key.set_max_tp(highest.max(tp));
        key.insert_beta(tp, obs)
    },
    select: |m, interval, obs| once_message_selector(m, interval, obs),
    compared: |key| {
        let (min, max, _runs) = key.min_max_len();
        format!("{:?}", (key.slot(), min, max))
    });
sequence_family!(Previous, OverlapFreeSequencesPast, init_overlap_free_past_prev,
    beta: |key, obs, tp, _highest, _interval| key.insert_beta(tp, obs),
    select: |m, _interval, _obs| Some(step_selector(m)));
sequence_family!(Eventually, OverlapFreeSequencesFuture, init_overlap_free_future_eventually,
    beta: |key, obs, tp, _highest, _interval| key.insert_beta(tp, obs),
    select: |m, interval, obs| {
        if interval.is_infinite() {
            // EVENTUALLY [a,*) sweeps over the band 0..0, no selector. The
            // operator's agenda leaves out the complete keys, whose update
            // changes nothing; the sweep here updates every key.
            (interval.get_start() > 0).then_some(0..0)
        } else {
            eventually_message_selector(m, interval, obs)
        }
    });
sequence_family!(EventuallyAggregation, OverlapFreeSequencesFuture, init_overlap_free_future_eventually,
    beta: |key, obs, tp, _highest, _interval| key.insert_beta(tp, obs),
    // [0,*) has nothing to sweep.
    select: |m, interval, obs| eventually_message_selector(m, interval, obs)
        .filter(|_| !(interval.is_infinite() && interval.get_start() == 0)));
sequence_family!(Next, OverlapFreeSequencesFuture, init_overlap_free_future_next,
    beta: |key, obs, tp, _highest, _interval| key.insert_beta(tp, obs),
    select: |m, _interval, _obs| Some(step_selector(m)));

fn alpha_ranges(lo: usize, hi: usize) -> Vec<TransmissionRange> {
    vec![if lo == hi { TransmissionRange::Single(lo) } else { TransmissionRange::Multiple(lo, hi) }]
}

fn by_tuple(out: Vec<(Vec<Constant>, Vec<Range<usize>>)>) -> Vec<(u8, Vec<Range<usize>>)> {
    out.into_iter()
        .map(|(t, ranges)| match t.as_slice() {
            [Constant::Int(i)] => (*i as u8, ranges),
            other => panic!("tuple {other:?}"),
        })
        .collect()
}

/// A subscriber's satisfactions as the test compares them: their extent, not
/// how many runs hold it.
fn extents(mut subscribers: Vec<(usize, usize, usize)>) -> Vec<(usize, usize)> {
    subscribers.sort_unstable();
    let mut extents: Vec<(usize, usize)> = subscribers.into_iter().map(|(_, lo, hi)| (lo, hi)).collect();
    extents.sort_unstable();
    extents
}

/// SINCE.
struct Since;
impl Family for Since {
    type Key = Box<dyn OverlapFreePartialSequencesPast>;
    fn compared(key: &mut Self::Key) -> String {
        format!("{:?}", (key.slot(), key.first_alpha(), extents(key.get_information(None))))
    }
    fn new_key(interval: TimeInterval) -> Self::Key {
        init_overlap_free_partial_since(interval)
    }
    fn sweep(key: &mut Self::Key, obs: &mut ObservationSequence, m: &TimeMessage, interval: TimeInterval)
        -> Vec<(u8, Vec<Range<usize>>)> {
        // SINCE [0,*) has no sweep.
        if interval.is_infinite() && interval.get_start() == 0 {
            return Vec::new();
        }
        since_message_selector(m, interval, obs)
            .map_or(Vec::new(), |range| by_tuple(key.insert_time_message(obs, range, m)))
    }
    fn record(
        key: &mut Self::Key,
        obs: &mut ObservationSequence,
        record: Record,
        _highest: usize,
        _interval: TimeInterval,
    ) -> Vec<(u8, Vec<Range<usize>>)> {
        match record {
            Record::Beta(_, t, tp) => vec![(t, key.insert_beta(&tuple(t), tp, obs))],
            Record::Alpha(_, lo, hi) => by_tuple(key.insert_alpha(alpha_ranges(lo, hi), obs)),
        }
    }
}

/// UNTIL.
struct Until;
impl Family for Until {
    type Key = Box<dyn OverlapFreePartialSequencesFuture>;
    fn compared(key: &mut Self::Key) -> String {
        format!("{:?}", (key.slot(), key.first_alpha(), key.oldest_tp(), extents(key.get_information(None))))
    }
    fn new_key(interval: TimeInterval) -> Self::Key {
        init_overlap_free_partial_future(interval)
    }
    fn sweep(key: &mut Self::Key, obs: &mut ObservationSequence, m: &TimeMessage, interval: TimeInterval)
        -> Vec<(u8, Vec<Range<usize>>)> {
        // UNTIL [0,*) has no sweep.
        if interval.is_infinite() && interval.get_start() == 0 {
            return Vec::new();
        }
        until_message_selector(m, interval, obs)
            .map_or(Vec::new(), |range| by_tuple(key.insert_time_message(obs, range, m)))
    }
    fn record(
        key: &mut Self::Key,
        obs: &mut ObservationSequence,
        record: Record,
        _highest: usize,
        _interval: TimeInterval,
    ) -> Vec<(u8, Vec<Range<usize>>)> {
        match record {
            Record::Beta(_, t, tp) => vec![(t, key.insert_beta(&tuple(t), tp, obs))],
            Record::Alpha(_, lo, hi) => by_tuple(key.insert_alpha(alpha_ranges(lo, hi), obs)),
        }
    }
}

/// One of the two instances.
struct Instance<F: Family> {
    obs: ObservationSequence,
    /// The highest time point the time messages named.
    highest: usize,
    keys: BTreeMap<u8, F::Key>,
    /// What was emitted, by key and beta tuple.
    emitted: BTreeMap<(u8, u8), BTreeSet<usize>>,
    /// The positions emitted again, by key and beta tuple.
    again: Vec<(u8, u8, usize)>,
}

impl<F: Family> Instance<F> {
    fn new(lookup: TimestampLookup) -> Self {
        Instance {
            obs: ObservationSequence::new(lookup),
            highest: 0,
            keys: BTreeMap::new(),
            emitted: BTreeMap::new(),
            again: Vec::new(),
        }
    }

    fn emit(&mut self, key: u8, out: Vec<(u8, Vec<Range<usize>>)>) {
        for (t, ranges) in out {
            let set = self.emitted.entry((key, t)).or_default();
            for tp in ranges.into_iter().flatten() {
                if !set.insert(tp) {
                    self.again.push((key, t, tp));
                }
            }
        }
    }

    fn message(&mut self, m: &TimeMessage, interval: TimeInterval) {
        self.obs.name(m);
        self.highest = self.highest.max(m.hi);
        let keys: Vec<u8> = self.keys.keys().copied().collect();
        for k in keys {
            let out = F::sweep(self.keys.get_mut(&k).unwrap(), &mut self.obs, m, interval);
            self.emit(k, out);
        }
    }

    fn record(&mut self, record: Record, interval: TimeInterval) {
        let k = match record {
            Record::Beta(k, ..) | Record::Alpha(k, ..) => k,
        };
        let key = self.keys.entry(k).or_insert_with(|| F::new_key(interval));
        let out = F::record(key, &mut self.obs, record, self.highest, interval);
        self.emit(k, out);
    }

    fn states(&mut self) -> Vec<(u8, String)> {
        self.keys.iter_mut().map(|(k, key)| (*k, F::compared(key))).collect()
    }
}

impl<F: BandFamily> Instance<F> {
    /// The time messages `ms` of one activation: each names its timestamp and
    /// adds its band, read right then, to the pending sweep; then every key
    /// is swept once over the hull.
    fn activation(&mut self, ms: &[TimeMessage], interval: TimeInterval) {
        let mut pending = PendingSweep::default();
        for m in ms {
            self.obs.name(m);
            self.highest = self.highest.max(m.hi);
            pending.add(F::band(m, interval, &mut self.obs), m.ts_hi());
        }
        let Some((Some(band), _)) = pending.take() else {
            return;
        };
        let keys: Vec<u8> = self.keys.keys().copied().collect();
        for k in keys {
            let out = F::update(self.keys.get_mut(&k).unwrap(), &mut self.obs, band.clone());
            self.emit(k, out);
        }
    }
}

/// Drives both instances through `steps` random steps and compares them
/// after each.
fn range_sweep_equals_point_sweeps<F: Family>(name: &str, interval: TimeInterval, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let mut rng = XorShift::new(seed);
        let start = rng.below(30);
        // What the source named, and its messages not yet read.
        let mut source: Option<(usize, usize)> = None;
        let mut in_flight: Vec<(usize, usize)> = Vec::new();
        let mut points: Instance<F> = Instance::new(TimestampLookup::Given);
        let mut ranges: Instance<F> = Instance::new(TimestampLookup::IdentityInTrace);
        let mut log = Vec::new();
        for step in 0..150 {
            match (rng.below(6), source) {
                (0 | 1, _) | (_, None) => {
                    let range = match source {
                        None => (start, start + rng.below(6)),
                        Some((lo, _)) if lo > 0 && rng.below(4) == 0 => (lo - 1 - rng.below(lo.min(6)), lo - 1),
                        Some((_, hi)) => (hi + 1, hi + 1 + rng.below(9)),
                    };
                    source = Some(source.map_or(range, |(lo, hi)| (lo.min(range.0), hi.max(range.1))));
                    in_flight.push(range);
                    log.push(format!("source names {range:?}"));
                }
                (2, _) => {
                    // One activation reads the messages that arrived.
                    let mut batch: Vec<(usize, usize)> = in_flight.drain(..).collect();
                    batch.sort_unstable();
                    log.push(format!("reads {batch:?}"));
                    for (lo, hi) in batch {
                        for t in lo..=hi {
                            points.message(&TimeMessage::point(t, t), interval);
                        }
                        ranges.message(&TimeMessage::identity(lo, hi), interval);
                    }
                }
                (3 | 4, Some((lo, hi))) => {
                    let record = Record::Beta(rng.below(2) as u8, rng.below(2) as u8, lo + rng.below(hi - lo + 1));
                    log.push(format!("{record:?}"));
                    points.record(record, interval);
                    ranges.record(record, interval);
                }
                (_, Some((lo, hi))) => {
                    let first = lo + rng.below(hi - lo + 1);
                    let record = Record::Alpha(rng.below(2) as u8, first, (first + rng.below(4)).min(hi));
                    log.push(format!("{record:?}"));
                    points.record(record, interval);
                    ranges.record(record, interval);
                }
            }
            let ctx = || format!("{name} {interval:?}, seed {seed}, step {step}:\n  {}", log.join("\n  "));
            assert_eq!(points.emitted, ranges.emitted, "emitted: {}", ctx());
            assert_eq!(points.states(), ranges.states(), "states: {}", ctx());
        }
    }
}

/// Drives two instances with the same records and time messages: one sweeps
/// each time message as it names its timestamp, the other sweeps the
/// messages of an activation once, over the hull of their bands. Every time
/// point has a timestamp, drawn up front, that does not decrease with the
/// time point, with repeats and jumps; the time points are named one per
/// message, in a random order, 1 to 8 per activation. Records arrive at
/// random time points between activations, also before their timestamp.
/// `past` tells ONCE (a beta at or before the position) from EVENTUALLY.
///
/// After every step: neither emitted a position twice; whatever either
/// emitted holds in the whole trace (the operators emit only what no
/// timestamp still to come can change); and the sweep per activation emitted
/// at least what the sweeps per message emitted. It reads every timestamp of
/// the activation and the hull holds every message's band, so it can place a
/// parked beta (or find it dead) that no single message's band reached: a
/// timestamp that bounds a beta's timestamp without reaching any beta itself
/// selects no band of its own. Once every time point is named, both emitted
/// exactly what holds in the whole trace.
fn activation_sweep_covers_message_sweeps<F: BandFamily>(
    name: &str,
    interval: TimeInterval,
    past: bool,
    seeds: std::ops::Range<u64>,
) {
    for seed in seeds {
        let mut rng = XorShift::new(seed);
        let n = 20 + rng.below(30);
        let mut ts = Vec::with_capacity(n);
        let mut t = rng.below(5);
        for _ in 0..n {
            t += match rng.below(4) {
                0 => 0,
                1 | 2 => 1 + rng.below(2),
                _ => 3 + rng.below(6),
            };
            ts.push(t);
        }
        let mut order: Vec<usize> = (0..n).collect();
        for i in (1..n).rev() {
            order.swap(i, rng.below(i + 1));
        }
        // What holds in the whole trace, by key, from the betas so far.
        let mut betas: BTreeMap<u8, BTreeSet<usize>> = BTreeMap::new();
        let holds = |betas: &BTreeMap<u8, BTreeSet<usize>>| -> BTreeMap<(u8, u8), BTreeSet<usize>> {
            betas
                .iter()
                .map(|(k, js)| {
                    let at = (0..n).filter(|i| {
                        js.iter().any(|j| {
                            let (early, late) = if past { (*j, *i) } else { (*i, *j) };
                            let d = ts[late] - ts[early];
                            early <= late && d >= interval.get_start() && interval.get_end().map_or(true, |b| d <= b)
                        })
                    });
                    ((*k, 0), at.collect())
                })
                .collect()
        };
        let mut named = 0;
        let mut messages: Instance<F> = Instance::new(TimestampLookup::Given);
        let mut activations: Instance<F> = Instance::new(TimestampLookup::Given);
        let mut log = Vec::new();
        for step in 0..=150 {
            // The last step names every time point not named yet.
            let last = step == 150;
            if last || (rng.below(5) < 2 && named < n) {
                let upto = if last { n } else { (named + 1 + rng.below(8)).min(n) };
                let batch: Vec<TimeMessage> = order[named..upto].iter().map(|&tp| TimeMessage::point(tp, ts[tp])).collect();
                named = upto;
                log.push(format!("reads {:?}", batch.iter().map(|m| (m.lo, m.ts_hi())).collect::<Vec<_>>()));
                for m in &batch {
                    messages.message(m, interval);
                }
                activations.activation(&batch, interval);
            } else {
                let record = Record::Beta(rng.below(2) as u8, 0, rng.below(n));
                if let Record::Beta(k, _, tp) = record {
                    betas.entry(k).or_default().insert(tp);
                }
                log.push(format!("{record:?}"));
                messages.record(record, interval);
                activations.record(record, interval);
            }
            let ctx = || format!("{name} {interval:?}, seed {seed}, step {step}:\n  {}", log.join("\n  "));
            assert!(messages.again.is_empty(), "emitted again one message at a time {:?}: {}", messages.again, ctx());
            assert!(activations.again.is_empty(), "emitted again per activation {:?}: {}", activations.again, ctx());
            let truth = holds(&betas);
            for instance in [&messages.emitted, &activations.emitted] {
                for (key, tps) in instance {
                    let wrong: Vec<&usize> = tps.iter().filter(|tp| !truth.get(key).is_some_and(|t| t.contains(tp))).collect();
                    assert!(wrong.is_empty(), "{key:?} emitted {wrong:?}, which does not hold: {}", ctx());
                }
            }
            for (key, tps) in &messages.emitted {
                let missing: Vec<&usize> = tps.difference(&activations.emitted[key]).collect();
                assert!(missing.is_empty(), "{key:?}: the sweep per activation lacks {missing:?}: {}", ctx());
            }
            if last {
                let truth: BTreeMap<(u8, u8), BTreeSet<usize>> = truth.into_iter().filter(|(_, tps)| !tps.is_empty()).collect();
                for instance in [&messages.emitted, &activations.emitted] {
                    let emitted: BTreeMap<(u8, u8), BTreeSet<usize>> =
                        instance.iter().filter(|(_, tps)| !tps.is_empty()).map(|(k, tps)| (*k, tps.clone())).collect();
                    assert_eq!(emitted, truth, "at the end: {}", ctx());
                }
            }
        }
    }
}

fn bounded(a: usize, b: usize) -> TimeInterval {
    TimeInterval::new(a, TS::FINITE(b))
}

fn unbounded(a: usize) -> TimeInterval {
    TimeInterval::new(a, TS::INFINITY)
}

const SEEDS: std::ops::Range<u64> = 1..300;

#[test]
fn once_range_sweep_equals_point_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), bounded(0, 0), unbounded(0), unbounded(2)] {
        range_sweep_equals_point_sweeps::<Once>("ONCE", interval, SEEDS);
        range_sweep_equals_point_sweeps::<OnceInLetPast>("ONCE aggregation in LETPAST", interval, SEEDS);
    }
}

#[test]
fn previous_range_sweep_equals_point_sweeps() {
    for interval in [bounded(1, 1), bounded(0, 3), bounded(1, 4)] {
        range_sweep_equals_point_sweeps::<Previous>("PREVIOUS", interval, SEEDS);
    }
}

#[test]
fn eventually_range_sweep_equals_point_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), unbounded(2)] {
        range_sweep_equals_point_sweeps::<Eventually>("EVENTUALLY", interval, SEEDS);
        range_sweep_equals_point_sweeps::<EventuallyAggregation>("EVENTUALLY aggregation", interval, SEEDS);
    }
}

#[test]
fn next_range_sweep_equals_point_sweeps() {
    for interval in [bounded(1, 1), bounded(0, 3)] {
        range_sweep_equals_point_sweeps::<Next>("NEXT", interval, SEEDS);
    }
}

#[test]
fn since_range_sweep_equals_point_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), unbounded(0), unbounded(2)] {
        range_sweep_equals_point_sweeps::<Since>("SINCE", interval, SEEDS);
    }
}

#[test]
fn until_range_sweep_equals_point_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), unbounded(0), unbounded(2)] {
        range_sweep_equals_point_sweeps::<Until>("UNTIL", interval, SEEDS);
    }
}

#[test]
fn once_activation_sweep_covers_message_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), bounded(0, 0), unbounded(0), unbounded(2)] {
        activation_sweep_covers_message_sweeps::<Once>("ONCE", interval, true, SEEDS);
        activation_sweep_covers_message_sweeps::<OnceInLetPast>("ONCE aggregation in LETPAST", interval, true, SEEDS);
    }
}

#[test]
fn eventually_activation_sweep_covers_message_sweeps() {
    for interval in [bounded(0, 3), bounded(2, 5), unbounded(2)] {
        activation_sweep_covers_message_sweeps::<Eventually>("EVENTUALLY", interval, false, SEEDS);
        activation_sweep_covers_message_sweeps::<EventuallyAggregation>("EVENTUALLY aggregation", interval, false, SEEDS);
    }
}
