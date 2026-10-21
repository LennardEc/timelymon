//! Range inserts against the per-point path.
//!
//! A structure that takes a record's ranges an alike run of betas at a time
//! (`RangeInsert`) must leave the state, and emit the positions, that
//! inserting the same time points one by one, ranges in order, gives. Three
//! instances run the same script: the reference inserts every beta on its
//! own (`insert_beta`) and sweeps and cleans up as the per-point path did,
//! the second takes each record's ranges whole (`insert_betas`) and sweeps
//! and cleans up as the operator does, and the third does the same with the
//! driver's steps counted. A script names time points (time messages, each
//! swept as the operator sweeps it), raises the key before a record as the
//! operator does, sends records of ranges, for one of two subscribers where
//! the key has subscribers, sends records of alphas where it reads alphas,
//! and cleans up, under each way of looking timestamps up: the store
//! (timestamps that do not decrease along the time points, with ties and
//! jumps, time points never named, messages out of order), the identity with
//! a kept-history edge, and the identity within a trace named a range at a
//! time. After every step each instance must hold the reference's state,
//! field by field, and the step must have emitted the reference's multiset of
//! positions for every subscriber; a clean-up that finishes the key finishes
//! it in all three.
//!
//! The exhaustive part puts every range and every pair of disjoint ranges on
//! eight time points between any two time messages of a set of histories;
//! the random part runs longer scripts on twelve, with clean-ups, and records
//! whose ranges overlap or do not ascend. The counted steps show that the
//! scripts take betas in alike runs of every kind the structure has. Fixed
//! scripts send the same betas twice, and show where an alike run must end.
//! The parked betas that the time path releases and the clean-up drops an
//! alike run at a time, and the parked readers that read a timestamp span at
//! a time, are checked against reading member by member. The last tests take
//! a range of a billion time points, and release a billion parked betas, in a
//! few steps.

use std::collections::BTreeMap;
use std::ops::Range;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::building_blocks::fast_hash::FastMap;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq, TimestampLookup};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    NegativeBetaAlphaSequence0A as NotUntilWithin, NegativeBetaAlphaSequence0Inf as NotUntilFromZero,
    OverlapFreePartialSequencesFuture as NotUntilFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
    BetaAlphaSequence0 as UntilWithin, BetaAlphaSequence0Inf as UntilFromZero, OverlapFreePartialSequencesFuture as UntilFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
    NegativeBetaAlphaSequence0A as NotSinceWithin, NegativeBetaAlphaSequence0Inf as NotSinceFromZero,
    OverlapFreePartialSequencesPast as NotSinceFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
    BetaAlphaSequence0 as SinceWithin, BetaAlphaSequence0Inf as SinceFromZero, OverlapFreePartialSequencesPast as SinceFamily,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
    parked_without_timestamp, BetaSatisfaction0 as EventuallyWithin, BetaSatisfaction0Inf as EventuallyFromZero,
    BetaSatisfactionA as EventuallyBetween, BetaSatisfactionAInf as EventuallyFrom, NextSatisfactionsGeneral,
    OverlapFreeSequencesFuture,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b as eventually_a_b;
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general as next;
use crate::operators::data_structures::overlap_free_sequences::neighbour_position::{alike_probes, NeighbourInsert};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    parked_reach, parked_reaches, BetaSatisfaction0, BetaSatisfaction0Inf, BetaSatisfactionA as OnceBetween,
    OverlapFreeSequencesPast, PrevSatisfactionsGeneral,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b as once_a_b;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general as prev;
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatAInf, NextSat, PrevSatA};
use crate::operators::data_structures::runs::legacy_parked::points::ParkedPoints;
use crate::operators::data_structures::runs::parked::{one_by_one, Parked, Probe, Selection};
use crate::operators::data_structures::runs::range_insert::{
    alike_run_by_run, emitted_multiset, insert_ranges, Alike, AlikeKind, RangeInsert, SubscriberBetas,
};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::future_temporal::future_shared_functionalities::{eventually_message_selector, until_message_selector};
use crate::operators::past_temporal::past_shared_functionalities::{once_message_selector, since_message_selector};
use crate::operators::temporal_shared_functions::step_selector;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::SettledView;
use crate::progress::time_message::TimeMessage;
use crate::timeunits::{TimeInterval, TS};
use crate::types::TransmissionRange::{self, Multiple, Single};
use crate::types::{flatten_transmission_ranges, get_last_elem, Valuation};

const LOOKUPS: [TimestampLookup; 3] = [TimestampLookup::Given, TimestampLookup::Identity, TimestampLookup::IdentityInTrace];

/// Positions emitted, each with the subscriber it was emitted for; a
/// structure without subscribers emits for subscriber 0.
type Emitted = Vec<(u8, Range<usize>)>;

/// The positions `out` emitted for `subscriber`.
fn of(subscriber: u8, out: Vec<Range<usize>>) -> Emitted {
    out.into_iter().map(|r| (subscriber, r)).collect()
}

/// The positions of `out`, by subscriber, each with how often it was emitted
/// (`emitted_multiset`); a subscriber with none is left out.
fn by_subscriber(out: &Emitted) -> BTreeMap<u8, BTreeMap<usize, usize>> {
    let mut ranges: BTreeMap<u8, Vec<Range<usize>>> = BTreeMap::new();
    for (subscriber, r) in out {
        ranges.entry(*subscriber).or_default().push(r.clone());
    }
    ranges.into_iter().map(|(subscriber, r)| (subscriber, emitted_multiset(&r))).filter(|(_, m)| !m.is_empty()).collect()
}

/// A structure under test, as its operator drives it through its family
/// trait ([`Family`]): one beta at a time (`insert_beta`), a record's ranges
/// (`insert_betas`), the raise before a record (`set_max_tp`) and the
/// clean-up (`clean_below`).
trait Subject: Sized {
    /// The family trait the operator drives the structure through.
    type Family: Family<Self>;
    /// How many subscribers the scripts send betas for.
    const SUBSCRIBERS: u8 = 1;
    /// Whether the scripts send alphas. A key that reads alphas forgets
    /// those below the frontier of a clean-up, below which the operator sends
    /// nothing more: the scripts send it no alpha and no beta below the
    /// frontier of an earlier clean-up.
    const ALPHAS: bool = false;
    fn fresh(interval: TimeInterval) -> Self;
    /// Runs `f` on the betas of `subscriber` as the range-insert driver
    /// takes them.
    fn driven<T>(&mut self, subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T;
    /// A record of alphas, as the operator hands it over; `reference` as for
    /// `sweep`.
    fn alphas(&mut self, _ranges: &[TransmissionRange], _obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        Vec::new()
    }
    /// The sweep of a time message, as the operator runs it; `reference` for
    /// the instance that takes the per-point path, where the two sweeps
    /// differ.
    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool) -> Emitted;
    /// The clean-up below `frontier`, as the operator runs it; `reference`
    /// as for `sweep`.
    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, _reference: bool) -> CleanUp {
        Self::Family::clean_below(self, frontier, obs)
    }
    /// The state, field by field.
    fn state(&self) -> String;
}

/// The calls of a family trait that an operator makes on a structure `S`
/// besides the sweep and the alphas: the betas of a subscriber, the raise
/// before a record, the clean-up.
trait Family<S> {
    fn insert_beta(s: &mut S, subscriber: u8, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn insert_betas(s: &mut S, subscriber: u8, ranges: &[TransmissionRange], obs: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn set_max_tp(s: &mut S, tp: usize);
    fn clean_below(s: &mut S, frontier: usize, obs: &mut ObservationSequence) -> CleanUp;
}

/// The marker `$marker` of the family trait `$family` of structures without
/// subscribers.
macro_rules! family {
    ($marker:ident, $family:ident) => {
        struct $marker;

        impl<S: $family> Family<S> for $marker {
            fn insert_beta(s: &mut S, _subscriber: u8, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
                s.insert_beta(tp, obs)
            }

            fn insert_betas(
                s: &mut S,
                _subscriber: u8,
                ranges: &[TransmissionRange],
                obs: &mut ObservationSequence,
            ) -> Vec<Range<usize>> {
                s.insert_betas(ranges, obs)
            }

            fn set_max_tp(s: &mut S, tp: usize) {
                s.set_max_tp(tp)
            }

            fn clean_below(s: &mut S, frontier: usize, obs: &mut ObservationSequence) -> CleanUp {
                s.clean_below(frontier, obs)
            }
        }
    };
}

family!(Past, OverlapFreeSequencesPast);
family!(Future, OverlapFreeSequencesFuture);

/// The valuation of a subscriber.
fn valuation(subscriber: u8) -> Valuation {
    vec![Constant::Int(subscriber.into())]
}

/// The calls of a family trait of keys with subscribers that an operator
/// makes besides those of [`Family`]: a record of alphas, and the sweep of a
/// time message.
trait SubscriberFamily<S> {
    /// A record of alphas; `reference` for the instance on the per-point path.
    fn alphas(s: &mut S, ranges: &[TransmissionRange], obs: &mut ObservationSequence, reference: bool) -> Emitted;
    /// The sweep of the time message `m` over a key whose window is
    /// `interval`.
    fn sweep(s: &mut S, interval: TimeInterval, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted;
}

/// The marker `$marker` of the family trait `$family` of keys with
/// subscribers, whose clean-up at a frontier is `$clean`; the operators
/// raise no such key before a record. SINCE and UNTIL (`positive`) take a
/// record of alphas whole on both paths and sweep the time points whose
/// alphas or betas a message's timestamps reach (`$selector`); NOT SINCE and
/// NOT UNTIL (`negated`) take one alpha at a time on the per-point path, and
/// a message runs their activation pass at the cut above the highest time
/// point with a timestamp.
macro_rules! subscriber_family {
    ($marker:ident, $family:ident, |$s:ident, $frontier:ident, $obs:ident| $clean:expr, $($kind:tt)+) => {
        struct $marker;

        impl<S: $family> Family<S> for $marker {
            fn insert_beta(s: &mut S, subscriber: u8, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
                s.insert_beta(&valuation(subscriber), tp, obs)
            }

            fn insert_betas(
                s: &mut S,
                subscriber: u8,
                ranges: &[TransmissionRange],
                obs: &mut ObservationSequence,
            ) -> Vec<Range<usize>> {
                s.insert_betas(&valuation(subscriber), ranges, obs)
            }

            fn set_max_tp(_s: &mut S, _tp: usize) {}

            fn clean_below($s: &mut S, $frontier: usize, $obs: &mut ObservationSequence) -> CleanUp {
                $clean
            }
        }

        subscriber_family!(@paths $marker, $family, $($kind)+);
    };
    (@paths $marker:ident, $family:ident, positive $selector:path) => {
        impl<S: $family> SubscriberFamily<S> for $marker {
            fn alphas(s: &mut S, ranges: &[TransmissionRange], obs: &mut ObservationSequence, _reference: bool) -> Emitted {
                by_valuation(s.insert_alpha(ranges.to_vec(), obs))
            }

            fn sweep(s: &mut S, interval: TimeInterval, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
                $selector(m, interval, obs).map_or_else(Vec::new, |relevant| by_valuation(s.insert_time_message(obs, relevant, m)))
            }
        }
    };
    (@paths $marker:ident, $family:ident, negated) => {
        impl<S: $family> SubscriberFamily<S> for $marker {
            fn alphas(s: &mut S, ranges: &[TransmissionRange], obs: &mut ObservationSequence, reference: bool) -> Emitted {
                if reference {
                    for tp in flatten_transmission_ranges(ranges.to_vec()) {
                        s.insert_alpha(tp, obs);
                    }
                } else {
                    s.insert_alphas(ranges, obs);
                }
                Vec::new()
            }

            fn sweep(s: &mut S, _interval: TimeInterval, _m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
                let settled_below = obs.highest_resolved_tp().map_or(0, |h| h + 1);
                by_valuation(s.compute_sats(&SettledView::scalar(settled_below).cut(settled_below), obs))
            }
        }
    };
}

// The clean-ups the due windows run (`since_due`, `until_due`), at a cut below
// which every time point is settled.
subscriber_family!(Since, SinceFamily, |s, frontier, obs| s.clean_up(frontier, obs), positive since_message_selector);
subscriber_family!(
    Until,
    UntilFamily,
    |s, frontier, obs| s.clean_settled(&SettledView::scalar(frontier).cut(frontier), obs),
    positive until_message_selector
);
subscriber_family!(NotSince, NotSinceFamily, |s, frontier, obs| s.clean_up_window(frontier, obs), negated);
subscriber_family!(
    NotUntil,
    NotUntilFamily,
    |s, frontier, obs| s.clean_settled(&SettledView::scalar(frontier).cut(frontier), obs),
    negated
);

/// The positions of a key's answer by valuation, by subscriber.
fn by_valuation(out: Vec<(Valuation, Vec<Range<usize>>)>) -> Emitted {
    out.into_iter()
        .flat_map(|(v, ranges)| match v.as_slice() {
            [Constant::Int(subscriber)] => of(u8::try_from(*subscriber).expect("a subscriber"), ranges),
            other => panic!("a subscriber {other:?}"),
        })
        .collect()
}

/// A step of a script.
#[derive(Clone, Debug)]
enum Op {
    /// A time message for `lo..=hi`, the first at timestamp `ts`.
    Name(usize, usize, usize),
    /// The operator raises the key to a time point before a record.
    Raise(usize),
    /// A record of ranges for a subscriber.
    Data(u8, Vec<TransmissionRange>),
    /// A record of alphas.
    Alpha(Vec<TransmissionRange>),
    /// The clean-up below a frontier, then the store's below the frontier's
    /// predecessor.
    Clean(usize),
}

/// How an instance takes a script's records and time messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Path {
    /// Every beta on its own, and the per-point path's sweep.
    PerPoint,
    /// Each record's ranges whole (`insert_betas`).
    Ranges,
    /// Each record's ranges through the driver, its steps counted.
    Counted,
}

/// One instance of a structure under test.
struct Instance<S> {
    subject: S,
    obs: ObservationSequence,
    interval: TimeInterval,
    path: Path,
    /// How the driver took the records' betas (`Path::Counted`).
    taken: Taken,
}

impl<S: Subject> Instance<S> {
    fn new(lookup: TimestampLookup, interval: TimeInterval, path: Path) -> Self {
        let obs = ObservationSequence::new(lookup);
        Instance { subject: S::fresh(interval), obs, interval, path, taken: Taken::default() }
    }

    /// One step of a script, on the instance's path.
    fn step(&mut self, op: &Op) -> Emitted {
        match op {
            Op::Name(lo, hi, ts) => {
                let m = TimeMessage { lo: *lo, hi: *hi, ts: *ts };
                self.obs.name(&m);
                self.subject.sweep(&m, &mut self.obs, self.path == Path::PerPoint)
            }
            Op::Raise(tp) => {
                S::Family::set_max_tp(&mut self.subject, *tp);
                Vec::new()
            }
            Op::Data(subscriber, ranges) => of(
                *subscriber,
                match self.path {
                    Path::PerPoint => flatten_transmission_ranges(ranges.clone())
                        .into_iter()
                        .flat_map(|tp| S::Family::insert_beta(&mut self.subject, *subscriber, tp, &mut self.obs))
                        .collect(),
                    Path::Ranges => S::Family::insert_betas(&mut self.subject, *subscriber, ranges, &mut self.obs),
                    Path::Counted => {
                        let counted = counted(&mut self.subject, *subscriber, ranges, &mut self.obs);
                        self.taken.add(counted.taken);
                        counted.emitted
                    }
                },
            ),
            Op::Alpha(ranges) => self.subject.alphas(ranges, &mut self.obs, self.path == Path::PerPoint),
            Op::Clean(frontier) => {
                if self.subject.clean(*frontier, &mut self.obs, self.path == Path::PerPoint) == CleanUp::CleanUp {
                    self.subject = S::fresh(self.interval);
                }
                if *frontier > 0 {
                    self.obs.clean_up_tp(frontier - 1);
                }
                Vec::new()
            }
        }
    }
}

/// The betas the driver took: on their own, and in alike runs by kind.
#[derive(Clone, Copy, Debug, Default)]
struct Taken {
    on_their_own: usize,
    extended: usize,
    parked: usize,
    dropped: usize,
    skipped: usize,
}

impl Taken {
    fn add(&mut self, other: Taken) {
        self.on_their_own += other.on_their_own;
        self.extended += other.extended;
        self.parked += other.parked;
        self.dropped += other.dropped;
        self.skipped += other.skipped;
    }

    /// The betas of the alike run `a`, counted by its kind.
    fn alike(&mut self, a: &Alike) {
        let betas = a.betas.hi - a.betas.lo + 1;
        match a.kind {
            AlikeKind::Extend { .. } => self.extended += betas,
            AlikeKind::Park => self.parked += betas,
            AlikeKind::Drop => self.dropped += betas,
            AlikeKind::Skip => self.skipped += betas,
        }
    }
}

/// What the scripts of a test did: the positions they emitted, and how the
/// driver took their betas.
#[derive(Debug, Default)]
struct Tally {
    emitted: usize,
    taken: Taken,
}

impl Tally {
    fn add(&mut self, other: Tally) {
        self.emitted += other.emitted;
        self.taken.add(other.taken);
    }
}

/// Runs `script` on the per-point path, with the ranges whole, and through
/// the counted driver, and compares them after every step.
fn compare<S: Subject>(name: &str, lookup: TimestampLookup, interval: TimeInterval, script: &[Op]) -> Tally {
    let mut reference: Instance<S> = Instance::new(lookup, interval, Path::PerPoint);
    let mut ranged: Instance<S> = Instance::new(lookup, interval, Path::Ranges);
    let mut counted: Instance<S> = Instance::new(lookup, interval, Path::Counted);
    let mut emitted = 0;
    for (step, op) in script.iter().enumerate() {
        let want = by_subscriber(&reference.step(op));
        let ctx = || format!("{name} {interval:?} under {lookup:?}, step {step} of {script:?}");
        for (path, instance) in [(Path::Ranges, &mut ranged), (Path::Counted, &mut counted)] {
            assert_eq!(by_subscriber(&instance.step(op)), want, "emitted on {path:?}: {}", ctx());
            assert_eq!(instance.subject.state(), reference.subject.state(), "state on {path:?}: {}", ctx());
        }
        emitted += want.values().flat_map(|m| m.values()).sum::<usize>();
    }
    Tally { emitted, taken: counted.taken }
}

/// The time messages of a random history on `0..n`, in the order they
/// arrive. The store: one time point per message, timestamps that do not
/// decrease along the time points, with ties and jumps, some time points
/// never named, neighbours swapped. The identity: ranges named anywhere. The
/// identity within the trace: a trace grown by ranges below and above where
/// it started.
fn history(rng: &mut StdRng, lookup: TimestampLookup, n: usize) -> Vec<Op> {
    let mut out = Vec::new();
    match lookup {
        TimestampLookup::Given => {
            let mut ts = rng.random_range(0..3);
            for tp in 0..n {
                if tp > 0 {
                    ts += [0, 0, 1, 1, 2, 3, 7][rng.random_range(0..7)];
                }
                if rng.random_bool(0.75) {
                    out.push(Op::Name(tp, tp, ts));
                }
            }
            for i in 0..out.len() {
                if rng.random_bool(0.3) {
                    let j = (i + 1 + rng.random_range(0..2)).min(out.len() - 1);
                    out.swap(i, j);
                }
            }
        }
        TimestampLookup::Identity => {
            for _ in 0..rng.random_range(1..5) {
                let lo = rng.random_range(0..n);
                let hi = (lo + rng.random_range(0..4)).min(n - 1);
                out.push(Op::Name(lo, hi, lo));
            }
        }
        TimestampLookup::IdentityInTrace => {
            let start = rng.random_range(0..n / 2);
            let (mut lo, mut hi) = (start, start + rng.random_range(0..3));
            out.push(Op::Name(lo, hi, lo));
            while hi + 1 < n || lo > 0 {
                if lo > 0 && rng.random_bool(0.3) {
                    let to = lo - 1;
                    lo = to.saturating_sub(rng.random_range(0..3));
                    out.push(Op::Name(lo, to, lo));
                } else if hi + 1 < n {
                    let from = hi + 1;
                    hi = (from + rng.random_range(0..4)).min(n - 1);
                    out.push(Op::Name(from, hi, from));
                } else {
                    break;
                }
                if rng.random_bool(0.25) {
                    break;
                }
            }
        }
    }
    out
}

/// A record's ranges on `0..n + 3` (above the time points named, too): one
/// range, or two in any order, overlapping now and then (betas that come
/// twice); single time points now and then.
fn record(rng: &mut StdRng, n: usize) -> Vec<TransmissionRange> {
    let range = |rng: &mut StdRng| {
        let lo = rng.random_range(0..n + 3);
        let hi = lo + rng.random_range(0..n + 3 - lo);
        if lo == hi && rng.random_bool(0.5) {
            Single(lo)
        } else {
            Multiple(lo, hi)
        }
    };
    let first = range(rng);
    if rng.random_bool(0.6) {
        return vec![first];
    }
    vec![first, range(rng)]
}

/// The ranges of `ranges` cut to their time points at or above `floor`.
fn at_or_above(ranges: &[TransmissionRange], floor: usize) -> Vec<TransmissionRange> {
    ranges
        .iter()
        .filter_map(|range| match range.time_points()? {
            Run { lo, .. } if lo >= floor => Some(range.clone()),
            Run { hi, .. } => (hi >= floor).then_some(Multiple(floor, hi)),
        })
        .collect()
}

/// A random script: the history's messages with records of betas (of a
/// random subscriber) and of alphas, raises and clean-ups between them, and
/// twenty more steps after the history ends.
fn random_script<S: Subject>(lookup: TimestampLookup, seed: u64, n: usize) -> Vec<Op> {
    let mut rng = StdRng::seed_from_u64(seed ^ (n as u64) << 32);
    let mut messages = history(&mut rng, lookup, n).into_iter();
    let mut script = Vec::new();
    // the highest time point named so far, which the operator raises a key to
    let mut named = 0;
    // for a key that reads alphas, the highest frontier of a clean-up so far
    let mut floor = 0;
    let mut ended = 0;
    while ended < 20 {
        match rng.random_range(0..10) {
            0..=3 => match messages.next() {
                Some(m) => {
                    if let Op::Name(_, hi, _) = m {
                        named = named.max(hi);
                    }
                    script.push(m);
                }
                None => ended += 1,
            },
            4..=5 if S::ALPHAS => script.push(Op::Alpha(at_or_above(&record(&mut rng, n), floor))),
            4..=8 => {
                let ranges = record(&mut rng, n);
                if rng.random_bool(0.5) {
                    script.push(Op::Raise(named.max(get_last_elem(&ranges))));
                }
                let subscriber = if S::SUBSCRIBERS > 1 { rng.random_range(0..S::SUBSCRIBERS) } else { 0 };
                script.push(Op::Data(subscriber, at_or_above(&ranges, floor)));
            }
            _ => {
                let frontier = rng.random_range(0..n + 1);
                if S::ALPHAS {
                    floor = floor.max(frontier);
                }
                script.push(Op::Clean(frontier));
            }
        }
        if messages.len() == 0 {
            ended += 1;
        }
    }
    script
}

/// Random scripts (`random_script`) under each lookup.
fn random_scripts<S: Subject>(name: &str, interval: TimeInterval, seeds: Range<u64>, n: usize) -> Tally {
    let mut tally = Tally::default();
    for lookup in LOOKUPS {
        for seed in seeds.clone() {
            tally.add(compare::<S>(name, lookup, interval, &random_script::<S>(lookup, seed, n)));
        }
    }
    tally
}

/// Every range and every pair of disjoint ranges on `0..8`, arriving after
/// each prefix of the messages of a few histories, after prior betas, alphas
/// and betas of the other subscriber where the structure has them, and now
/// and then a clean-up.
fn exhaustive<S: Subject>(name: &str, interval: TimeInterval, histories: Range<u64>) -> Tally {
    const N: usize = 8;
    let mut records: Vec<Vec<TransmissionRange>> = Vec::new();
    let range = |lo: usize, hi: usize| if lo == hi { Single(lo) } else { Multiple(lo, hi) };
    for lo in 0..N {
        for hi in lo..N {
            records.push(vec![range(lo, hi)]);
            for lo2 in hi + 2..N {
                for hi2 in lo2..N {
                    records.push(vec![range(lo, hi), range(lo2, hi2)]);
                }
            }
        }
    }
    let mut tally = Tally::default();
    for lookup in LOOKUPS {
        for seed in histories.clone() {
            let mut rng = StdRng::seed_from_u64(seed);
            let messages = history(&mut rng, lookup, N);
            let mut prior: Vec<Op> = (0..rng.random_range(0..3)).map(|_| Op::Data(0, record(&mut rng, N))).collect();
            if S::ALPHAS {
                prior.extend((0..rng.random_range(0..3)).map(|_| Op::Alpha(record(&mut rng, N))));
            }
            if S::SUBSCRIBERS > 1 {
                prior.push(Op::Data(S::SUBSCRIBERS - 1, record(&mut rng, N)));
            }
            let clean = rng.random_bool(0.3).then(|| rng.random_range(0..N));
            let floor = clean.filter(|_| S::ALPHAS).unwrap_or(0);
            for cut in 0..=messages.len() {
                for record in &records {
                    let mut script: Vec<Op> = prior.clone();
                    script.extend(messages[..cut].iter().cloned());
                    script.extend(clean.map(Op::Clean));
                    script.push(Op::Data(0, at_or_above(record, floor)));
                    script.extend(messages[cut..].iter().cloned());
                    tally.add(compare::<S>(name, lookup, interval, &script));
                }
            }
        }
    }
    tally
}

/// The driver's steps on a structure: the betas that go in on their own and
/// the alike runs, with the betas these hold, and the positions emitted.
#[derive(Default)]
struct Counted {
    taken: Taken,
    alike_runs: usize,
    emitted: Vec<Range<usize>>,
}

impl Counted {
    fn steps(&self) -> usize {
        self.taken.on_their_own + self.alike_runs
    }
}

/// The driver's steps for the betas of `ranges` of `subscriber` on
/// `subject`.
fn counted<S: Subject>(subject: &mut S, subscriber: u8, ranges: &[TransmissionRange], obs: &mut ObservationSequence) -> Counted {
    subject.driven(subscriber, |inner| {
        let mut counting = Counting { inner, counted: Counted::default() };
        counting.counted.emitted = insert_ranges(&mut counting, ranges, obs);
        counting.counted
    })
}

/// A structure whose driver steps are counted: every alike run that
/// `run_from` returns is taken, skipped runs too, which the driver inserts
/// nothing for.
struct Counting<'a, S: ?Sized> {
    inner: &'a mut S,
    counted: Counted,
}

impl<S: RangeInsert + ?Sized> RangeInsert for Counting<'_, S> {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.counted.taken.on_their_own += 1;
        self.inner.insert_one(tp, obs)
    }

    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        let alike = self.inner.run_from(from, to, obs);
        if let Some(a) = &alike {
            self.counted.alike_runs += 1;
            self.counted.taken.alike(a);
        }
        alike
    }

    fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.inner.insert_alike(a, obs)
    }

    fn check_alike(&mut self, a: &Alike, obs: &mut ObservationSequence) {
        self.inner.check_alike(a, obs)
    }
}

/// The steps the driver takes for one range of a billion time points on a
/// fresh structure after `prior`, under each lookup with a few time points
/// named and a clean-up.
fn steps_on_a_billion<S: Subject>(interval: TimeInterval, prior: &[Op]) -> Vec<(TimestampLookup, usize)> {
    let mut out = Vec::new();
    for (lookup, messages) in [
        (TimestampLookup::Given, vec![]),
        (TimestampLookup::Identity, vec![Op::Name(0, 5, 0), Op::Clean(3)]),
        (TimestampLookup::IdentityInTrace, vec![Op::Name(2, 9, 2), Op::Clean(4)]),
    ] {
        let mut instance: Instance<S> = Instance::new(lookup, interval, Path::Ranges);
        for op in messages.iter().chain(prior) {
            instance.step(op);
        }
        out.push((lookup, counted(&mut instance.subject, 0, &[Multiple(0, 1_000_000_000)], &mut instance.obs).steps()));
    }
    out
}

fn bounded(a: usize, b: usize) -> TimeInterval {
    TimeInterval::new(a, TS::FINITE(b))
}

fn unbounded(a: usize) -> TimeInterval {
    TimeInterval::new(a, TS::INFINITY)
}

// -------------------------------------------------------- PREVIOUS and NEXT

/// The parked points frozen at the merge (`legacy_parked::points`) that hold
/// the members of `parked` and its span: the members, and the ends of the
/// span that no member holds, parked and dropped again (a point that leaves
/// the list leaves its span as it was).
fn frozen_points(parked: &Parked) -> ParkedPoints {
    let mut frozen = ParkedPoints::new();
    for (tp, ()) in parked.members() {
        frozen.park(tp);
    }
    let Some((lo, hi)) = parked.span() else {
        return frozen;
    };
    let gone: Vec<usize> = [lo, hi].into_iter().filter(|end| !frozen.as_slice().contains(end)).collect();
    for end in &gone {
        frozen.park(*end);
    }
    frozen.drop_dead(|tp| if gone.contains(&tp) { Probe::<()>::Dead } else { Probe::Waiting });
    frozen
}

/// The time path of PREVIOUS, NEXT and the windows [a,b] of ONCE and
/// EVENTUALLY as it took the parked betas one at a time: the members of
/// `parked` that `selection` picks for `relevant`, probed one by one. Their
/// release is checked against the parked points frozen at the merge, on the
/// same members and span (`frozen_points`): the same points placed, the same
/// ones left parked. Returns the placed points, which the per-point path
/// inserts one by one.
fn release_one_by_one(
    parked: &mut Parked,
    selection: Selection,
    relevant: Range<usize>,
    mut probe: impl FnMut(usize) -> Probe<()>,
) -> Vec<usize> {
    let mut frozen = frozen_points(parked);
    let frozen_placed: Vec<usize> =
        selection.frozen(&mut frozen, relevant.start, relevant.end, &mut probe).into_iter().map(|(tp, ())| tp).collect();
    let placed: Vec<usize> = match selection.select(parked, relevant.start, relevant.end) {
        Some(m) => parked.release(m, one_by_one(|tp, _| probe(tp))).into_iter().map(|(run, ())| run.betas.lo).collect(),
        None => Vec::new(),
    };
    assert_eq!(placed, frozen_placed, "placed over {relevant:?}");
    assert!(parked.members().map(|(tp, ())| tp).eq(frozen.as_slice().iter().copied()), "left parked over {relevant:?}");
    placed
}

/// The clean-up of PREVIOUS, NEXT and the windows [a,b] of ONCE and
/// EVENTUALLY as it dropped the dead parked betas one at a time, checked
/// against the parked points frozen at the merge on the same members and
/// span; the clean-up that follows finds no dead one left.
fn drop_dead_one_by_one(parked: &mut Parked, mut probe: impl FnMut(usize) -> Probe<()>) {
    let mut frozen = frozen_points(parked);
    frozen.drop_dead(&mut probe);
    parked.drop_dead(one_by_one(|tp, _| probe(tp)));
    assert!(parked.members().map(|(tp, ())| tp).eq(frozen.as_slice().iter().copied()), "left parked");
}

/// The intervals of PREVIOUS and NEXT under test.
fn one_step_intervals() -> [TimeInterval; 4] {
    [unbounded(0), bounded(1, 1), bounded(0, 2), bounded(2, 3)]
}

/// The same betas twice: in two records, as a range over betas parked
/// before, and as overlapping ranges in one record, both before their
/// timestamps arrive or the second after, with or without a clean-up between
/// the arrivals and the time messages, under each of `intervals`. Every step
/// emits each position as often as the per-point path does, whose time path
/// releases as the parked points frozen at the merge did
/// (`release_one_by_one`).
fn repeated_betas<S: Subject>(name: &str, intervals: &[TimeInterval]) -> Tally {
    let records = [
        vec![Multiple(2, 6)],
        vec![Multiple(3, 5)],
        vec![Multiple(1, 4), Multiple(3, 7)],
        vec![Multiple(4, 6), Multiple(2, 3)],
    ];
    // timestamps with ties and a jump, one message per time point; the
    // identities name the trace at once
    let stamps = [0, 1, 2, 2, 3, 5, 6, 6, 7, 8];
    let messages = |lookup: TimestampLookup| -> Vec<Op> {
        match lookup {
            TimestampLookup::Given => stamps.iter().enumerate().map(|(tp, ts)| Op::Name(tp, tp, *ts)).collect(),
            _ => vec![Op::Name(0, stamps.len() - 1, 0)],
        }
    };
    let mut tally = Tally::default();
    for &interval in intervals {
        for lookup in LOOKUPS {
            for first in &records {
                for second in &records {
                    for clean in [None, Some(Op::Clean(1))] {
                        let both_before: Vec<Op> = [Op::Data(0, first.clone()), Op::Data(0, second.clone())]
                            .into_iter()
                            .chain(clean.clone())
                            .chain(messages(lookup))
                            .collect();
                        let second_after: Vec<Op> = [Op::Data(0, first.clone())]
                            .into_iter()
                            .chain(clean.clone())
                            .chain(messages(lookup))
                            .chain([Op::Data(0, second.clone())])
                            .collect();
                        tally.add(compare::<S>(name, lookup, interval, &both_before));
                        tally.add(compare::<S>(name, lookup, interval, &second_after));
                    }
                }
            }
        }
    }
    tally
}

#[test]
fn repeated_betas_emit_as_one_by_one() {
    let windows_a_b = A_B_WINDOWS.map(|(a, b)| bounded(a, b));
    // each family takes more betas than this in Extend runs
    for (name, tally, extended) in [
        ("PREVIOUS", repeated_betas::<PrevSatisfactionsGeneral>("PREVIOUS", &one_step_intervals()), 1_000),
        ("NEXT", repeated_betas::<NextSatisfactionsGeneral>("NEXT", &one_step_intervals()), 500),
        ("ONCE [a,b]", repeated_betas::<OnceBetween>("ONCE", &windows_a_b), 1_000),
        ("EVENTUALLY [a,b]", repeated_betas::<EventuallyBetween>("EVENTUALLY", &windows_a_b), 1_000),
    ] {
        eprintln!("{name}, betas twice: {tally:?}");
        assert!(tally.emitted > 1_000 && tally.taken.extended > extended && tally.taken.parked > 1_000, "{name}: {tally:?}");
    }
}

// ---------------------------------------------------------------- PREVIOUS

impl Subject for PrevSatisfactionsGeneral {
    type Family = Past;

    fn fresh(interval: TimeInterval) -> Self {
        PrevSatisfactionsGeneral::new(interval)
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(&mut NeighbourInsert(self))
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool) -> Emitted {
        let relevant = step_selector(m);
        if !reference {
            return of(0, self.update(obs, relevant));
        }
        let interval = self.interval;
        let placed = release_one_by_one(&mut self.parked, Selection::Within, relevant, |tp| prev::probe(tp, interval, obs));
        of(0, placed.into_iter().flat_map(|tp| self.insert_beta(tp, obs)).collect())
    }

    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, reference: bool) -> CleanUp {
        if reference {
            let interval = self.interval;
            drop_dead_one_by_one(&mut self.parked, |tp| prev::probe(tp, interval, obs));
        }
        self.clean_below(frontier, obs)
    }

    fn state(&self) -> String {
        format!("{:?} {:?}", self.satisfactions, self.parked)
    }
}

#[test]
fn previous_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for interval in one_step_intervals() {
        tally.add(exhaustive::<PrevSatisfactionsGeneral>("PREVIOUS", interval, 0..6));
        tally.add(random_scripts::<PrevSatisfactionsGeneral>("PREVIOUS", interval, 0..1500, 12));
    }
    eprintln!("PREVIOUS: {tally:?}");
    let Taken { extended, parked, dropped, .. } = tally.taken;
    assert!(extended > 100_000 && parked > 100_000 && dropped > 100_000, "{tally:?}");
}

/// A billion parked betas are probed at once. Under the identity within the
/// trace, the betas of a range above the trace wait for their timestamps and
/// park as one run, which a clean-up keeps; the time message that names all
/// but the last of them places every one whose successor it names, and they
/// go in as one run, the first on its own and the others extending it.
#[test]
fn previous_releases_a_billion_parked_betas_at_once() {
    const N: usize = 1_000_000_000;
    let mut instance: Instance<PrevSatisfactionsGeneral> =
        Instance::new(TimestampLookup::IdentityInTrace, unbounded(0), Path::Ranges);
    assert!(instance.step(&Op::Data(0, vec![Multiple(0, N)])).is_empty());
    instance.step(&Op::Clean(0));
    assert_eq!(instance.subject.parked.len(), N + 1);
    let emitted = instance.step(&Op::Name(0, N - 1, 0));
    let positions = |(_, r): &(u8, Range<usize>)| r.end.saturating_sub(r.start);
    assert_eq!(emitted.iter().map(positions).sum::<usize>(), N - 1, "{emitted:?}");
    assert_eq!(emitted.iter().map(|(_, r)| (r.start, r.end)).reduce(|a, b| (a.0.min(b.0), a.1.max(b.1))), Some((1, N)));
    let key = &instance.subject;
    assert_eq!(format!("{:?}", key.satisfactions), format!("{:?}", [PrevSatA::new((0, N - 1))]));
    assert_eq!(key.parked.members().collect::<Vec<_>>(), [(N - 1, ()), (N, ())]);
}

#[test]
fn previous_takes_a_billion_time_points_in_few_steps() {
    for interval in one_step_intervals() {
        for (lookup, steps) in steps_on_a_billion::<PrevSatisfactionsGeneral>(interval, &[]) {
            let most = if lookup == TimestampLookup::Given { 10 } else { 200 };
            assert!(steps < most, "PREVIOUS {interval:?} under {lookup:?}: {steps} steps");
        }
    }
}

// -------------------------------------------------------------------- NEXT

impl Subject for NextSatisfactionsGeneral {
    type Family = Future;

    fn fresh(interval: TimeInterval) -> Self {
        NextSatisfactionsGeneral::new(interval)
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(&mut NeighbourInsert(self))
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool) -> Emitted {
        let relevant = step_selector(m);
        if !reference {
            return of(0, self.update(obs, relevant));
        }
        let interval = self.interval;
        let placed = release_one_by_one(&mut self.parked, Selection::Within, relevant, |tp| next::probe(tp, interval, obs));
        of(0, placed.into_iter().flat_map(|tp| self.insert_beta(tp, obs)).collect())
    }

    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, reference: bool) -> CleanUp {
        if reference {
            let interval = self.interval;
            drop_dead_one_by_one(&mut self.parked, |tp| next::probe(tp, interval, obs));
        }
        self.clean_below(frontier, obs)
    }

    fn state(&self) -> String {
        format!("{:?} {:?}", self.satisfactions, self.parked)
    }
}

#[test]
fn next_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for interval in one_step_intervals() {
        tally.add(exhaustive::<NextSatisfactionsGeneral>("NEXT", interval, 0..6));
        tally.add(random_scripts::<NextSatisfactionsGeneral>("NEXT", interval, 0..1500, 12));
    }
    eprintln!("NEXT: {tally:?}");
    let Taken { extended, parked, dropped, .. } = tally.taken;
    assert!(extended > 50_000 && parked > 100_000 && dropped > 100_000, "{tally:?}");
}

/// NEXT's probe reads the timestamps of a beta's time point and of its
/// predecessor: every beta that `alike_probes` takes with the first one
/// probes as the first does. Every range on 1..=14 after each step of 300
/// random histories per lookup on twelve time points, with a clean-up among
/// them, for each interval under test.
#[test]
fn next_probe_answers_alike_inside_a_span() {
    // betas taken with the first, beyond the first
    let mut alike = 0;
    for interval in one_step_intervals() {
        for lookup in LOOKUPS {
            for seed in 0..300u64 {
                let mut rng = StdRng::seed_from_u64(seed);
                let mut steps = history(&mut rng, lookup, 12);
                let at = rng.random_range(0..=steps.len());
                steps.insert(at, Op::Clean(rng.random_range(0..12)));
                let mut obs = ObservationSequence::new(lookup);
                for (step, op) in steps.iter().enumerate() {
                    match *op {
                        Op::Name(lo, hi, ts) => obs.name(&TimeMessage { lo, hi, ts }),
                        Op::Clean(frontier) if frontier > 0 => obs.clean_up_tp(frontier - 1),
                        _ => {}
                    }
                    for from in 1..=14 {
                        for to in from..=14 {
                            let (end, p) = alike_probes::<NextSatisfactionsGeneral>(from, to, interval, &mut obs);
                            let ctx = format!("{interval:?} under {lookup:?}, step {step} of {steps:?}: [{from}, {to}] to {end}");
                            assert!(from <= end && end <= to, "{ctx}");
                            for tp in from..=end {
                                assert_eq!(next::probe(tp, interval, &mut obs), p, "{tp}: {ctx}");
                            }
                            alike += end - from;
                        }
                    }
                }
            }
        }
    }
    assert!(alike > 100_000, "{alike} betas taken with the first");
}

/// A billion parked betas are probed at once. Under the identity within the
/// trace, the betas of a range above the trace but the one at 0, which holds
/// no position, wait for their timestamps and park as one run, which a
/// clean-up keeps; the time message that names all but the last of them
/// places every one whose time point it names, and they go in as one run,
/// the first on its own and the others extending it.
#[test]
fn next_releases_a_billion_parked_betas_at_once() {
    const N: usize = 1_000_000_000;
    let mut instance: Instance<NextSatisfactionsGeneral> =
        Instance::new(TimestampLookup::IdentityInTrace, unbounded(0), Path::Ranges);
    assert!(instance.step(&Op::Data(0, vec![Multiple(0, N)])).is_empty());
    instance.step(&Op::Clean(0));
    assert_eq!(instance.subject.parked.len(), N);
    let emitted = instance.step(&Op::Name(0, N - 1, 0));
    let positions = |(_, r): &(u8, Range<usize>)| r.end.saturating_sub(r.start);
    assert_eq!(emitted.iter().map(positions).sum::<usize>(), N - 1, "{emitted:?}");
    assert_eq!(emitted.iter().map(|(_, r)| (r.start, r.end)).reduce(|a, b| (a.0.min(b.0), a.1.max(b.1))), Some((0, N - 1)));
    let key = &instance.subject;
    assert_eq!(format!("{:?}", key.satisfactions), format!("{:?}", [NextSat::new((N - 1, 0))]));
    assert_eq!(key.parked.members().collect::<Vec<_>>(), [(N, ())]);
}

#[test]
fn next_takes_a_billion_time_points_in_few_steps() {
    for interval in one_step_intervals() {
        for (lookup, steps) in steps_on_a_billion::<NextSatisfactionsGeneral>(interval, &[]) {
            let most = if lookup == TimestampLookup::Given { 10 } else { 200 };
            assert!(steps < most, "NEXT {interval:?} under {lookup:?}: {steps} steps");
        }
    }
}

// ------------------------------------------------------------- ONCE [0,b]

impl Subject for BetaSatisfaction0 {
    type Family = Past;

    fn fresh(interval: TimeInterval) -> Self {
        BetaSatisfaction0 { satisfactions: Vec::new(), min_tp: None, max_tp: None, interval }
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        match once_message_selector(m, self.interval, obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

const ONCE_0_B_ENDS: [usize; 4] = [0, 2, 3, 5];

#[test]
fn once_0_b_range_inserts_equal_the_per_point_path() {
    for b in ONCE_0_B_ENDS {
        let mut tally = exhaustive::<BetaSatisfaction0>("ONCE", bounded(0, b), 0..6);
        tally.add(random_scripts::<BetaSatisfaction0>("ONCE", bounded(0, b), 0..1500, 12));
        eprintln!("ONCE [0,{b}]: {tally:?}");
        assert!(tally.taken.extended > 100_000, "ONCE [0,{b}]: {tally:?}");
    }
}

#[test]
fn once_0_b_takes_a_billion_time_points_in_few_steps() {
    for b in ONCE_0_B_ENDS {
        // a run far above, which the range does not reach
        let prior = [Op::Data(0, vec![Single(2_000_000_000)])];
        for (lookup, steps) in steps_on_a_billion::<BetaSatisfaction0>(bounded(0, b), &prior) {
            let most = if lookup == TimestampLookup::Given { 10 } else { 200 };
            assert!(steps < most, "ONCE [0,{b}] under {lookup:?}: {steps} steps");
        }
    }
}

// ------------------------------------------------------------- ONCE [0,*)

impl Subject for BetaSatisfaction0Inf {
    type Family = Past;

    fn fresh(_interval: TimeInterval) -> Self {
        BetaSatisfaction0Inf { lowest: 0, highest: 0, initialized: false, max_tp: None }
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        match once_message_selector(m, unbounded(0), obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

/// ONCE [0,*) inserted range by range leaves the key the per-point inserts
/// leave, its lowest beta included, and emits what they emit, also for a
/// record whose ranges overlap or do not ascend. A record whose time points
/// ascend goes in by its first beta: every other beta of a range is in a
/// skipped run, and a later range of one time point goes in on its own, as
/// the driver hands it over, and changes nothing.
#[test]
fn once_unbounded_takes_a_record_by_its_first_beta() {
    let mut tally = exhaustive::<BetaSatisfaction0Inf>("ONCE", unbounded(0), 0..6);
    tally.add(random_scripts::<BetaSatisfaction0Inf>("ONCE", unbounded(0), 0..1500, 12));
    eprintln!("ONCE [0,*): {tally:?}");
    assert!(tally.taken.skipped > 100_000, "{tally:?}");
    for seed in 0..2_000u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut key = BetaSatisfaction0Inf::fresh(unbounded(0));
        let mut obs = ObservationSequence::new(TimestampLookup::Given);
        for _ in 0..5 {
            let mut ranges = record(&mut rng, 12);
            ranges.sort_by_key(TransmissionRange::start);
            if rng.random_bool(0.5) {
                key.set_max_tp(get_last_elem(&ranges));
            }
            let singles = ranges[1..].iter().filter(|r| r.is_single()).count();
            let on_their_own = counted(&mut key, 0, &ranges, &mut obs).taken.on_their_own;
            assert!(on_their_own <= 1 + singles, "seed {seed}, {ranges:?}: {on_their_own} betas on their own");
        }
    }
}

#[test]
fn once_unbounded_takes_a_billion_time_points_in_few_steps() {
    for (lookup, steps) in steps_on_a_billion::<BetaSatisfaction0Inf>(unbounded(0), &[]) {
        assert!(steps <= 2, "ONCE [0,*) under {lookup:?}: {steps} steps");
    }
}

// ------------------------------------------------------- EVENTUALLY [0,b]

/// A bounded EVENTUALLY window sweeps the time points whose betas a
/// timestamp of the message can reach, as `eventually_finite` does.
impl Subject for EventuallyWithin {
    type Family = Future;

    fn fresh(interval: TimeInterval) -> Self {
        EventuallyWithin { satisfactions: Vec::new(), min_tp: None, max_tp: None, interval }
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        match eventually_message_selector(m, self.interval, obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

const EVENTUALLY_0_B_ENDS: [usize; 4] = [0, 2, 3, 5];

#[test]
fn eventually_0_b_range_inserts_equal_the_per_point_path() {
    for b in EVENTUALLY_0_B_ENDS {
        let mut tally = exhaustive::<EventuallyWithin>("EVENTUALLY", bounded(0, b), 0..6);
        tally.add(random_scripts::<EventuallyWithin>("EVENTUALLY", bounded(0, b), 0..1500, 12));
        eprintln!("EVENTUALLY [0,{b}]: {tally:?}");
        assert!(tally.taken.extended > 100_000, "EVENTUALLY [0,{b}]: {tally:?}");
    }
}

/// Betas whose window starts above them, so that their records start at the
/// beta, and betas whose window start lowers the run before them: the store
/// after a clean-up, with a time point without a timestamp right above the
/// cleaned prefix, whose window starts at the next time point with a
/// timestamp, and the identity with a kept-history edge, where the window
/// starts of the betas above it fall back to the edge. The range inserts
/// leave those records and lowered runs as the per-point inserts leave them.
#[test]
fn corner_and_lowering_betas_go_in_on_their_own() {
    let store = [Op::Name(0, 0, 0), Op::Name(2, 2, 3), Op::Name(4, 4, 5), Op::Clean(3)];
    for b in [1, 2, 3] {
        for record in [vec![Multiple(3, 4)], vec![Multiple(1, 6)], vec![Single(4), Multiple(2, 3)]] {
            let mut script = store.to_vec();
            script.push(Op::Data(0, record));
            compare::<EventuallyWithin>("EVENTUALLY", TimestampLookup::Given, bounded(0, b), &script);
        }
        // the window start falls back to the kept-history edge at 2 + b
        let script = [Op::Clean(3), Op::Data(0, vec![Multiple(3, 12)]), Op::Data(0, vec![Multiple(0, 14)])];
        compare::<EventuallyWithin>("EVENTUALLY", TimestampLookup::Identity, bounded(0, b), &script);
    }
}

// ------------------------------------------------- EVENTUALLY [0,*), [a,*)

/// `eventually_infinite` never sweeps a window from 0.
impl Subject for EventuallyFromZero {
    type Family = Future;

    fn fresh(_interval: TimeInterval) -> Self {
        EventuallyFromZero { init: false, lowest: 0, highest: 0, min_tp: None, max_tp: None }
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, _m: &TimeMessage, _obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        Vec::new()
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

/// `eventually_infinite` sweeps every key of a window from a above 0 on every
/// message.
impl Subject for EventuallyFrom {
    type Family = Future;

    fn fresh(interval: TimeInterval) -> Self {
        EventuallyFrom { satisfactions: FutureSatAInf::new((0, 0, false)), initialized: false, min_tp: None, max_tp: None, interval }
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, _m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool) -> Emitted {
        of(0, self.update(obs, 0..0))
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

const EVENTUALLY_A_INF_STARTS: [usize; 3] = [1, 2, 4];

/// EVENTUALLY [0,*) takes a range by its last beta, and EVENTUALLY [a,*)
/// skips the betas without a window end and, once the key covers something,
/// those of a piece with window ends but its last; both leave the key, every
/// field of it, as the per-point inserts leave it.
#[test]
fn eventually_unbounded_range_inserts_equal_the_per_point_path() {
    let mut tally = exhaustive::<EventuallyFromZero>("EVENTUALLY", unbounded(0), 0..6);
    tally.add(random_scripts::<EventuallyFromZero>("EVENTUALLY", unbounded(0), 0..1500, 12));
    eprintln!("EVENTUALLY [0,*): {tally:?}");
    assert!(tally.taken.skipped > 100_000, "EVENTUALLY [0,*): {tally:?}");
    for a in EVENTUALLY_A_INF_STARTS {
        let mut tally = exhaustive::<EventuallyFrom>("EVENTUALLY", unbounded(a), 0..6);
        tally.add(random_scripts::<EventuallyFrom>("EVENTUALLY", unbounded(a), 0..1500, 12));
        eprintln!("EVENTUALLY [{a},*): {tally:?}");
        assert!(tally.taken.skipped > 100_000, "EVENTUALLY [{a},*): {tally:?}");
    }
}

#[test]
fn eventually_takes_a_billion_time_points_in_few_steps() {
    // a run far above, which the range does not reach, and a key that holds
    // a beta already
    let prior = [Op::Data(0, vec![Single(2_000_000_000)])];
    let mut cases: Vec<(String, Vec<(TimestampLookup, usize)>)> = Vec::new();
    for b in EVENTUALLY_0_B_ENDS {
        cases.push((format!("[0,{b}]"), steps_on_a_billion::<EventuallyWithin>(bounded(0, b), &prior)));
    }
    cases.push(("[0,*)".into(), steps_on_a_billion::<EventuallyFromZero>(unbounded(0), &[])));
    for a in EVENTUALLY_A_INF_STARTS {
        cases.push((format!("[{a},*)"), steps_on_a_billion::<EventuallyFrom>(unbounded(a), &prior)));
    }
    for (window, steps) in cases {
        for (lookup, steps) in steps {
            let most = if lookup == TimestampLookup::Given { 10 } else { 200 };
            assert!(steps < most, "EVENTUALLY {window} under {lookup:?}: {steps} steps");
        }
    }
}

// ------------------------------------- ONCE [a,b] and EVENTUALLY [a,b]

/// The windows [a,b] with a above 0 under test. Under the identities the
/// betas of EVENTUALLY whose timestamp lies below a are dead, and with
/// [5,7] some pieces hold more than one of them.
const A_B_WINDOWS: [(usize, usize); 7] = [(1, 1), (1, 2), (1, 3), (2, 2), (2, 5), (3, 4), (5, 7)];

/// The per-point path takes the runs part of the time message as the
/// operator does and the parked betas one by one (`release_one_by_one`),
/// and its clean-up drops the dead ones one by one first.
impl Subject for OnceBetween {
    type Family = Past;

    fn fresh(interval: TimeInterval) -> Self {
        OnceBetween::new(interval)
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool) -> Emitted {
        let interval = self.interval;
        let Some(relevant) = once_message_selector(m, interval, obs) else {
            return Vec::new();
        };
        if !reference {
            return of(0, self.update(obs, relevant));
        }
        let mut out = once_a_b::update_runs_a_b(self, interval, obs, &relevant);
        let placed = release_one_by_one(&mut self.parked, Selection::Band, relevant, |tp| once_a_b::probe(tp, interval, obs).kind());
        out.extend(placed.into_iter().flat_map(|tp| self.insert_beta(tp, obs)));
        of(0, out)
    }

    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, reference: bool) -> CleanUp {
        if reference {
            let interval = self.interval;
            drop_dead_one_by_one(&mut self.parked, |tp| once_a_b::probe(tp, interval, obs).kind());
        }
        self.clean_below(frontier, obs)
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

/// As for ONCE [a,b].
impl Subject for EventuallyBetween {
    type Family = Future;

    fn fresh(interval: TimeInterval) -> Self {
        EventuallyBetween::new(interval)
    }

    fn driven<T>(&mut self, _subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
        f(self)
    }

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool) -> Emitted {
        let interval = self.interval;
        let Some(relevant) = eventually_message_selector(m, interval, obs) else {
            return Vec::new();
        };
        if !reference {
            return of(0, self.update(obs, relevant));
        }
        let mut out = eventually_a_b::update_runs_a_b(self, interval, obs, &relevant);
        let placed =
            release_one_by_one(&mut self.parked, Selection::Band, relevant, |tp| eventually_a_b::probe(tp, interval, obs).kind());
        out.extend(placed.into_iter().flat_map(|tp| self.insert_beta(tp, obs)));
        of(0, out)
    }

    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, reference: bool) -> CleanUp {
        if reference {
            let interval = self.interval;
            drop_dead_one_by_one(&mut self.parked, |tp| eventually_a_b::probe(tp, interval, obs).kind());
        }
        self.clean_below(frontier, obs)
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }
}

#[test]
fn once_a_b_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (a, b) in A_B_WINDOWS {
        let mut window = exhaustive::<OnceBetween>("ONCE", bounded(a, b), 0..6);
        window.add(random_scripts::<OnceBetween>("ONCE", bounded(a, b), 0..1500, 12));
        eprintln!("ONCE [{a},{b}]: {window:?}");
        tally.add(window);
    }
    let Taken { extended, parked, dropped, .. } = tally.taken;
    assert!(extended > 100_000 && parked > 100_000 && dropped > 10_000, "{tally:?}");
}

#[test]
fn eventually_a_b_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (a, b) in A_B_WINDOWS {
        let mut window = exhaustive::<EventuallyBetween>("EVENTUALLY", bounded(a, b), 0..6);
        window.add(random_scripts::<EventuallyBetween>("EVENTUALLY", bounded(a, b), 0..1500, 12));
        eprintln!("EVENTUALLY [{a},{b}]: {window:?}");
        tally.add(window);
    }
    let Taken { extended, parked, dropped, .. } = tally.taken;
    assert!(extended > 100_000 && parked > 100_000 && dropped > 10_000, "{tally:?}");
}

/// The scripts that show where an alike run must end: a record whose betas
/// lie on both sides of a stored run's betas, parked betas placed around a
/// placed one, a beta that bridges two runs next to a run it reaches (under
/// the store and the identity within the trace, through the time path),
/// betas whose window starts fall back to the kept-history edge, and ranges
/// that bridge three runs and more.
#[test]
fn windows_a_b_fixed_scripts() {
    use Op::{Clean, Data, Name};
    let d = |ranges: &[(usize, usize)]| {
        Data(0, ranges.iter().map(|&(lo, hi)| if lo == hi { Single(lo) } else { Multiple(lo, hi) }).collect())
    };
    let in_trace_2_5 = vec![
        d(&[(5, 9)]),
        d(&[(3, 4)]),
        d(&[(11, 13)]),
        Name(6, 8, 6),
        Name(2, 3, 2),
        Name(10, 10, 10),
        Name(11, 13, 11),
        Name(14, 25, 14),
    ];
    let mut store_2_5 = vec![d(&[(1, 4), (7, 12)])];
    store_2_5.extend(
        [(8, 12), (11, 18), (0, 0), (7, 12), (2, 3), (1, 1), (3, 6), (4, 7), (5, 9), (6, 11), (9, 13), (10, 16), (12, 19), (13, 22)]
            .map(|(tp, ts)| Name(tp, tp, ts)),
    );
    let store_search = vec![
        Name(9, 9, 10),
        Name(7, 7, 7),
        d(&[(3, 3)]),
        d(&[(6, 11)]),
        Name(6, 6, 6),
        Name(4, 4, 5),
        Name(1, 1, 2),
        Name(8, 8, 9),
        d(&[(0, 2)]),
    ];
    let in_trace_3_4 = vec![
        d(&[(5, 7), (11, 11)]),
        Name(3, 3, 3),
        d(&[(2, 4), (8, 10)]),
        Name(11, 11, 11),
        Name(10, 11, 10),
        Name(0, 2, 0),
        Name(12, 25, 12),
    ];
    let bridges = |lo: usize, hi: usize| vec![d(&[(2, 2)]), d(&[(6, 6)]), d(&[(10, 10)]), d(&[(13, 14)]), d(&[(lo, hi)])];
    let mut scripts = vec![
        (TimestampLookup::IdentityInTrace, in_trace_2_5),
        (TimestampLookup::Given, store_2_5),
        (TimestampLookup::Given, store_search),
        (TimestampLookup::IdentityInTrace, in_trace_3_4),
    ];
    for lookup in [TimestampLookup::Identity, TimestampLookup::IdentityInTrace] {
        let named = if lookup == TimestampLookup::Identity { vec![] } else { vec![Name(0, 20, 0)] };
        for clean in 0..5 {
            let mut edge = named.clone();
            edge.extend([Clean(clean), d(&[(clean, 12)]), d(&[(0, 18)])]);
            scripts.push((lookup, edge));
        }
        for (lo, hi) in [(0, 18), (1, 12), (3, 9), (0, 30)] {
            let mut script = named.clone();
            script.extend(bridges(lo, hi));
            scripts.push((lookup, script));
        }
    }
    let mut tally = Tally::default();
    for (a, b) in A_B_WINDOWS {
        for (lookup, script) in &scripts {
            tally.add(compare::<OnceBetween>("ONCE", *lookup, bounded(a, b), script));
            tally.add(compare::<EventuallyBetween>("EVENTUALLY", *lookup, bounded(a, b), script));
        }
    }
    eprintln!("[a,b], fixed scripts: {tally:?}");
}

/// The probe of a parked ONCE or EVENTUALLY [a,b] beta, and the answer for
/// the members that probe alike from a first one on (`alike_probes`).
type ProbesAB = (
    fn(usize, TimeInterval, &mut ObservationSequence) -> Probe<Range<usize>>,
    fn(usize, usize, TimeInterval, &mut ObservationSequence) -> (usize, Probe<()>),
);

/// The answers for parked ONCE and EVENTUALLY [a,b] betas that probe alike
/// (`alike_probes`), by which the time path releases them and the clean-up
/// drops the dead ones, under the timestamps of `obs`: every member answered
/// for probes as the first one does, and dropping the dead members of a
/// list that holds every time point from 1 to 14 leaves the members that
/// dropping them one by one leaves, as the parked points frozen at the merge
/// do (`drop_dead_one_by_one`). Adds the dead members answered for with the
/// first, beyond the first, to `dead`, by family and lookup.
fn decides_alike(obs: &mut ObservationSequence, interval: TimeInterval, ctx: &str, dead: &mut BTreeMap<(&str, String), usize>) {
    let families: [(&str, ProbesAB); 2] =
        [("ONCE", (once_a_b::probe, once_a_b::alike_probes)), ("EVENTUALLY", (eventually_a_b::probe, eventually_a_b::alike_probes))];
    for (name, (probe, alike_probes)) in families {
        let ctx = format!("{name} {interval:?} under {:?}, {ctx}", obs.lookup());
        for from in 1..=14 {
            for to in from..=14 {
                let (end, p) = alike_probes(from, to, interval, obs);
                assert!(from <= end && end <= to, "[{from}, {to}] to {end}: {ctx}");
                for tp in from..=end {
                    assert_eq!(probe(tp, interval, obs).kind(), p, "{tp} in [{from}, {to}] to {end}: {ctx}");
                }
                if p == Probe::Dead {
                    *dead.entry((name, format!("{:?}", obs.lookup()))).or_default() += end - from;
                }
            }
        }
        let mut by_runs = Parked::new();
        by_runs.park(Run::new(1, 14), ());
        let mut one_by_one = by_runs.clone();
        by_runs.drop_dead(alike_run_by_run(alike_probes, interval, obs));
        drop_dead_one_by_one(&mut one_by_one, |tp| probe(tp, interval, obs).kind());
        assert_eq!(by_runs, one_by_one, "the members left: {ctx}");
    }
}

/// The answers by which ONCE and EVENTUALLY [a,b] release and drop their
/// parked betas hold for members that probe alike, and drop the dead ones as
/// dropping them one by one does (`decides_alike`): under every store
/// that knows any of the time points 0 to 6, with timestamps that leave gaps
/// that known neighbours bracket, with and without a clean-up; and after each
/// step of 300 random histories per lookup on twelve time points, with a
/// clean-up among them. The store gives dead betas of both families, the
/// identities those of EVENTUALLY whose timestamp lies below a, also for a
/// window that starts further up.
#[test]
fn dead_betas_drop_as_one_by_one() {
    let mut dead: BTreeMap<(&str, String), usize> = BTreeMap::new();
    let stamps: [[usize; 7]; 3] = [[0, 4, 4, 9, 10, 16, 17], [1, 1, 6, 6, 12, 13, 20], [0, 3, 8, 8, 9, 15, 21]];
    for (a, b) in A_B_WINDOWS.into_iter().chain([(9, 12)]) {
        let interval = bounded(a, b);
        for ts in stamps {
            for known in 0u32..1 << 7 {
                for clean in [0, 2, 4] {
                    let mut obs = ObservationSequence::new(TimestampLookup::Given);
                    for tp in (0..7).filter(|tp| known & (1 << tp) != 0) {
                        obs.name(&TimeMessage { lo: tp, hi: tp, ts: ts[tp] });
                    }
                    if clean > 0 {
                        obs.clean_up_tp(clean - 1);
                    }
                    decides_alike(&mut obs, interval, &format!("timestamps {ts:?}, known {known:#b}, clean-up below {clean}"), &mut dead);
                }
            }
        }
        for lookup in LOOKUPS {
            for seed in 0..300u64 {
                let mut rng = StdRng::seed_from_u64(seed);
                let mut steps = history(&mut rng, lookup, 12);
                let at = rng.random_range(0..=steps.len());
                steps.insert(at, Op::Clean(rng.random_range(0..12)));
                let mut obs = ObservationSequence::new(lookup);
                for (step, op) in steps.iter().enumerate() {
                    match *op {
                        Op::Name(lo, hi, ts) => obs.name(&TimeMessage { lo, hi, ts }),
                        Op::Clean(frontier) if frontier > 0 => obs.clean_up_tp(frontier - 1),
                        _ => {}
                    }
                    decides_alike(&mut obs, interval, &format!("step {step} of {steps:?}"), &mut dead);
                }
            }
        }
    }
    eprintln!("dead members answered with the first: {dead:?}");
    for lookup in LOOKUPS {
        assert!(dead.get(&("EVENTUALLY", format!("{lookup:?}"))).is_some_and(|n| *n > 10_000), "{lookup:?}: {dead:?}");
    }
    assert!(dead.get(&("ONCE", format!("{:?}", TimestampLookup::Given))).is_some_and(|n| *n > 10_000), "{dead:?}");
}

/// The positions parked ONCE [a,b] betas can still be placed at, read a
/// timestamp span at a time (`parked_reaches`), hold back the same runs as
/// the positions each member can be placed at: for every run of positions on
/// a grid, some pair of either list meets it exactly when some pair of the
/// other does. And the earliest parked EVENTUALLY [a,b] beta without a
/// timestamp, read a span at a time, is the one a walk over every member
/// finds. After every step of 400 random scripts per window and lookup.
#[test]
fn parked_readers_read_a_span_at_a_time() {
    let holds = |reaches: &[(usize, usize)], lo: usize, hi: usize| reaches.iter().any(|&(first, last)| first <= hi && lo <= last);
    let mut checked = 0;
    for (a, b) in A_B_WINDOWS {
        let interval = bounded(a, b);
        for lookup in LOOKUPS {
            for seed in 0..400u64 {
                let script = random_script::<OnceBetween>(lookup, seed, 12);
                let mut once: Instance<OnceBetween> = Instance::new(lookup, interval, Path::Ranges);
                let mut eventually: Instance<EventuallyBetween> = Instance::new(lookup, interval, Path::Ranges);
                for op in &script {
                    once.step(op);
                    eventually.step(op);
                    let by_span = parked_reaches(&once.subject.parked, interval, &mut once.obs);
                    let by_member: Vec<(usize, usize)> =
                        once.subject.parked.members().map(|(tp, ())| parked_reach(tp, interval, &mut once.obs)).collect();
                    for lo in 0..20 {
                        for hi in lo..22 {
                            assert_eq!(
                                holds(&by_span, lo, hi),
                                holds(&by_member, lo, hi),
                                "ONCE {interval:?} under {lookup:?}, seed {seed}, [{lo}, {hi}]: {by_span:?} against {by_member:?} after {script:?}"
                            );
                        }
                    }
                    let first_without_timestamp =
                        eventually.subject.parked.members().map(|(tp, ())| tp).find(|tp| parked_without_timestamp(*tp, &eventually.obs));
                    assert_eq!(
                        eventually.subject.first_parked_undated(&mut eventually.obs),
                        first_without_timestamp,
                        "EVENTUALLY {interval:?} under {lookup:?}, seed {seed} after {script:?}"
                    );
                    checked += usize::from(!once.subject.parked.is_empty()) + usize::from(!eventually.subject.parked.is_empty());
                }
            }
        }
    }
    assert!(checked > 10_000, "{checked} states with parked betas");
}

/// A range of a billion time points goes in in a few steps, below a run far
/// above it, and a billion parked betas are released at once: under the
/// identity within the trace, the betas of a range above the trace wait for
/// their timestamps and park as one run, which a clean-up keeps; the time
/// message that names them places every one (EVENTUALLY: drops those whose
/// timestamp lies below a), and they go in as one run. Its positions are
/// those the per-point path emits for the same script on forty time points,
/// scaled up.
#[test]
fn windows_a_b_take_a_billion_time_points_in_few_steps() {
    const N: usize = 1_000_000_000;
    // a run far above, which the range does not reach
    let prior = [Op::Data(0, vec![Single(2 * N)])];
    // a range of `n` betas above the trace, a clean-up, and the time message
    // that names them and the time points their windows reach, `reach` above
    let released = |n: usize, reach: usize| {
        [Op::Name(0, 0, 0), Op::Data(0, vec![Multiple(1, n)]), Op::Clean(0), Op::Name(1, n + reach, 1)]
    };
    let positions = |out: &Emitted| out.iter().map(|(_, r)| r.end.saturating_sub(r.start)).sum::<usize>();
    for (a, b) in A_B_WINDOWS {
        let interval = bounded(a, b);
        for (name, steps) in [
            ("ONCE", steps_on_a_billion::<OnceBetween>(interval, &prior)),
            ("EVENTUALLY", steps_on_a_billion::<EventuallyBetween>(interval, &prior)),
        ] {
            for (lookup, steps) in steps {
                let most = if lookup == TimestampLookup::Given { 10 } else { 200 };
                assert!(steps < most, "{name} [{a},{b}] under {lookup:?}: {steps} steps");
            }
        }
        // ONCE places every beta, with the positions a to b above it;
        // EVENTUALLY drops the betas below a and places the others, with the
        // positions down to 0
        let lookup = TimestampLookup::IdentityInTrace;
        let once_emitted = |n: usize| n + b - a;
        let eventually_emitted = |n: usize| n - a + 1;
        assert_eq!(compare::<OnceBetween>("ONCE", lookup, interval, &released(40, b)).emitted, once_emitted(40));
        assert_eq!(compare::<EventuallyBetween>("EVENTUALLY", lookup, interval, &released(40, 0)).emitted, eventually_emitted(40));
        let mut once: Instance<OnceBetween> = Instance::new(lookup, interval, Path::Ranges);
        let mut eventually: Instance<EventuallyBetween> = Instance::new(lookup, interval, Path::Ranges);
        let (once_script, eventually_script) = (released(N, b), released(N, 0));
        for (once_op, eventually_op) in once_script[..3].iter().zip(&eventually_script[..3]) {
            assert!(once.step(once_op).is_empty() && eventually.step(eventually_op).is_empty(), "{once_op:?}");
        }
        assert_eq!((once.subject.parked.len(), eventually.subject.parked.len()), (N, N));
        let once_out = once.step(&once_script[3]);
        let eventually_out = eventually.step(&eventually_script[3]);
        assert_eq!(positions(&once_out), once_emitted(N), "ONCE [{a},{b}]: {once_out:?}");
        assert_eq!(positions(&eventually_out), eventually_emitted(N), "EVENTUALLY [{a},{b}]: {eventually_out:?}");
        let (once_key, eventually_key) = (&once.subject, &eventually.subject);
        assert!(once_key.parked.is_empty() && eventually_key.parked.is_empty(), "[{a},{b}]");
        assert_eq!((once_key.satisfactions.len(), eventually_key.satisfactions.len()), (1, 1), "[{a},{b}]");
    }
}

// ------------------------------- SINCE, UNTIL, NOT SINCE, NOT UNTIL from 0

/// A key's subscribers, field by field, in the order of their valuations.
fn subscribers<E: std::fmt::Debug>(subscribers: &FastMap<Valuation, E>) -> String {
    let sorted: BTreeMap<&Valuation, &E> = subscribers.iter().collect();
    format!("{sorted:?}")
}

/// A key with subscribers under test, which the operator drives through
/// `$family`: two subscribers, records of alphas; `$fresh` builds the key,
/// `$sweeps` gives the window of a key that the operator sweeps on a time
/// message (none for SINCE and UNTIL [0,*), whose sweeps do nothing), and
/// `$fields` lists its fields besides its alphas and its subscribers.
macro_rules! subscriber_subject {
    ($structure:ident, $family:ident, $fresh:expr, $sweeps:expr, $fields:expr) => {
        impl Subject for $structure {
            type Family = $family;
            const SUBSCRIBERS: u8 = 2;
            const ALPHAS: bool = true;

            fn fresh(interval: TimeInterval) -> Self {
                $fresh(interval)
            }

            fn driven<T>(&mut self, subscriber: u8, f: impl FnOnce(&mut dyn RangeInsert) -> T) -> T {
                f(&mut SubscriberBetas { key: self, tuple: &valuation(subscriber) })
            }

            fn alphas(&mut self, ranges: &[TransmissionRange], obs: &mut ObservationSequence, reference: bool) -> Emitted {
                $family::alphas(self, ranges, obs, reference)
            }

            fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool) -> Emitted {
                match $sweeps(&*self) {
                    Some(interval) => $family::sweep(self, interval, m, obs),
                    None => Vec::new(),
                }
            }

            fn state(&self) -> String {
                format!("{:?} {} {:?}", self.satisfactions, subscribers(&self.subscribers), $fields(self))
            }
        }
    };
}

subscriber_subject!(
    SinceWithin,
    Since,
    |interval| SinceWithin { satisfactions: PartialSequence::empty(), subscribers: FastMap::default(), interval, seq_ceiling: 0 },
    |key: &SinceWithin| Some(key.interval),
    |key: &SinceWithin| key.seq_ceiling
);
subscriber_subject!(
    SinceFromZero,
    Since,
    |_| SinceFromZero { satisfactions: PartialSequence::empty(), subscribers: FastMap::default() },
    |_: &SinceFromZero| None,
    |_: &SinceFromZero| ()
);
subscriber_subject!(
    UntilWithin,
    Until,
    |interval| UntilWithin { satisfactions: PartialSequence::empty(), subscribers: FastMap::default(), interval, tp_ceiling: 0 },
    |key: &UntilWithin| Some(key.interval),
    |key: &UntilWithin| key.tp_ceiling
);
subscriber_subject!(
    UntilFromZero,
    Until,
    |_| UntilFromZero { satisfactions: PartialSequence::empty(), subscribers: FastMap::default() },
    |_: &UntilFromZero| None,
    |_: &UntilFromZero| ()
);
subscriber_subject!(
    NotSinceWithin,
    NotSince,
    |interval| NotSinceWithin { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), interval },
    |key: &NotSinceWithin| Some(key.interval),
    |_: &NotSinceWithin| ()
);
subscriber_subject!(
    NotSinceFromZero,
    NotSince,
    |_| NotSinceFromZero { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), scan_cursor: 0 },
    |_: &NotSinceFromZero| Some(unbounded(0)),
    |key: &NotSinceFromZero| key.scan_cursor
);
subscriber_subject!(
    NotUntilWithin,
    NotUntil,
    |interval| NotUntilWithin {
        satisfactions: AntiPartialSequence::empty(),
        subscribers: FastMap::default(),
        interval,
        evidence_low: 0
    },
    |key: &NotUntilWithin| Some(key.interval),
    |key: &NotUntilWithin| key.evidence_low
);
subscriber_subject!(
    NotUntilFromZero,
    NotUntil,
    |_| NotUntilFromZero {
        satisfactions: AntiPartialSequence::empty(),
        subscribers: FastMap::default(),
        scan_cursor: 0,
        evidence_low: 0
    },
    |_: &NotUntilFromZero| Some(unbounded(0)),
    |key: &NotUntilFromZero| (key.scan_cursor, key.evidence_low)
);

const FROM_ZERO_ENDS: [usize; 4] = [0, 2, 3, 5];

/// The exhaustive and the random scripts on a family's structures with a
/// window from 0: `Within` under each window end of `FROM_ZERO_ENDS`,
/// `FromZero` without an end; the tally of each window.
fn from_zero<Within: Subject, FromZero: Subject>(name: &str) -> Vec<(String, Tally)> {
    let mut out = Vec::new();
    for b in FROM_ZERO_ENDS {
        let mut tally = exhaustive::<Within>(name, bounded(0, b), 0..6);
        tally.add(random_scripts::<Within>(name, bounded(0, b), 0..1500, 12));
        out.push((format!("{name} [0,{b}]"), tally));
    }
    let mut tally = exhaustive::<FromZero>(name, unbounded(0), 0..6);
    tally.add(random_scripts::<FromZero>(name, unbounded(0), 0..1500, 12));
    out.push((format!("{name} [0,*)"), tally));
    out
}

/// SINCE and UNTIL from 0: a beta's record reads the alpha stretch next to
/// it and, with a window end, the timestamps; betas whose records extend one
/// run alone go in by the records of the first and the last.
#[test]
fn since_and_until_from_zero_range_inserts_equal_the_per_point_path() {
    let windows = [from_zero::<SinceWithin, SinceFromZero>("SINCE"), from_zero::<UntilWithin, UntilFromZero>("UNTIL")];
    for (window, tally) in windows.into_iter().flatten() {
        eprintln!("{window}: {tally:?}");
        assert!(tally.taken.extended > 100_000, "{window}: {tally:?}");
    }
}

/// NOT SINCE and NOT UNTIL from 0: a beta's record is its own position, and
/// a record of alphas goes in a range at a time.
#[test]
fn negated_since_and_until_from_zero_range_inserts_equal_the_per_point_path() {
    let windows =
        [from_zero::<NotSinceWithin, NotSinceFromZero>("NOT SINCE"), from_zero::<NotUntilWithin, NotUntilFromZero>("NOT UNTIL")];
    for (window, tally) in windows.into_iter().flatten() {
        eprintln!("{window}: {tally:?}");
        assert!(tally.taken.extended > 100_000, "{window}: {tally:?}");
    }
}

/// A range of a billion betas after an alpha run and a beta far above, which
/// the range does not reach: the betas within two time points of an end of
/// the alpha run go in on their own, the others in a few alike runs.
#[test]
fn windows_from_zero_take_a_billion_time_points_in_few_steps() {
    let prior = [Op::Alpha(vec![Multiple(3, 7)]), Op::Data(0, vec![Single(2_000_000_000)])];
    let mut cases: Vec<(String, Vec<(TimestampLookup, usize)>)> = Vec::new();
    for b in FROM_ZERO_ENDS {
        cases.push((format!("SINCE [0,{b}]"), steps_on_a_billion::<SinceWithin>(bounded(0, b), &prior)));
        cases.push((format!("UNTIL [0,{b}]"), steps_on_a_billion::<UntilWithin>(bounded(0, b), &prior)));
        cases.push((format!("NOT SINCE [0,{b}]"), steps_on_a_billion::<NotSinceWithin>(bounded(0, b), &prior)));
        cases.push((format!("NOT UNTIL [0,{b}]"), steps_on_a_billion::<NotUntilWithin>(bounded(0, b), &prior)));
    }
    cases.push(("SINCE [0,*)".into(), steps_on_a_billion::<SinceFromZero>(unbounded(0), &prior)));
    cases.push(("UNTIL [0,*)".into(), steps_on_a_billion::<UntilFromZero>(unbounded(0), &prior)));
    cases.push(("NOT SINCE [0,*)".into(), steps_on_a_billion::<NotSinceFromZero>(unbounded(0), &prior)));
    cases.push(("NOT UNTIL [0,*)".into(), steps_on_a_billion::<NotUntilFromZero>(unbounded(0), &prior)));
    for (window, steps) in cases {
        for (lookup, steps) in steps {
            assert!(steps < 20, "{window} under {lookup:?}: {steps} steps");
        }
    }
}
