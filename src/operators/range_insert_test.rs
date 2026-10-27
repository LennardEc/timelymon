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
//! jumps, messages out of order), the identity with a kept-history edge, and
//! the identity within a trace named a range at a time. The scripts that the
//! tests generate keep the timestamp contract (`contract_breach`): records
//! and time messages come in any order, a record before the timestamps of
//! its time points too, and neither a clean-up nor the activation pass of NOT
//! SINCE and NOT UNTIL settles a time point before its timestamp arrives.
//! After every step each instance must hold the reference's state, field by
//! field, and the step must have emitted the reference's multiset of
//! positions for every subscriber; a clean-up that finishes the key finishes
//! it in all three. SINCE and UNTIL with a window from a above 0 sweep and
//! clean up on all three instances as the operator does (their walks are
//! checked against the walks frozen at the merge, member by member, in
//! `overlap_free_partial_sequences::parked_tests`). The scripts that send the
//! same betas twice also run, with clean-ups between and after their time
//! messages, on the time path, the SINCE clean-up and UNTIL's due visit as
//! these took the parked betas one member at a time (`PerMemberTimePath`),
//! which mirrors the operator's paths in this file.
//!
//! The exhaustive part puts every range and every pair of disjoint ranges on
//! eight time points between any two time messages of a set of histories,
//! which leave some time points without a timestamp: each such script is the
//! start of an input. The random part runs longer scripts on twelve, whose
//! histories give a timestamp to every time point their records reach, with
//! clean-ups, a last one that settles every time point, and records whose
//! ranges overlap or do not ascend (`random_script`). The counted steps show
//! that the scripts take betas in alike runs of every kind the structure
//! has. Fixed scripts send the same betas twice, and show where an alike run
//! must end. The parked betas that the time path releases and the clean-up
//! drops an alike run at a time, and the parked readers that read a
//! timestamp span at a time, are checked against reading member by member.
//! The last tests take a range of a billion time points, and release a
//! billion parked betas, in a few steps.

use std::collections::BTreeMap;
use std::ops::Range;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use crate::building_blocks::fast_hash::FastMap;
use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, ObservationSequence, TimeSeq, TimestampLookup};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    NegativeBetaAlphaSequence0A as NotUntilWithin, NegativeBetaAlphaSequence0Inf as NotUntilFromZero,
    NegativeBetaAlphaSequenceAB as NotUntilBetween, NegativeBetaAlphaSequenceAInf as NotUntilFrom,
    OverlapFreePartialSequencesFuture as NotUntilFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{
    generic_time_update_sats, unpark_answer as until_unpark_answer, unparked_record as until_record,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
    BetaAlphaSequence0 as UntilWithin, BetaAlphaSequence0Inf as UntilFromZero, BetaAlphaSequenceA as UntilBetween,
    BetaAlphaSequenceAInf as UntilFrom, OverlapFreePartialSequencesFuture as UntilFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::convert_parked;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::{
    variant_a_b as until_a_b, variant_a_inf as until_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
    NegativeBetaAlphaSequence0A as NotSinceWithin, NegativeBetaAlphaSequence0Inf as NotSinceFromZero,
    NegativeBetaAlphaSequenceAB as NotSinceBetween, NegativeBetaAlphaSequenceAInf as NotSinceFrom,
    OverlapFreePartialSequencesPast as NotSinceFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
    BetaAlphaSequence0 as SinceWithin, BetaAlphaSequence0Inf as SinceFromZero, BetaAlphaSequenceA as SinceBetween,
    BetaAlphaSequenceAInf as SinceFrom, OverlapFreePartialSequencesPast as SinceFamily,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::unpark_answer as since_unpark_answer;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::{
    variant_a_b as since_a_b, variant_a_inf as since_a_inf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
    select, select_parked, update_time_sats_a_skeleton, update_time_subscribers,
};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA, PastSatA};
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
use crate::operators::data_structures::runs::fold::{fold_extend, group_extensions, insert_run};
use crate::operators::data_structures::runs::legacy_parked::points::ParkedPoints;
use crate::operators::data_structures::runs::parked::{one_by_one, Parked, Probe, Selection, StretchBound};
use crate::operators::data_structures::runs::range_insert::{
    alike_run_by_run, emitted_multiset, insert_ranges, Alike, AlikeKind, RangeInsert, SubscriberBetas,
};
use crate::operators::data_structures::runs::record::{Band, CheckedRuns, Members};
use crate::operators::data_structures::runs::rules;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::future_temporal::future_shared_functionalities::{eventually_message_selector, until_message_selector};
use crate::operators::future_temporal::until_due::{bounded_window, parked_resolution};
use crate::operators::past_temporal::past_shared_functionalities::{once_message_selector, since_message_selector};
use crate::operators::temporal_shared_functions::step_selector;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::{SettledCut, SettledView};
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Banded;
use crate::timeunits::{TimeInterval, TS};
use crate::types::TransmissionRange::{self, Multiple, Single};
use crate::types::{flatten_transmission_ranges, get_last_elem, Intervals, Valuation};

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
    /// differ. A sweep that settles time points settles none at or above
    /// `settle_below`, the lowest time point whose timestamp has not arrived.
    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool, settle_below: usize) -> Emitted;
    /// The clean-up below `frontier`, as the operator runs it; `reference`
    /// as for `sweep`.
    fn clean(&mut self, frontier: usize, obs: &mut ObservationSequence, _reference: bool) -> CleanUp {
        Self::Family::clean_below(self, frontier, obs)
    }
    /// The state, field by field.
    fn state(&self) -> String;
    /// The structure as the time path's agenda reads it (`Banded`); `None`
    /// for NOT SINCE and NOT UNTIL, which the agenda files by their pending
    /// betas alone.
    fn banded(&self) -> Option<&dyn Banded>;
    /// The operator's time path over the band `relevant` at the time message
    /// `m`, which only a structure that rejects some band needs.
    fn band_sweep(&mut self, _relevant: Range<usize>, _m: &TimeMessage, _obs: &mut ObservationSequence) -> Emitted {
        panic!("a structure that rejects a band has no time path over it")
    }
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
    /// `interval`; `settle_below` as for `Subject::sweep`.
    fn sweep(s: &mut S, interval: TimeInterval, m: &TimeMessage, obs: &mut ObservationSequence, settle_below: usize) -> Emitted;
    /// `Subject::banded`.
    fn banded(s: &S) -> Option<&dyn Banded>;
    /// `Subject::band_sweep`.
    fn band_sweep(s: &mut S, relevant: Range<usize>, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted;
}

/// The marker `$marker` of the family trait `$family` of keys with
/// subscribers, whose clean-up at a frontier is `$clean`; the operators
/// raise no such key before a record. SINCE and UNTIL (`positive`) take a
/// record of alphas whole on both paths and sweep the time points whose
/// alphas or betas a message's timestamps reach (`$selector`); NOT SINCE and
/// NOT UNTIL (`negated`) take one alpha at a time on the per-point path, and
/// a message runs their activation pass at the cut above the highest time
/// point with a timestamp, or lower, at the lowest time point whose
/// timestamp has not arrived: the pass settles no time point before its
/// timestamp.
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

            fn sweep(s: &mut S, interval: TimeInterval, m: &TimeMessage, obs: &mut ObservationSequence, _settle_below: usize) -> Emitted {
                $selector(m, interval, obs).map_or_else(Vec::new, |relevant| by_valuation(s.insert_time_message(obs, relevant, m)))
            }

            fn banded(s: &S) -> Option<&dyn Banded> {
                Some(s)
            }

            fn band_sweep(s: &mut S, relevant: Range<usize>, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
                by_valuation(s.insert_time_message(obs, relevant, m))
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

            fn sweep(s: &mut S, _interval: TimeInterval, _m: &TimeMessage, obs: &mut ObservationSequence, settle_below: usize) -> Emitted {
                let settled_below = obs.highest_resolved_tp().map_or(0, |h| h + 1).min(settle_below);
                by_valuation(s.compute_sats(&SettledView::scalar(settled_below).cut(settled_below), obs))
            }

            fn banded(_s: &S) -> Option<&dyn Banded> {
                None
            }

            fn band_sweep(_s: &mut S, _relevant: Range<usize>, _m: &TimeMessage, _obs: &mut ObservationSequence) -> Emitted {
                panic!("NOT SINCE and NOT UNTIL reject no band")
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

/// The time points whose timestamps the time messages of a script have
/// brought under a lookup: under the store the time points they named, under
/// the identity within the trace the trace, from the lowest time point named
/// to the highest, and under the identity every time point.
struct Arrived {
    lookup: TimestampLookup,
    named: RunSet,
}

impl Arrived {
    fn new(lookup: TimestampLookup) -> Self {
        Arrived { lookup, named: RunSet::new() }
    }

    /// The timestamps that the time messages among `ops` bring.
    fn after(lookup: TimestampLookup, ops: &[Op]) -> Self {
        let mut arrived = Arrived::new(lookup);
        for op in ops {
            if let Op::Name(lo, hi, _) = op {
                arrived.name(*lo, *hi);
            }
        }
        arrived
    }

    /// The time message for `lo..=hi` arrives.
    fn name(&mut self, lo: usize, hi: usize) {
        self.named.insert(Run::new(lo, hi));
    }

    /// The lowest time point whose timestamp has not arrived: nothing at or
    /// above it may be settled. Under the identity within the trace it is 0
    /// until the trace reaches 0, then the end of the trace plus one.
    fn first_missing(&self) -> usize {
        match self.lookup {
            TimestampLookup::Given => self.named.first_absent_from(0),
            TimestampLookup::Identity => usize::MAX,
            TimestampLookup::IdentityInTrace => match (self.named.as_slice().first(), self.named.as_slice().last()) {
                (Some(first), Some(last)) if first.lo == 0 => last.hi + 1,
                _ => 0,
            },
        }
    }
}

/// One instance of a structure under test.
struct Instance<S> {
    subject: S,
    obs: ObservationSequence,
    /// The timestamps the script's time messages have brought so far.
    arrived: Arrived,
    interval: TimeInterval,
    path: Path,
    /// How the driver took the records' betas (`Path::Counted`).
    taken: Taken,
}

impl<S: Subject> Instance<S> {
    fn new(lookup: TimestampLookup, interval: TimeInterval, path: Path) -> Self {
        let obs = ObservationSequence::new(lookup);
        Instance { subject: S::fresh(interval), obs, arrived: Arrived::new(lookup), interval, path, taken: Taken::default() }
    }

    /// The time message `m` arrives: its time points have their timestamps.
    fn name(&mut self, m: &TimeMessage) {
        self.obs.name(m);
        self.arrived.name(m.lo, m.hi);
    }

    /// One step of a script, on the instance's path.
    fn step(&mut self, op: &Op) -> Emitted {
        match op {
            Op::Name(lo, hi, ts) => {
                let m = TimeMessage { lo: *lo, hi: *hi, ts: *ts };
                self.name(&m);
                self.subject.sweep(&m, &mut self.obs, self.path == Path::PerPoint, self.arrived.first_missing())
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

/// What the scripts of a test did: how many ran, the positions they emitted,
/// and how the driver took their betas.
#[derive(Debug, Default)]
struct Tally {
    scripts: usize,
    emitted: usize,
    taken: Taken,
}

impl Tally {
    fn add(&mut self, other: Tally) {
        self.scripts += other.scripts;
        self.emitted += other.emitted;
        self.taken.add(other.taken);
    }
}

/// Runs `script` on the per-point path, with the ranges whole, and through
/// the counted driver, and compares them after every step. After every step
/// each instance also keeps the rule of the time path's agenda
/// (`band_rule_holds`), and the operator's time path over a band the
/// instance with the ranges whole rejects changes nothing
/// (`rejected_bands_change_nothing`).
fn compare<S: Subject>(name: &str, lookup: TimestampLookup, interval: TimeInterval, script: &[Op]) -> Tally {
    let mut reference: Instance<S> = Instance::new(lookup, interval, Path::PerPoint);
    let mut ranged: Instance<S> = Instance::new(lookup, interval, Path::Ranges);
    let mut counted: Instance<S> = Instance::new(lookup, interval, Path::Counted);
    let mut emitted = 0;
    let mut last_message = None;
    for (step, op) in script.iter().enumerate() {
        let want = by_subscriber(&reference.step(op));
        let ctx = || format!("{name} {interval:?} under {lookup:?}, step {step} of {script:?}");
        for (path, instance) in [(Path::Ranges, &mut ranged), (Path::Counted, &mut counted)] {
            assert_eq!(by_subscriber(&instance.step(op)), want, "emitted on {path:?}: {}", ctx());
            assert_eq!(instance.subject.state(), reference.subject.state(), "state on {path:?}: {}", ctx());
        }
        emitted += want.values().flat_map(|m| m.values()).sum::<usize>();
        for (path, instance) in [(Path::PerPoint, &reference), (Path::Ranges, &ranged), (Path::Counted, &counted)] {
            band_rule_holds(&instance.subject, path, &ctx);
        }
        if let Op::Name(lo, hi, ts) = op {
            last_message = Some(TimeMessage { lo: *lo, hi: *hi, ts: *ts });
        }
        if let Some(m) = &last_message {
            rejected_bands_change_nothing(&mut ranged, m, &ctx);
        }
    }
    Tally { scripts: 1, emitted, taken: counted.taken }
}

/// The bands `lo..hi` the agenda's rule is checked on: every band on
/// 0..=20, above every time point the scripts name, and one far above.
fn bands() -> impl Iterator<Item = (usize, usize)> {
    const TOP: usize = 20;
    const FAR: usize = 1 << 40;
    (0..=TOP).flat_map(|lo| (lo..=TOP).map(move |hi| (lo, hi))).chain([(FAR, FAR)])
}

/// The rule the time path's agenda relies on (`Banded`): a structure whose
/// slot lies below a band's start, or that has none, rejects the band.
fn band_rule_holds<S: Subject>(subject: &S, path: Path, ctx: &dyn Fn() -> String) {
    let Some(key) = subject.banded() else {
        return;
    };
    let slot = key.slot();
    for (lo, hi) in bands().filter(|&(lo, _)| slot < Some(lo)) {
        assert!(key.band_reject(lo, hi), "slot {slot:?} lies below {lo}, yet {lo}..{hi} is not rejected on {path:?}: {}", ctx());
    }
}

/// What a rejection promises a walk that skips the key: the operator's time
/// path over a band the structure rejects, at the last time message, emits
/// nothing and leaves the structure as it was. Checked on the bands with an
/// end at, one past, three past or 20 past their start, on 0..=20.
fn rejected_bands_change_nothing<S: Subject>(instance: &mut Instance<S>, m: &TimeMessage, ctx: &dyn Fn() -> String) {
    let rejected: Vec<(usize, usize)> = match instance.subject.banded() {
        Some(key) => (0..=20)
            .flat_map(|lo| [lo, lo + 1, lo + 3, 20].map(|hi| (lo, hi.max(lo))))
            .filter(|&(lo, hi)| key.band_reject(lo, hi))
            .collect(),
        None => return,
    };
    if rejected.is_empty() {
        return;
    }
    let before = instance.subject.state();
    for (lo, hi) in rejected {
        let out = instance.subject.band_sweep(lo..hi, m, &mut instance.obs);
        assert!(out.is_empty(), "{lo}..{hi} is rejected, yet the time path over it emitted {out:?}: {}", ctx());
    }
    assert_eq!(instance.subject.state(), before, "a rejected band changed the state: {}", ctx());
}

/// Which time points a random history names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Naming {
    /// Some: the store leaves about a quarter of them unnamed, and the trace
    /// may stop growing before it covers them.
    Some,
    /// Every time point that the records of a script reach (`reach`): the
    /// store names each, and the trace grows until it covers them.
    Every,
}

/// The time messages of a random history on `0..n`, in the order they
/// arrive. The store: one time point per message, timestamps that do not
/// decrease along the time points, with ties and jumps, some time points
/// never named, neighbours swapped. The identity: ranges named anywhere,
/// every timestamp known from the start. The identity within the trace: a
/// trace grown by ranges below and above where it started. With
/// `Naming::Every` the store names, and the trace covers, every time point
/// of `0..reach(n)`, and the identity's history stays on `0..n`.
fn history(rng: &mut StdRng, lookup: TimestampLookup, n: usize, naming: Naming) -> Vec<Op> {
    let every = naming == Naming::Every;
    let end = if every { reach(n) } else { n };
    let mut out = Vec::new();
    match lookup {
        TimestampLookup::Given => {
            let mut ts = rng.random_range(0..3);
            for tp in 0..end {
                if tp > 0 {
                    ts += [0, 0, 1, 1, 2, 3, 7][rng.random_range(0..7)];
                }
                if every || rng.random_bool(0.75) {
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
            while hi + 1 < end || lo > 0 {
                // a trace that covers every time point grows below once it
                // reaches the top
                if lo > 0 && (rng.random_bool(0.3) || (every && hi + 1 >= end)) {
                    let to = lo - 1;
                    lo = to.saturating_sub(rng.random_range(0..3));
                    out.push(Op::Name(lo, to, lo));
                } else if hi + 1 < end {
                    let from = hi + 1;
                    hi = (from + rng.random_range(0..4)).min(end - 1);
                    out.push(Op::Name(from, hi, from));
                } else {
                    break;
                }
                if !every && rng.random_bool(0.25) {
                    break;
                }
            }
        }
    }
    out
}

/// The end of the time points that the records of a script on `n` time
/// points reach, which lie above the time points of its history too.
fn reach(n: usize) -> usize {
    n + 3
}

/// A record's ranges on `0..reach(n)`: one range, or two in any order,
/// overlapping now and then (betas that come twice); single time points now
/// and then.
fn record(rng: &mut StdRng, n: usize) -> Vec<TransmissionRange> {
    let range = |rng: &mut StdRng| {
        let lo = rng.random_range(0..reach(n));
        let hi = lo + rng.random_range(0..reach(n) - lo);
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

/// A random script under the timestamp contract: the messages of a history
/// that gives a timestamp to every time point the records reach
/// (`Naming::Every`), with records of betas (of a random subscriber) and of
/// alphas, raises and clean-ups between them, twenty more steps after the
/// history ends, and a last clean-up that settles every time point. Records
/// come anywhere, before the timestamps of their time points too; a
/// clean-up's frontier is capped at the lowest time point whose timestamp
/// has not arrived. The script is checked against the contract
/// (`contract_breach`).
fn random_script<S: Subject>(lookup: TimestampLookup, seed: u64, n: usize) -> Vec<Op> {
    let mut rng = StdRng::seed_from_u64(seed ^ (n as u64) << 32);
    let mut messages = history(&mut rng, lookup, n, Naming::Every).into_iter();
    let mut script = Vec::new();
    let mut arrived = Arrived::new(lookup);
    // the highest time point named so far, which the operator raises a key to
    let mut named = 0;
    // for a key that reads alphas, the highest frontier of a clean-up so far
    let mut floor = 0;
    let mut ended = 0;
    while ended < 20 {
        match rng.random_range(0..10) {
            0..=3 => match messages.next() {
                Some(m) => {
                    if let Op::Name(lo, hi, _) = m {
                        named = named.max(hi);
                        arrived.name(lo, hi);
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
                let frontier = rng.random_range(0..n + 1).min(arrived.first_missing());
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
    script.push(Op::Clean(reach(n)));
    if let Some(breach) = contract_breach(lookup, S::ALPHAS, &script, Input::Whole) {
        panic!("the script of seed {seed} under {lookup:?} breaks the contract, {breach}: {script:?}");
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

/// How much of an input a script holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Input {
    /// All of it: every time point the script uses gets its timestamp.
    Whole,
    /// Its start: the timestamps of time points it uses may arrive later.
    Start,
}

/// The first breach of the timestamp contract in `script` under `lookup`, if
/// any: a clean-up that settles a time point whose timestamp has not arrived
/// (the trace starts at time point 0); for a key that reads alphas
/// (`alphas`), a record below the frontier of an earlier clean-up (the alpha
/// floor); and for a whole input, a time point at or below one the script
/// uses (a record, a raise, the last time point a clean-up settles) that
/// never gets its timestamp.
fn contract_breach(lookup: TimestampLookup, alphas: bool, script: &[Op], input: Input) -> Option<String> {
    let mut arrived = Arrived::new(lookup);
    let mut floor = 0;
    // the highest time point the script uses so far
    let mut used = None;
    for (step, op) in script.iter().enumerate() {
        match op {
            Op::Name(lo, hi, _) => arrived.name(*lo, *hi),
            Op::Raise(tp) => used = used.max(Some(*tp)),
            Op::Data(_, ranges) | Op::Alpha(ranges) => {
                for run in ranges.iter().filter_map(TransmissionRange::time_points) {
                    if alphas && run.lo < floor {
                        return Some(format!("step {step} sends a record at {} below the frontier {floor} of a clean-up", run.lo));
                    }
                    used = used.max(Some(run.hi));
                }
            }
            Op::Clean(frontier) => {
                let missing = arrived.first_missing();
                if *frontier > missing {
                    return Some(format!("step {step} settles time point {missing} before its timestamp"));
                }
                used = used.max(frontier.checked_sub(1));
                if alphas {
                    floor = floor.max(*frontier);
                }
            }
        }
    }
    match used {
        Some(tp) if input == Input::Whole && arrived.first_missing() <= tp => {
            Some(format!("time point {} never gets its timestamp", arrived.first_missing()))
        }
        _ => None,
    }
}

/// Every range and every pair of disjoint ranges on `0..8`, arriving after
/// each prefix of the messages of a few histories, after prior betas, alphas
/// and betas of the other subscriber where the structure has them, and now
/// and then a clean-up, whose frontier is capped at the lowest time point
/// whose timestamp has not arrived. The histories leave some time points
/// without a timestamp: each script is the start of an input that keeps the
/// timestamp contract (`contract_breach`).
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
            let messages = history(&mut rng, lookup, N, Naming::Some);
            let mut prior: Vec<Op> = (0..rng.random_range(0..3)).map(|_| Op::Data(0, record(&mut rng, N))).collect();
            if S::ALPHAS {
                prior.extend((0..rng.random_range(0..3)).map(|_| Op::Alpha(record(&mut rng, N))));
            }
            if S::SUBSCRIBERS > 1 {
                prior.push(Op::Data(S::SUBSCRIBERS - 1, record(&mut rng, N)));
            }
            let clean = rng.random_bool(0.3).then(|| rng.random_range(0..N));
            for cut in 0..=messages.len() {
                let clean = clean.map(|frontier| frontier.min(Arrived::after(lookup, &messages[..cut]).first_missing()));
                let floor = clean.filter(|_| S::ALPHAS).unwrap_or(0);
                for record in &records {
                    let mut script: Vec<Op> = prior.clone();
                    script.extend(messages[..cut].iter().cloned());
                    script.extend(clean.map(Op::Clean));
                    script.push(Op::Data(0, at_or_above(record, floor)));
                    script.extend(messages[cut..].iter().cloned());
                    if let Some(breach) = contract_breach(lookup, S::ALPHAS, &script, Input::Start) {
                        panic!("{name} {interval:?} under {lookup:?}: the script breaks the contract, {breach}: {script:?}");
                    }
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
/// the arrivals and the time messages, under each of `intervals`, after the
/// steps `prior`. Every step emits each position as often as the per-point
/// path does, whose time path releases the parked points of PREVIOUS, NEXT,
/// ONCE and EVENTUALLY as the parked points frozen at the merge did
/// (`release_one_by_one`).
fn repeated_betas<S: Subject>(name: &str, intervals: &[TimeInterval], prior: &[Op]) -> Tally {
    let mut tally = Tally::default();
    for (interval, lookup, script) in repeated_scripts(intervals, prior) {
        tally.add(compare::<S>(name, lookup, interval, &script));
    }
    tally
}

/// The scripts of `repeated_betas`, each with its interval and lookup.
fn repeated_scripts(intervals: &[TimeInterval], prior: &[Op]) -> Vec<(TimeInterval, TimestampLookup, Vec<Op>)> {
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
    let mut scripts = Vec::new();
    for &interval in intervals {
        for lookup in LOOKUPS {
            for first in &records {
                for second in &records {
                    for clean in [None, Some(Op::Clean(1))] {
                        let both_before: Vec<Op> = prior
                            .iter()
                            .cloned()
                            .chain([Op::Data(0, first.clone()), Op::Data(0, second.clone())])
                            .chain(clean.clone())
                            .chain(messages(lookup))
                            .collect();
                        let second_after: Vec<Op> = prior
                            .iter()
                            .cloned()
                            .chain([Op::Data(0, first.clone())])
                            .chain(clean.clone())
                            .chain(messages(lookup))
                            .chain([Op::Data(0, second.clone())])
                            .collect();
                        scripts.push((interval, lookup, both_before));
                        scripts.push((interval, lookup, second_after));
                    }
                }
            }
        }
    }
    scripts
}

#[test]
fn repeated_betas_emit_as_one_by_one() {
    let windows_a_b = A_B_WINDOWS.map(|(a, b)| bounded(a, b));
    // each family takes more betas than this in Extend runs
    for (name, tally, extended) in [
        ("PREVIOUS", repeated_betas::<PrevSatisfactionsGeneral>("PREVIOUS", &one_step_intervals(), &[]), 500),
        ("NEXT", repeated_betas::<NextSatisfactionsGeneral>("NEXT", &one_step_intervals(), &[]), 500),
        ("ONCE [a,b]", repeated_betas::<OnceBetween>("ONCE", &windows_a_b, &[]), 1_000),
        ("EVENTUALLY [a,b]", repeated_betas::<EventuallyBetween>("EVENTUALLY", &windows_a_b, &[]), 1_000),
    ] {
        eprintln!("{name}, betas twice: {tally:?}");
        assert!(tally.emitted > 1_000 && tally.taken.extended > extended && tally.taken.parked > 1_000, "{name}: {tally:?}");
    }
}

/// Whether no beta at or below a clean-up's frontier comes after it: the
/// frontier is the last settled time point, so the input sends none.
fn settled_after_clean(script: &[Op]) -> bool {
    let mut settled: Option<usize> = None;
    script.iter().all(|op| match op {
        Op::Clean(frontier) => {
            settled = settled.max(Some(*frontier));
            true
        }
        Op::Data(_, ranges) => ranges.iter().all(|range| settled.is_none_or(|f| Run::from(range).lo > f)),
        _ => true,
    })
}

/// How often each script of `repeated_scripts` emits a subscriber's position,
/// on every path, for the scripts in which no beta comes at or below a
/// clean-up's frontier after it: how many ran, how many with a clean-up, and
/// what each emitted more than once.
fn emitted_twice<S: Subject>(name: &str, intervals: &[TimeInterval], prior: &[Op]) -> (usize, usize) {
    let (mut runs, mut cleaned) = (0, 0);
    for (interval, lookup, script) in repeated_scripts(intervals, prior) {
        if !settled_after_clean(&script) {
            continue;
        }
        if script.iter().any(|op| matches!(op, Op::Clean(_))) {
            cleaned += 1;
        }
        for path in [Path::PerPoint, Path::Ranges, Path::Counted] {
            let mut instance: Instance<S> = Instance::new(lookup, interval, path);
            let mut seen: BTreeMap<(u8, usize), usize> = BTreeMap::new();
            for op in &script {
                for (subscriber, counts) in by_subscriber(&instance.step(op)) {
                    for (tp, n) in counts {
                        *seen.entry((subscriber, tp)).or_default() += n;
                    }
                }
            }
            let twice: Vec<_> = seen.iter().filter(|(_, &n)| n > 1).collect();
            assert!(twice.is_empty(), "{name} {interval:?} under {lookup:?} on {path:?}: {twice:?} in {script:?}");
            runs += 1;
        }
    }
    (runs, cleaned)
}

/// Every family emits a position of a tuple once, however often its beta
/// comes, and for SINCE, UNTIL and their negations its alphas too: the
/// scripts of `repeated_betas` in which no beta comes at or below a clean-up's
/// frontier after it, each step on its own, on every path, under each window
/// shape. PREVIOUS and NEXT: a beta a run holds adds nothing, and a clean-up
/// keeps the runs that hold a beta above its frontier. The source drops no
/// repeat for an operator that reads these families
/// (`source::repeats::facts_sent_once`).
#[test]
fn every_family_emits_a_repeated_input_once() {
    let a_b = A_B_WINDOWS.map(|(a, b)| bounded(a, b));
    let from_a = FROM_A_STARTS.map(unbounded);
    let zero_b = FROM_ZERO_ENDS.map(|b| bounded(0, b));
    let zero = [unbounded(0)];
    let alphas = [Op::Alpha(vec![Multiple(0, 9)]), Op::Alpha(vec![Multiple(11, 13)])];
    let alphas_twice = [alphas.clone(), alphas.clone()].concat();
    let families = [
        emitted_twice::<PrevSatisfactionsGeneral>("PREVIOUS", &one_step_intervals(), &[]),
        emitted_twice::<NextSatisfactionsGeneral>("NEXT", &one_step_intervals(), &[]),
        emitted_twice::<BetaSatisfaction0>("ONCE [0,b]", &ONCE_0_B_ENDS.map(|b| bounded(0, b)), &[]),
        emitted_twice::<BetaSatisfaction0Inf>("ONCE [0,*)", &zero, &[]),
        emitted_twice::<OnceBetween>("ONCE [a,b]", &a_b, &[]),
        emitted_twice::<EventuallyWithin>("EVENTUALLY [0,b]", &EVENTUALLY_0_B_ENDS.map(|b| bounded(0, b)), &[]),
        emitted_twice::<EventuallyFromZero>("EVENTUALLY [0,*)", &zero, &[]),
        emitted_twice::<EventuallyFrom>("EVENTUALLY [a,*)", &EVENTUALLY_A_INF_STARTS.map(unbounded), &[]),
        emitted_twice::<EventuallyBetween>("EVENTUALLY [a,b]", &a_b, &[]),
        emitted_twice::<SinceWithin>("SINCE [0,b]", &zero_b, &alphas),
        emitted_twice::<SinceFromZero>("SINCE [0,*)", &zero, &alphas),
        emitted_twice::<SinceBetween>("SINCE [a,b]", &a_b, &alphas),
        emitted_twice::<SinceFrom>("SINCE [a,*)", &from_a, &alphas),
        emitted_twice::<UntilWithin>("UNTIL [0,b]", &zero_b, &alphas),
        emitted_twice::<UntilFromZero>("UNTIL [0,*)", &zero, &alphas),
        emitted_twice::<UntilBetween>("UNTIL [a,b]", &a_b, &alphas),
        emitted_twice::<UntilFrom>("UNTIL [a,*)", &from_a, &alphas),
        emitted_twice::<NotSinceWithin>("NOT SINCE [0,b]", &zero_b, &alphas),
        emitted_twice::<NotSinceFromZero>("NOT SINCE [0,*)", &zero, &alphas),
        emitted_twice::<NotSinceBetween>("NOT SINCE [a,b]", &a_b, &alphas),
        emitted_twice::<NotSinceFrom>("NOT SINCE [a,*)", &from_a, &alphas),
        emitted_twice::<NotUntilWithin>("NOT UNTIL [0,b]", &zero_b, &alphas),
        emitted_twice::<NotUntilFromZero>("NOT UNTIL [0,*)", &zero, &alphas),
        emitted_twice::<NotUntilBetween>("NOT UNTIL [a,b]", &a_b, &alphas),
        emitted_twice::<NotUntilFrom>("NOT UNTIL [a,*)", &from_a, &alphas),
        emitted_twice::<SinceBetween>("SINCE [a,b], alphas twice", &a_b, &alphas_twice),
        emitted_twice::<SinceFromZero>("SINCE [0,*), alphas twice", &zero, &alphas_twice),
        emitted_twice::<UntilBetween>("UNTIL [a,b], alphas twice", &a_b, &alphas_twice),
        emitted_twice::<UntilFromZero>("UNTIL [0,*), alphas twice", &zero, &alphas_twice),
        emitted_twice::<NotSinceBetween>("NOT SINCE [a,b], alphas twice", &a_b, &alphas_twice),
        emitted_twice::<NotSinceFromZero>("NOT SINCE [0,*), alphas twice", &zero, &alphas_twice),
        emitted_twice::<NotUntilBetween>("NOT UNTIL [a,b], alphas twice", &a_b, &alphas_twice),
        emitted_twice::<NotUntilFromZero>("NOT UNTIL [0,*), alphas twice", &zero, &alphas_twice),
    ];
    for (runs, cleaned) in families {
        assert!(runs > 500 && cleaned > 30, "{runs} runs, {cleaned} scripts with a clean-up");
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool, _settle_below: usize) -> Emitted {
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

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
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
    assert!(extended > 50_000 && parked > 100_000 && dropped > 100_000, "{tally:?}");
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool, _settle_below: usize) -> Emitted {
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

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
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
                let mut steps = history(&mut rng, lookup, 12, Naming::Some);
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool, _settle_below: usize) -> Emitted {
        match once_message_selector(m, self.interval, obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
    }

    fn band_sweep(&mut self, relevant: Range<usize>, _m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
        of(0, self.update(obs, relevant))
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool, _settle_below: usize) -> Emitted {
        match once_message_selector(m, unbounded(0), obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool, _settle_below: usize) -> Emitted {
        match eventually_message_selector(m, self.interval, obs) {
            Some(relevant) => of(0, self.update(obs, relevant)),
            None => Vec::new(),
        }
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
    }

    fn band_sweep(&mut self, relevant: Range<usize>, _m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
        of(0, self.update(obs, relevant))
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

    fn sweep(&mut self, _m: &TimeMessage, _obs: &mut ObservationSequence, _reference: bool, _settle_below: usize) -> Emitted {
        Vec::new()
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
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

    fn sweep(&mut self, _m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool, _settle_below: usize) -> Emitted {
        of(0, self.update(obs, 0..0))
    }

    fn state(&self) -> String {
        format!("{self:?}")
    }

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool, _settle_below: usize) -> Emitted {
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

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
    }

    fn band_sweep(&mut self, relevant: Range<usize>, _m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
        of(0, self.update(obs, relevant))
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

    fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, reference: bool, _settle_below: usize) -> Emitted {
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

    fn banded(&self) -> Option<&dyn Banded> {
        Some(self)
    }

    fn band_sweep(&mut self, relevant: Range<usize>, _m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
        of(0, self.update(obs, relevant))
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
                let mut steps = history(&mut rng, lookup, 12, Naming::Some);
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

            fn sweep(&mut self, m: &TimeMessage, obs: &mut ObservationSequence, _reference: bool, settle_below: usize) -> Emitted {
                match $sweeps(&*self) {
                    Some(interval) => $family::sweep(self, interval, m, obs, settle_below),
                    None => Vec::new(),
                }
            }

            fn state(&self) -> String {
                format!("{:?} {} {:?}", self.satisfactions, subscribers(&self.subscribers), $fields(self))
            }

            fn banded(&self) -> Option<&dyn Banded> {
                $family::banded(self)
            }

            fn band_sweep(&mut self, relevant: Range<usize>, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
                $family::band_sweep(self, relevant, m, obs)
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

// ------------------------------------- SINCE and UNTIL from a above 0

subscriber_subject!(
    SinceBetween,
    Since,
    |interval| SinceBetween { satisfactions: PartialSequence::empty(), subscribers: FastMap::default(), interval, seq_ceiling: 0 },
    |key: &SinceBetween| Some(key.interval),
    |key: &SinceBetween| key.seq_ceiling
);
subscriber_subject!(
    SinceFrom,
    Since,
    |interval| SinceFrom { satisfactions: PartialSequence::empty(), subscribers: FastMap::default(), interval },
    |key: &SinceFrom| Some(key.interval),
    |_: &SinceFrom| ()
);
// The due visits convert the parked betas whose outcome is final, as under
// an operator that flushes at the end of the stream.
subscriber_subject!(
    UntilBetween,
    Until,
    |interval| UntilBetween {
        satisfactions: PartialSequence::empty(),
        subscribers: FastMap::default(),
        interval,
        tp_ceiling: 0,
        resolved: Vec::new(),
        flushes: true
    },
    |key: &UntilBetween| Some(key.interval),
    |key: &UntilBetween| (key.tp_ceiling, key.resolved.clone())
);
subscriber_subject!(
    UntilFrom,
    Until,
    |interval| UntilFrom {
        satisfactions: PartialSequence::empty(),
        subscribers: FastMap::default(),
        interval,
        resolved: Vec::new(),
        flushes: true
    },
    |key: &UntilFrom| Some(key.interval),
    |key: &UntilFrom| key.resolved.clone()
);

/// The windows [a,*) with a above 0 under test.
const FROM_A_STARTS: [usize; 3] = [1, 2, 4];

/// The exhaustive and the random scripts on a family's structures with a
/// window from a above 0: `Between` under each window of `A_B_WINDOWS`,
/// `From` under each start of `FROM_A_STARTS`; the tally of each window.
fn from_a<Between: Subject, From: Subject>(name: &str) -> Vec<(String, Tally)> {
    let mut out = Vec::new();
    for (a, b) in A_B_WINDOWS {
        let mut tally = exhaustive::<Between>(name, bounded(a, b), 0..6);
        tally.add(random_scripts::<Between>(name, bounded(a, b), 0..1500, 12));
        out.push((format!("{name} [{a},{b}]"), tally));
    }
    for a in FROM_A_STARTS {
        let mut tally = exhaustive::<From>(name, unbounded(a), 0..6);
        tally.add(random_scripts::<From>(name, unbounded(a), 0..1500, 12));
        out.push((format!("{name} [{a},*)"), tally));
    }
    out
}

/// SINCE from a above 0: a beta holds its record or parks with the end of
/// the alpha stretch after it; betas whose records extend one run alone go
/// in by the records of the first and the last, and betas that park with one
/// bound park as one run.
#[test]
fn since_from_a_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (window, window_tally) in from_a::<SinceBetween, SinceFrom>("SINCE") {
        eprintln!("{window}: {window_tally:?}");
        tally.add(window_tally);
    }
    let Taken { extended, parked, .. } = tally.taken;
    assert!(extended > 50_000 && parked > 300_000, "{tally:?}");
}

/// UNTIL from a above 0: as SINCE, with the start of the alpha stretch
/// before the beta, and the betas whose window lies below timestamp 0 drop.
#[test]
fn until_from_a_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (window, window_tally) in from_a::<UntilBetween, UntilFrom>("UNTIL") {
        eprintln!("{window}: {window_tally:?}");
        tally.add(window_tally);
    }
    let Taken { extended, parked, dropped, .. } = tally.taken;
    assert!(extended > 40_000 && parked > 200_000 && dropped > 200, "{tally:?}");
}

/// A late timestamp extends a run of UNTIL [a,b] up to the run above it, and
/// the two become one run: the random script of seed 770 under the store,
/// UNTIL [1,1], reduced. The betas at 8 and 9 (timestamps 20 and 21) emitted
/// 6 and 8 for subscriber 1 before time point 7 had its timestamp; its
/// timestamp 19 puts position 7 in the window of the beta at 8 alone, whose
/// outputs [6, 7] then touch the outputs [8, 8] of the beta at 9. Nothing is
/// settled before its timestamp arrives. On the per-point path, with the
/// ranges whole and through the counted driver, that step emits position 7
/// once and leaves one run with outputs [6, 8].
#[test]
fn until_a_b_late_timestamp_merges_the_run_it_extends_with_the_run_above() {
    use Op::{Alpha, Data, Name};
    let script = [
        Name(0, 0, 1),
        Name(1, 1, 8),
        Alpha(vec![Multiple(6, 8)]),
        Name(4, 4, 10),
        Data(1, vec![Multiple(8, 9)]),
        Name(3, 3, 9),
        Name(2, 2, 8),
        Name(5, 5, 17),
        Name(6, 6, 19),
        Name(9, 9, 21),
        Name(8, 8, 20),
        Name(7, 7, 19),
    ];
    let (lookup, interval) = (TimestampLookup::Given, bounded(1, 1));
    assert_eq!(compare::<UntilBetween>("UNTIL", lookup, interval, &script).emitted, 3);
    let once_each = |positions: &[usize]| BTreeMap::from([(1, positions.iter().map(|&p| (p, 1)).collect())]);
    let merged = FutureSatA { prev_tp: 8, current_tp: 9, seq: 6, lowest_out: 6, highest_out: 8 };
    for path in [Path::PerPoint, Path::Ranges, Path::Counted] {
        let mut instance: Instance<UntilBetween> = Instance::new(lookup, interval, path);
        let emitted: Vec<_> = script.iter().map(|op| by_subscriber(&instance.step(op))).collect();
        assert!(emitted[..10].iter().all(BTreeMap::is_empty), "{path:?}: {emitted:?}");
        assert_eq!(emitted[10..], [once_each(&[6, 8]), once_each(&[7])], "{path:?}");
        let runs = &instance.subject.subscribers[&valuation(1)].satisfactions;
        assert_eq!(format!("{runs:?}"), format!("{:?}", [merged]), "{path:?}");
    }
}

// --------------- SINCE and UNTIL from a above 0, one member at a time

/// The time path of SINCE and UNTIL with a window from a above 0 as the
/// operator took it before its walks over the parked betas answered an alike
/// run of members at a time: a time message releases the parked betas one
/// member at a time (`Parked::release` with `one_by_one` answers of the
/// operator's `unpark_answer`) and inserts each placed record on its own
/// (`insert_run`), and the SINCE clean-up and UNTIL's due visit drop, and
/// convert, the parked betas one member at a time; the rest of the clean-up
/// and of the visit is the operator's, which then finds no parked member
/// left to drop or convert. It mirrors the operator's paths on purpose, the
/// glue around the walks and the answer for one member alike, and must be
/// kept in step with them.
trait PerMemberTimePath: Subject {
    /// The time points a time message makes relevant
    /// (`since_message_selector`, `until_message_selector`).
    fn relevant(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>>;
    /// The time points of `lo..=hi` that the sweep runs `time` at
    /// (`time_anchors`).
    fn anchors(&self, lo: usize, hi: usize) -> Vec<usize>;
    /// `insert_time` at `tp`, with the parked betas taken one member at a
    /// time.
    fn time(&mut self, obs: &mut ObservationSequence, relevant: &Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    /// The walks over the parked betas of the clean-up below `frontier`, one
    /// member at a time.
    fn walks(&mut self, frontier: usize, obs: &mut ObservationSequence);
    /// The parked members, by subscriber (`members_by_subscriber`).
    fn parked_members(&self) -> BTreeMap<Valuation, Vec<(usize, usize)>>;
    /// The verdicts kept for the end-of-stream flush, which count as
    /// emitted.
    fn held(&self) -> Emitted {
        Vec::new()
    }
}

/// The parked members of each subscriber that holds some, each with the
/// end of its alpha stretch.
fn members_by_subscriber<S>(
    subscribers: &FastMap<Valuation, S>,
    parked: impl Fn(&S) -> &Parked<StretchBound>,
) -> BTreeMap<Valuation, Vec<(usize, usize)>> {
    subscribers
        .iter()
        .map(|(v, s)| (v.clone(), parked(s).members().map(|(tp, bound)| (tp, bound.at(tp))).collect::<Vec<_>>()))
        .filter(|(_, members)| !members.is_empty())
        .collect()
}

/// The sweep of the time message `m` as the operator runs it
/// (`insert_time_message`), on the path one member at a time: `time` at each
/// anchor, the passes repeated while a message for a range emits.
fn per_member_message<S: PerMemberTimePath>(key: &mut S, m: &TimeMessage, obs: &mut ObservationSequence) -> Emitted {
    let Some(relevant) = key.relevant(m, obs) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    loop {
        let mut emitted = false;
        for tp in key.anchors(m.lo, m.hi) {
            let pass = key.time(obs, &relevant, tp);
            emitted |= pass.iter().any(|(_, ranges)| ranges.iter().any(|r| !r.is_empty()));
            out.extend(pass);
        }
        if m.lo == m.hi || !emitted {
            return by_valuation(out);
        }
    }
}

/// How many parked members `members` holds.
fn parked_count(members: &BTreeMap<Valuation, Vec<(usize, usize)>>) -> usize {
    members.values().map(Vec::len).sum()
}

/// One step of a script on the path one member at a time: the betas and
/// alphas as on the per-point path, the time messages through
/// `per_member_message`, and the clean-up after `walks`; with how many
/// parked members the walks took off the lists.
fn per_member_step<S: PerMemberTimePath>(instance: &mut Instance<S>, op: &Op) -> (Emitted, usize) {
    match op {
        Op::Name(lo, hi, ts) => {
            let m = TimeMessage { lo: *lo, hi: *hi, ts: *ts };
            instance.name(&m);
            (per_member_message(&mut instance.subject, &m, &mut instance.obs), 0)
        }
        Op::Clean(frontier) => {
            let before = parked_count(&instance.subject.parked_members());
            instance.subject.walks(*frontier, &mut instance.obs);
            let walked = instance.subject.parked_members();
            let out = instance.step(op);
            assert_eq!(instance.subject.parked_members(), walked, "the clean-up after the walks one member at a time at {frontier}");
            (out, before - parked_count(&walked))
        }
        _ => (instance.step(op), 0),
    }
}

/// What the path one member at a time did on its scripts: the positions it
/// emitted, the verdicts it held for the flush at the end of a script, and
/// the parked members the walks of its clean-ups took off the lists.
#[derive(Debug, Default)]
struct PerMember {
    emitted: usize,
    held: usize,
    walked: usize,
}

impl PerMember {
    fn add(&mut self, other: PerMember) {
        self.emitted += other.emitted;
        self.held += other.held;
        self.walked += other.walked;
    }
}

/// Runs `script` with the ranges whole and on the path one member at a time
/// ([`PerMemberTimePath`]), and compares after every step the positions each
/// emitted, by subscriber, the members each keeps parked and the verdicts
/// each holds for the flush.
fn compare_per_member<S: PerMemberTimePath>(name: &str, lookup: TimestampLookup, interval: TimeInterval, script: &[Op]) -> PerMember {
    let mut per_member: Instance<S> = Instance::new(lookup, interval, Path::PerPoint);
    let mut ranged: Instance<S> = Instance::new(lookup, interval, Path::Ranges);
    let count = |m: &BTreeMap<u8, BTreeMap<usize, usize>>| m.values().flat_map(|m| m.values()).sum::<usize>();
    let mut tally = PerMember::default();
    for (step, op) in script.iter().enumerate() {
        let (out, walked) = per_member_step(&mut per_member, op);
        let want = by_subscriber(&out);
        let ctx = || format!("{name} {interval:?} under {lookup:?}, step {step} of {script:?}");
        assert_eq!(by_subscriber(&ranged.step(op)), want, "emitted against one member at a time: {}", ctx());
        assert_eq!(ranged.subject.parked_members(), per_member.subject.parked_members(), "parked against one member at a time: {}", ctx());
        assert_eq!(
            by_subscriber(&ranged.subject.held()),
            by_subscriber(&per_member.subject.held()),
            "held for the flush against one member at a time: {}",
            ctx()
        );
        tally.emitted += count(&want);
        tally.walked += walked;
    }
    tally.held = count(&by_subscriber(&per_member.subject.held()));
    tally
}

/// `script` with its time messages split by a clean-up at `k`: the messages
/// before it name the time points below k, those after it the rest, and a
/// record after it keeps its time points at or above k.
fn cleaned_between(script: &[Op], k: usize) -> Vec<Op> {
    let mut out = Vec::new();
    let mut cleaned = false;
    for op in script {
        match op {
            Op::Name(lo, hi, ts) if !cleaned && *hi >= k => {
                if *lo < k {
                    out.push(Op::Name(*lo, k - 1, *ts));
                }
                out.push(Op::Clean(k));
                out.push(Op::Name(k.max(*lo), *hi, *ts + k.saturating_sub(*lo)));
                cleaned = true;
            }
            Op::Data(subscriber, ranges) if cleaned => out.push(Op::Data(*subscriber, at_or_above(ranges, k))),
            _ => out.push(op.clone()),
        }
    }
    out
}

/// The scripts the path one member at a time runs: those of `repeated_betas`
/// after `prior`, and each again with a clean-up after its last step, at the
/// last time point the messages name and just above it, below which every
/// time point has its timestamp; and the same betas after an alpha run that
/// ends inside them (on 0 to 4), whose time messages a clean-up just above
/// that end splits, with a clean-up just above the last time point after the
/// last step. The clean-ups after the last step drop the parked betas of
/// SINCE that no alpha stretch places any more, and resolve UNTIL's; behind
/// the split, the betas just above the end of the alpha run get their
/// timestamps after the frontier passed the end, and as UNTIL's due visit
/// keeps the alphas their stretches start at, their timestamps place them.
fn per_member_scripts(intervals: &[TimeInterval], prior: &[Op]) -> Vec<(TimeInterval, TimestampLookup, Vec<Op>)> {
    let mut scripts = repeated_scripts(intervals, prior);
    let cleaned_after: Vec<_> = scripts
        .iter()
        .flat_map(|(interval, lookup, script)| {
            [9, 10].map(|frontier| (*interval, *lookup, script.iter().cloned().chain([Op::Clean(frontier)]).collect()))
        })
        .collect();
    let split = repeated_scripts(intervals, &[Op::Alpha(vec![Multiple(0, 4)])]).into_iter().map(|(interval, lookup, script)| {
        let mut script = cleaned_between(&script, 5);
        script.push(Op::Clean(10));
        (interval, lookup, script)
    });
    scripts.extend(cleaned_after);
    scripts.extend(split);
    scripts
}

/// `repeated_betas`, whose scripts also run on the path one member at a time
/// (`compare_per_member`) with clean-ups between and after the time messages
/// (`per_member_scripts`); with what that path did.
fn repeated_betas_per_member<S: PerMemberTimePath>(name: &str, intervals: &[TimeInterval], prior: &[Op]) -> (Tally, PerMember) {
    let mut per_member = PerMember::default();
    for (interval, lookup, script) in per_member_scripts(intervals, prior) {
        per_member.add(compare_per_member::<S>(name, lookup, interval, &script));
    }
    (repeated_betas::<S>(name, intervals, prior), per_member)
}

/// A one-member answer of the operator's `unpark_answer`, with the record a
/// placed member goes in with.
fn with_record<R>(answer: Probe<()>, record: impl FnOnce() -> Option<R>) -> Probe<R> {
    match answer {
        Probe::Placed(()) => Probe::Placed(record().expect("a placed beta's record fits its window")),
        Probe::Waiting => Probe::Waiting,
        Probe::Dead => Probe::Dead,
    }
}

/// What tells SINCE [a,b] and [a,*) apart on the time path
/// (`update_time_sats` and `unpark_sats` of `variant_a_b` and
/// `variant_a_inf`).
#[derive(Clone, Copy)]
struct SinceVariant {
    band: Band,
    /// Whether the band selects the parked betas by the alpha stretch after
    /// the time point ([a,*)) or by the relevant time points ([a,b]).
    parked_by_stretch: bool,
    time_update: fn(&mut PastSatsA, TimeInterval, &mut ObservationSequence, usize) -> Option<(usize, usize)>,
    record: fn(usize, usize, TimeInterval, &mut ObservationSequence) -> Option<PastSatA>,
    /// Whether the alpha stretch `[lower, upper]` concerns the parked beta
    /// at `tp`.
    concerns: fn(usize, usize, usize) -> bool,
}

const SINCE_A_B: SinceVariant = SinceVariant {
    band: Band::SinceReachByFirst,
    parked_by_stretch: false,
    time_update: since_a_b::time_update_sats,
    record: since_a_b::unparked_record,
    // a stretch of the beta's own time point alone does not concern it
    concerns: |lower, upper, tp| !(lower >= tp && tp >= upper),
};

const SINCE_FROM_A: SinceVariant = SinceVariant {
    band: Band::SinceOpen,
    parked_by_stretch: true,
    time_update: since_a_inf::time_update_sats,
    record: since_a_inf::unparked_record,
    concerns: |_, _, _| true,
};

/// SINCE's `update_time_variant` with a window from a above 0, one member
/// at a time; the agenda ceiling of [a,b] (`seq_ceiling`) takes in the end of
/// the alpha stretch after `tp`.
#[allow(clippy::too_many_arguments)]
fn since_time(
    alphas: &PartialSequence,
    subscribers: &mut FastMap<Valuation, PastSatsA>,
    seq_ceiling: Option<&mut usize>,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
    relevant: &Range<usize>,
    tp: usize,
    w: SinceVariant,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if alphas.is_empty() {
        return Vec::new();
    }
    let stretch = alphas.get_suffix(tp);
    if let (Some(ceiling), Some(iv)) = (seq_ceiling, stretch) {
        *ceiling = (*ceiling).max(iv.flatten().1);
    }
    update_time_subscribers(
        subscribers,
        |s| s.satisfactions.is_empty() && s.parked.is_empty(),
        |sats| {
            update_time_sats_a_skeleton(
                sats,
                stretch,
                interval,
                obs,
                relevant,
                |s, relevant| select(&s.satisfactions, w.band, relevant),
                |s, relevant, stretch| select_parked(&s.parked, w.band, if w.parked_by_stretch { stretch } else { relevant }),
                |s, members, stretch, interval, obs| since_release(s, members, stretch, interval, obs, w),
                w.time_update,
                |s, pending| group_extensions::<_, rules::SinceTime>(&mut s.satisfactions, pending),
                |s, pending| fold_extend::<_, rules::SinceTime>(&mut s.satisfactions, pending).emitted,
                |s, sat, _| insert_run::<_, rules::Since>(&mut s.satisfactions, sat),
            )
        },
    )
}

/// SINCE's unpark one member at a time: the parked members that the alpha
/// stretch `stretch` places leave the list, each with its record.
fn since_release(
    sats: &mut PastSatsA,
    members: Members,
    stretch: Intervals,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
    w: SinceVariant,
) -> Vec<PastSatA> {
    let (lower, upper) = stretch.flatten();
    let placed = sats.parked.release(
        members,
        one_by_one(|tp, bound: &mut StretchBound| {
            let answer = since_unpark_answer(tp, bound, (lower, upper), (w.concerns)(lower, upper, tp), interval, obs, &w.record);
            with_record(answer, || (w.record)(tp, bound.at(tp), interval, obs))
        }),
    );
    placed.into_iter().map(|(_, sat)| sat).collect()
}

/// The positions the interval of an UNTIL beta reaches
/// (`insert_alpha_compute_sat` of the variant).
type ComputeSat = fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>;

/// UNTIL's `update_time_variant` with a window from a above 0, one member
/// at a time.
#[allow(clippy::too_many_arguments)]
fn until_time(
    alphas: &mut PartialSequence,
    subscribers: &mut FastMap<Valuation, FutureSatsA>,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
    relevant: &Range<usize>,
    tp: usize,
    band: Band,
    compute_sat: ComputeSat,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if alphas.is_empty() {
        return Vec::new();
    }
    let stretch = alphas.get_prefix(tp);
    update_time_subscribers(
        subscribers,
        |s| s.satisfactions.is_empty() && s.parked.is_empty(),
        |sats| {
            update_time_sats_a_skeleton(
                sats,
                stretch,
                interval,
                obs,
                relevant,
                |s, relevant| select(&s.satisfactions, band, relevant),
                |s, relevant, _| select_parked(&s.parked, band, relevant),
                |s, members, stretch, interval, obs| until_release(s, members, stretch, interval, obs, compute_sat),
                |s, interval, obs, index| generic_time_update_sats(s, interval, obs, index, compute_sat),
                |s, pending| group_extensions::<_, rules::Until>(&mut s.satisfactions, pending),
                |s, pending| fold_extend::<_, rules::Until>(&mut s.satisfactions, pending).emitted,
                |s, sat, _| insert_run::<_, rules::Until>(&mut s.satisfactions, sat),
            )
        },
    )
}

/// UNTIL's unpark one member at a time: the parked members that the alpha
/// stretch `stretch` places leave the list, each with its record.
fn until_release(
    sats: &mut FutureSatsA,
    members: Members,
    stretch: Intervals,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
    compute_sat: ComputeSat,
) -> Vec<FutureSatA> {
    let stretch = stretch.flatten();
    let placed = sats.parked.release(
        members,
        one_by_one(|tp, bound: &mut StretchBound| {
            let answer = until_unpark_answer(tp, bound, stretch, interval, obs, compute_sat);
            with_record(answer, || until_record(tp, bound.at(tp), interval, obs, compute_sat))
        }),
    );
    placed.into_iter().map(|(_, sat)| sat).collect()
}

/// UNTIL's resolution of the parked betas at a due visit
/// (`resolve_parked_a_generic`) under an operator that flushes, as the keys
/// under test do, one member at a time: a parked beta whose resolution window
/// `cut` settles is converted, each record inserted on its own, or goes when
/// it does not convert. Returns the verdicts of the conversions.
fn until_resolve(
    alphas: &PartialSequence,
    subscribers: &mut FastMap<Valuation, FutureSatsA>,
    interval: TimeInterval,
    obs: &mut ObservationSequence,
    cut: &SettledCut,
    compute_sat: ComputeSat,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let b = interval.get_end();
    let mut resolved = Vec::new();
    for (tuple, s) in subscribers.iter_mut() {
        let Some(every) = s.parked.within(0, usize::MAX) else {
            continue;
        };
        let before = s.parked.len();
        let converted = s.parked.release(
            every,
            one_by_one(|tp, bound: &mut StretchBound| {
                if !parked_resolution(b, alphas, bound.at(tp), tp, obs).settled_in(cut) {
                    return Probe::Waiting;
                }
                match convert_parked(alphas, interval, obs, &compute_sat, FutureSeqA { tp, seq: bound.at(tp) }) {
                    Ok(sat) => Probe::Placed(sat),
                    Err(_) => Probe::Dead,
                }
            }),
        );
        let ranges: Vec<Range<usize>> =
            converted.into_iter().flat_map(|(_, sat)| insert_run::<_, rules::Until>(&mut s.satisfactions, sat)).collect();
        if s.parked.len() != before {
            s.min_tp = s.exact_min_tp();
        }
        if !ranges.is_empty() {
            resolved.push((tuple.clone(), ranges));
        }
    }
    resolved
}

impl PerMemberTimePath for SinceBetween {
    fn relevant(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        since_message_selector(m, self.interval, obs)
    }

    fn anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        SinceFamily::time_anchors(self, lo, hi)
    }

    fn time(&mut self, obs: &mut ObservationSequence, relevant: &Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = since_time(&self.satisfactions, &mut self.subscribers, Some(&mut self.seq_ceiling), self.interval, obs, relevant, tp, SINCE_A_B);
        self.checked(out)
    }

    /// The clean-up keeps everything while the frontier has no timestamp;
    /// a parked beta below the frontier goes once its timestamp plus b lies
    /// below the frontier's.
    fn walks(&mut self, frontier: usize, obs: &mut ObservationSequence) {
        let InfinityIntervals::Literal(_, frontier_ts) = obs.interval_at(frontier) else {
            return;
        };
        let b = self.interval.get_raw_end();
        for s in self.subscribers.values_mut() {
            s.parked.drop_dead(one_by_one(|tp, _| {
                if tp >= frontier {
                    return Probe::<()>::Waiting;
                }
                match obs.interval_at_capped(tp, frontier) {
                    InfinityIntervals::Literal(_, ts) if ts + b < frontier_ts => Probe::Dead,
                    _ => Probe::Waiting,
                }
            }));
        }
    }

    fn parked_members(&self) -> BTreeMap<Valuation, Vec<(usize, usize)>> {
        members_by_subscriber(&self.subscribers, |s| &s.parked)
    }
}

impl PerMemberTimePath for SinceFrom {
    fn relevant(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        since_message_selector(m, self.interval, obs)
    }

    fn anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        SinceFamily::time_anchors(self, lo, hi)
    }

    fn time(&mut self, obs: &mut ObservationSequence, relevant: &Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let out = since_time(&self.satisfactions, &mut self.subscribers, None, self.interval, obs, relevant, tp, SINCE_FROM_A);
        self.checked(out)
    }

    /// The clean-up drops parked betas only behind a gap in the alphas, or
    /// without any alpha: those that owe no verdict (`parked_owes`).
    fn walks(&mut self, frontier: usize, obs: &mut ObservationSequence) {
        if !(self.satisfactions.is_empty() || self.satisfactions.has_gap(frontier).is_some()) {
            return;
        }
        let a = self.interval.get_start();
        for s in self.subscribers.values_mut() {
            let before = s.parked.len();
            s.parked.drop_dead(one_by_one(|tp, _| {
                if since_a_inf::parked_owes(&self.satisfactions, obs, a, tp, frontier) {
                    Probe::<()>::Waiting
                } else {
                    Probe::Dead
                }
            }));
            if s.parked.len() != before {
                s.min_tp = s.exact_min_tp();
            }
        }
    }

    fn parked_members(&self) -> BTreeMap<Valuation, Vec<(usize, usize)>> {
        members_by_subscriber(&self.subscribers, |s| &s.parked)
    }
}

impl PerMemberTimePath for UntilBetween {
    fn relevant(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        until_message_selector(m, self.interval, obs)
    }

    fn anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        UntilFamily::time_anchors(self, lo, hi)
    }

    fn time(&mut self, obs: &mut ObservationSequence, relevant: &Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let compute_sat = until_a_b::insert_alpha_compute_sat;
        let out = until_time(&mut self.satisfactions, &mut self.subscribers, self.interval, obs, relevant, tp, Band::UntilReach, compute_sat);
        self.checked(out)
    }

    /// The due visit at the cut the clean-ups run at: the resolution, then
    /// the drop of the parked betas whose own window is settled
    /// (`retain_unsettled_a`).
    fn walks(&mut self, frontier: usize, obs: &mut ObservationSequence) {
        let view = SettledView::scalar(frontier);
        let cut = view.cut(frontier);
        let compute_sat = until_a_b::insert_alpha_compute_sat;
        let resolved = until_resolve(&self.satisfactions, &mut self.subscribers, self.interval, obs, &cut, compute_sat);
        self.resolved.extend(resolved);
        let b = self.interval.get_raw_end();
        for s in self.subscribers.values_mut() {
            let before = s.parked.len();
            s.parked.drop_dead(one_by_one(|tp, _| {
                if bounded_window(obs, tp, tp, b).settled_in(&cut) {
                    Probe::<()>::Dead
                } else {
                    Probe::Waiting
                }
            }));
            if s.parked.len() != before {
                s.min_tp = s.exact_min_tp();
            }
        }
    }

    fn parked_members(&self) -> BTreeMap<Valuation, Vec<(usize, usize)>> {
        members_by_subscriber(&self.subscribers, |s| &s.parked)
    }

    fn held(&self) -> Emitted {
        by_valuation(self.resolved.clone())
    }
}

impl PerMemberTimePath for UntilFrom {
    fn relevant(&self, m: &TimeMessage, obs: &mut ObservationSequence) -> Option<Range<usize>> {
        until_message_selector(m, self.interval, obs)
    }

    fn anchors(&self, lo: usize, hi: usize) -> Vec<usize> {
        UntilFamily::time_anchors(self, lo, hi)
    }

    fn time(&mut self, obs: &mut ObservationSequence, relevant: &Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        let compute_sat = until_a_inf::insert_alpha_compute_sat;
        let out = until_time(&mut self.satisfactions, &mut self.subscribers, self.interval, obs, relevant, tp, Band::UntilOpen, compute_sat);
        self.checked(out)
    }

    /// The due visit at the cut the clean-ups run at: the resolution; a
    /// window without an end leaves the parked betas that it does not
    /// resolve.
    fn walks(&mut self, frontier: usize, obs: &mut ObservationSequence) {
        let view = SettledView::scalar(frontier);
        let compute_sat = until_a_inf::insert_alpha_compute_sat;
        let resolved = until_resolve(&self.satisfactions, &mut self.subscribers, self.interval, obs, &view.cut(frontier), compute_sat);
        self.resolved.extend(resolved);
    }

    fn parked_members(&self) -> BTreeMap<Valuation, Vec<(usize, usize)>> {
        members_by_subscriber(&self.subscribers, |s| &s.parked)
    }

    fn held(&self) -> Emitted {
        by_valuation(self.resolved.clone())
    }
}

/// The same betas twice (`repeated_betas`) after an alpha run that reaches
/// over all of them and one above it: a parked beta that arrives again is
/// parked again as a copy, and every step emits each position as often as
/// the per-point path does. The same scripts, with clean-ups between and
/// after the time messages and after an alpha run that ends inside the
/// betas (`per_member_scripts`), also run on the time path that takes the
/// parked betas one member at a time ([`PerMemberTimePath`]: each member
/// released, dropped or converted on its own, each placed record inserted on
/// its own), which after every step must have emitted the same positions,
/// keep the same members parked and hold the same verdicts for the flush.
/// Its walks take parked members off the lists of all four keys, and no key
/// holds a verdict for the flush: every timestamp arrives with a time
/// message, and behind the split the betas just above the end of the alpha
/// run get their verdicts from their timestamps. That path mirrors the
/// operator's paths on purpose and must be kept in step with them. The
/// alphas arrive before any beta, so the alpha path finds no parked beta to
/// release.
#[test]
fn repeated_betas_keep_their_copies_as_one_by_one() {
    let windows_a_b = A_B_WINDOWS.map(|(a, b)| bounded(a, b));
    let windows_from_a = FROM_A_STARTS.map(unbounded);
    let prior = [Op::Alpha(vec![Multiple(0, 9)]), Op::Alpha(vec![Multiple(11, 13)])];
    for (name, (tally, per_member)) in [
        ("SINCE [a,b]", repeated_betas_per_member::<SinceBetween>("SINCE", &windows_a_b, &prior)),
        ("SINCE [a,*)", repeated_betas_per_member::<SinceFrom>("SINCE", &windows_from_a, &prior)),
        ("UNTIL [a,b]", repeated_betas_per_member::<UntilBetween>("UNTIL", &windows_a_b, &prior)),
        ("UNTIL [a,*)", repeated_betas_per_member::<UntilFrom>("UNTIL", &windows_from_a, &prior)),
    ] {
        eprintln!("{name}, betas twice: {tally:?}, one member at a time: {per_member:?}");
        assert!(tally.emitted > 1_000 && tally.taken.extended > 100 && tally.taken.parked > 1_000, "{name}: {tally:?}");
        let PerMember { emitted, held, walked } = per_member;
        assert!(emitted > tally.emitted && walked > 100 && held == 0, "{name}: one member at a time {per_member:?}, {tally:?}");
    }
}

/// A range of a billion betas after an alpha run and a beta far above, which
/// the range does not reach, goes in in a few steps; and a billion parked
/// betas are released at once: under the identity within the trace, the
/// betas of a range above the trace, inside an alpha run, wait for their
/// timestamps and park as one run, which a clean-up keeps; the time message
/// that names them and the time points their windows reach places every one
/// whose window fits, and they go in as one run. Its positions are those the
/// per-point path emits for the same script on forty time points, scaled up.
#[test]
fn windows_from_a_take_a_billion_time_points_in_few_steps() {
    const N: usize = 1_000_000_000;
    let prior = [Op::Alpha(vec![Multiple(3, 7)]), Op::Data(0, vec![Single(2 * N)])];
    let mut cases: Vec<(String, Vec<(TimestampLookup, usize)>)> = Vec::new();
    for (a, b) in A_B_WINDOWS {
        cases.push((format!("SINCE [{a},{b}]"), steps_on_a_billion::<SinceBetween>(bounded(a, b), &prior)));
        cases.push((format!("UNTIL [{a},{b}]"), steps_on_a_billion::<UntilBetween>(bounded(a, b), &prior)));
    }
    for a in FROM_A_STARTS {
        cases.push((format!("SINCE [{a},*)"), steps_on_a_billion::<SinceFrom>(unbounded(a), &prior)));
        cases.push((format!("UNTIL [{a},*)"), steps_on_a_billion::<UntilFrom>(unbounded(a), &prior)));
    }
    for (window, steps) in cases {
        for (lookup, steps) in steps {
            assert!(steps < 20, "{window} under {lookup:?}: {steps} steps");
        }
    }
    // betas on 1..=n inside an alpha run on 0..=n + reach, a clean-up, and
    // the time message that names them and the time points their windows
    // reach, `reach` above
    let released = |n: usize, reach: usize| {
        [
            Op::Name(0, 0, 0),
            Op::Alpha(vec![Multiple(0, n + reach)]),
            Op::Data(0, vec![Multiple(1, n)]),
            Op::Clean(0),
            Op::Name(1, n + reach, 1),
        ]
    };
    let positions = |out: &Emitted| out.iter().map(|(_, r)| r.end.saturating_sub(r.start)).sum::<usize>();
    let lookup = TimestampLookup::IdentityInTrace;
    for (a, b) in A_B_WINDOWS {
        let interval = bounded(a, b);
        // SINCE places every beta, with the positions a to b above it; UNTIL
        // the betas a above 0 and more, with the positions down to 0
        let since_emitted = |n: usize| n + b - a;
        let until_emitted = |n: usize| n - a + 1;
        assert_eq!(compare::<SinceBetween>("SINCE", lookup, interval, &released(40, b)).emitted, since_emitted(40));
        assert_eq!(compare::<UntilBetween>("UNTIL", lookup, interval, &released(40, 0)).emitted, until_emitted(40));
        let mut since: Instance<SinceBetween> = Instance::new(lookup, interval, Path::Ranges);
        let mut until: Instance<UntilBetween> = Instance::new(lookup, interval, Path::Ranges);
        let (since_script, until_script) = (released(N, b), released(N, 0));
        for (since_op, until_op) in since_script[..4].iter().zip(&until_script[..4]) {
            assert!(since.step(since_op).is_empty() && until.step(until_op).is_empty(), "{since_op:?}");
        }
        assert_eq!(since.subject.subscribers[&valuation(0)].parked.len(), N);
        let since_out = since.step(&since_script[4]);
        let until_out = until.step(&until_script[4]);
        assert_eq!(positions(&since_out), since_emitted(N), "SINCE [{a},{b}]: {since_out:?}");
        assert_eq!(positions(&until_out), until_emitted(N), "UNTIL [{a},{b}]: {until_out:?}");
        let since_sats = &since.subject.subscribers[&valuation(0)];
        let until_sats = &until.subject.subscribers[&valuation(0)];
        assert!(since_sats.parked.is_empty(), "SINCE [{a},{b}]: {:?}", since_sats.parked);
        // UNTIL's betas below a stay parked
        assert_eq!(until_sats.parked.len(), a - 1, "UNTIL [{a},{b}]: {:?}", until_sats.parked);
        assert_eq!((since_sats.satisfactions.len(), until_sats.satisfactions.len()), (1, 1), "[{a},{b}]");
    }
}

// ----------------------------------------------- NOT SINCE from a above 0

subscriber_subject!(
    NotSinceBetween,
    NotSince,
    |interval| NotSinceBetween { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), interval },
    |key: &NotSinceBetween| Some(key.interval),
    |_: &NotSinceBetween| ()
);
subscriber_subject!(
    NotSinceFrom,
    NotSince,
    |interval| NotSinceFrom { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), interval },
    |key: &NotSinceFrom| Some(key.interval),
    |_: &NotSinceFrom| ()
);

/// NOT SINCE from a above 0 takes its betas one member at a time too: each
/// parks, and the activation pass places it once the alphas after it and the
/// timestamps give its window, and extends the runs. On the contract scripts,
/// with data before its timestamp and late timestamps, the per-point path,
/// the range path and the counted driver stay equal after every step, and no
/// run check fires.
#[test]
fn negated_since_from_a_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (window, window_tally) in from_a::<NotSinceBetween, NotSinceFrom>("NOT SINCE") {
        eprintln!("{window}: {window_tally:?}");
        assert!(window_tally.emitted > 0, "{window}: {window_tally:?}");
        tally.add(window_tally);
    }
    // One member at a time: no beta goes in as part of a run.
    let Taken { on_their_own, extended, parked, .. } = tally.taken;
    assert!(on_their_own > 3_000_000 && extended == 0 && parked == 0, "{tally:?}");
}

// ----------------------------------------------- NOT UNTIL from a above 0

subscriber_subject!(
    NotUntilBetween,
    NotUntil,
    |interval| NotUntilBetween { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), interval, evidence_low: 0 },
    |key: &NotUntilBetween| Some(key.interval),
    |key: &NotUntilBetween| key.evidence_low
);
subscriber_subject!(
    NotUntilFrom,
    NotUntil,
    |interval| NotUntilFrom { satisfactions: AntiPartialSequence::empty(), subscribers: FastMap::default(), interval, evidence_low: 0 },
    |key: &NotUntilFrom| Some(key.interval),
    |key: &NotUntilFrom| key.evidence_low
);

/// NOT UNTIL from a above 0 still takes its betas one member at a time. On the
/// contract scripts, with data before its timestamp and late timestamps, the
/// per-point path, the range path and the counted driver stay equal after
/// every step, and no run check fires.
#[test]
fn negated_until_from_a_range_inserts_equal_the_per_point_path() {
    let mut tally = Tally::default();
    for (window, window_tally) in from_a::<NotUntilBetween, NotUntilFrom>("NOT UNTIL") {
        eprintln!("{window}: {window_tally:?}");
        assert!(window_tally.emitted > 0, "{window}: {window_tally:?}");
        tally.add(window_tally);
    }
    // One member at a time: no beta goes in as part of a run.
    let Taken { on_their_own, extended, parked, .. } = tally.taken;
    assert!(on_their_own > 3_000_000 && extended == 0 && parked == 0, "{tally:?}");
}
