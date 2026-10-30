//! SINCE, UNTIL and their negations with a window that starts above 0: every
//! walk over a subscriber's parked list against the same walk over the
//! frozen list (`runs::legacy_parked::seqs`), on random keys.
//!
//! A key holds timestamps on the time points 0..TPS (some never known, none
//! decreasing), alphas, and one subscriber with well-formed runs and a parked
//! list of `(tp, seq)` entries ascending by time point, copies of one time
//! point with different bounds included. Live and frozen start from the same
//! key; after the walk they must emit the same, in the same order, and hold
//! the same: the parked entries in their order, the runs, `min_tp`, the
//! subscriber itself, and where the walk changes them the alphas. NOT
//! UNTIL's activation also raises a run to where the window of its last
//! beta ends under the timestamps known now, and with a window [a,*) drops
//! the parked betas and runs that can no longer emit, rules its frozen walks
//! lack: its test checks the frozen walk where the raise moves nothing and
//! states the rules beside the frozen walk everywhere
//! (`not_until_activations_equal_the_frozen_walks_reaching_up_to_their_windows`).
//!
//! The walks of SINCE and UNTIL answer an alike run of members at a time,
//! and the betas they place go into the runs a run of them at a time: their
//! keys read the time points 0..LONG, hold runs of parked members with one
//! bound, take their timestamps from the store, with stretches of equal
//! ones, or from either identity, and answer alike over long pieces
//! (`Case::random_with_runs`).

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_test_support::{open, view_of};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq, TimestampLookup};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiIntervals, AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    NegativeBetaAlphaSequenceAB as NegUntilAB, NegativeBetaAlphaSequenceAInf as NegUntilAInf,
    OverlapFreePartialSequencesFuture as NegUntilSeq,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::variant_a_inf::{parked_is_dead, sat_is_final};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{
    clean_up_neg_future_a, generic_insert_unparked, generic_unpark_sats, unparked_record,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
    BetaAlphaSequenceA as UntilA, BetaAlphaSequenceAInf as UntilAInf, OverlapFreePartialSequencesFuture as UntilSeq,
};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
    NegativeBetaAlphaSequenceAB as NegSinceAB, NegativeBetaAlphaSequenceAInf as NegSinceAInf,
    OverlapFreePartialSequencesPast as NegSinceSeq,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
    BetaAlphaSequenceA as SinceA, BetaAlphaSequenceAInf as SinceAInf,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::{variant_a_b as since_a_b, variant_a_inf as since_a_inf};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::select_parked;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA, PastSatA, PastSeqA};
use crate::operators::data_structures::runs::fold::insert_run;
use crate::operators::data_structures::runs::legacy_parked::seqs::{self as frozen, Key};
use crate::operators::data_structures::runs::parked::{Parked, ParkedRun, StretchBound};
use crate::operators::data_structures::runs::range_insert::emitted_multiset;
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::data_structures::runs::rules::{Since, Until};
use crate::operators::future_temporal::until_due::{
    bounded_window, bounded_window_reads, parked_resolution, retain_unsettled_a, until_item_window,
};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::progress::settled::{SettledCut, SettledView};
use crate::progress::time_message::TimeMessage;
use crate::timeunits::{TimeInterval, TS};
use crate::types::{Intervals, TransmissionRange, Valuation};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

/// The time points a key reads.
const TPS: usize = 9;
/// The time points a key of the walks that answer alike runs reads.
const LONG: usize = 24;
/// Random keys per test.
const SEEDS: u64 = 100_000;

struct Lcg(u64);

impl Lcg {
    fn new(seed: u64) -> Lcg {
        Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

/// Which way the alpha stretch of a parked beta lies from it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    /// SINCE: the end of the alphas after the beta.
    Past,
    /// UNTIL: the start of the alphas before it.
    Future,
}

/// A random key, before it is built live or frozen.
struct Case {
    /// The time points the key reads: 0..n.
    n: usize,
    ts: Vec<Option<usize>>,
    /// How the key looks timestamps up: from `ts` in the store, or by the
    /// identities, after the time messages `named` and a clean-up below
    /// `cleaned`.
    lookup: TimestampLookup,
    named: Vec<(usize, usize)>,
    cleaned: usize,
    alphas: Vec<(usize, usize)>,
    parked: Vec<(usize, usize)>,
    /// A run's fields: past `(prev_tp, current_tp, lowest_out, seq,
    /// highest_out)`, future `(prev_tp, current_tp, seq, lowest_out,
    /// highest_out)`.
    runs: Vec<[usize; 5]>,
    a: usize,
    b: usize,
    /// The live stretches below the open tail at `tail`.
    live: Vec<(usize, usize)>,
    tail: usize,
}

impl Case {
    fn random(rng: &mut Lcg, side: Side) -> Case {
        Case::random_on(rng, side, TPS)
    }

    /// A random key on the time points 0..n.
    fn random_on(rng: &mut Lcg, side: Side, n: usize) -> Case {
        let mut ts = Vec::with_capacity(n);
        let mut t = rng.below(3);
        for _ in 0..n {
            ts.push((rng.below(4) > 0).then_some(t));
            t += rng.below(3);
        }
        let mut alphas = Vec::new();
        for _ in 0..rng.below(4) {
            let lo = rng.below(n);
            alphas.push((lo, (lo + rng.below(4)).min(n - 1)));
        }
        let mut runs = Vec::new();
        let mut next = rng.below(3);
        for _ in 0..rng.below(3) {
            let run = match side {
                Side::Past => {
                    let prev = next;
                    let cur = prev + rng.below(2);
                    let low = prev + rng.below(2);
                    let high = cur.max(low) + rng.below(2);
                    let seq = high + rng.below(2);
                    next = high + 2 + rng.below(2);
                    [prev, cur, low, seq, high]
                }
                Side::Future => {
                    let seq = next;
                    let low = seq + rng.below(2);
                    let prev = low + rng.below(2);
                    let cur = prev + rng.below(2);
                    let high = low + rng.below(cur - low + 1);
                    next = cur + 2 + rng.below(2);
                    [prev, cur, seq, low, high]
                }
            };
            runs.push(run);
        }
        // the betas of a run have their timestamps, and a beta is parked only
        // at a time point that no run holds as a beta
        for r in &runs {
            for tp in r[0]..=r[1].min(n - 1) {
                if ts[tp].is_none() {
                    ts[tp] = Some(ts[..tp].iter().rev().find_map(|t| *t).unwrap_or(0));
                }
            }
        }
        let free: Vec<usize> = (0..n).filter(|tp| !runs.iter().any(|r| r[0] <= *tp && *tp <= r[1])).collect();
        let mut parked: Vec<(usize, usize)> = (0..rng.below(7))
            .map(|_| {
                let tp = free[rng.below(free.len())];
                let seq = match side {
                    Side::Past => tp.saturating_sub(rng.below(2)) + rng.below(4),
                    Side::Future => (tp + rng.below(2)).saturating_sub(rng.below(4)),
                };
                (tp, seq)
            })
            .collect();
        // ascending by time point; copies keep their random order
        parked.sort_by_key(|(tp, _)| *tp);
        let a = 1 + rng.below(2);
        let b = a + rng.below(4);
        let tail = rng.below(n + 2);
        let live = match rng.below(3) {
            0 if tail > 1 => {
                let p = rng.below(tail - 1);
                vec![(p, p + rng.below(2).min(tail - 2 - p))]
            }
            _ => vec![],
        };
        Case { n, ts, lookup: TimestampLookup::Given, named: Vec::new(), cleaned: 0, alphas, parked, runs, a, b, live, tail }
    }

    /// A random key (`random_on`) on 0..LONG whose parked list also holds a
    /// run of up to twelve members on consecutive free time points with one
    /// bound, the time point of each member or one for all, under `lookup`:
    /// under the store, now and then with equal timestamps over a stretch;
    /// under the identities, after a few time messages and a clean-up.
    fn random_with_runs(rng: &mut Lcg, side: Side, lookup: TimestampLookup) -> Case {
        let n = LONG;
        let mut case = Case::random_on(rng, side, n);
        let held = |tp: usize| case.runs.iter().any(|r| r[0] <= tp && tp <= r[1]);
        let lo = rng.below(n);
        if !held(lo) {
            let hi = (lo..(lo + 12).min(n)).take_while(|tp| !held(*tp)).last().unwrap_or(lo);
            let shared = (rng.below(2) == 0).then(|| rng.below(n + 2));
            case.parked.extend((lo..=hi).map(|tp| (tp, shared.unwrap_or(tp))));
            case.parked.sort_by_key(|(tp, _)| *tp);
        }
        case.lookup = lookup;
        if lookup == TimestampLookup::Given {
            if rng.below(2) == 0 {
                // the timestamp of the last time point known up to `lo`, kept
                // up to `hi`: the timestamps still do not decrease
                let lo = rng.below(n);
                let hi = (lo + rng.below(12)).min(n - 1);
                let ts = case.ts[..=lo].iter().rev().find_map(|t| *t).unwrap_or(0);
                case.ts[lo..=hi].iter_mut().for_each(|t| *t = Some(ts));
            }
        } else {
            for _ in 0..rng.below(4) {
                let lo = rng.below(n);
                case.named.push((lo, (lo + rng.below(12)).min(n - 1)));
            }
            case.cleaned = rng.below(4);
            // the betas of a run have their timestamps
            if let (Some(first), Some(last)) = (case.runs.first(), case.runs.last()) {
                case.named.push((first[0], last[1].min(n - 1)));
                case.cleaned = case.cleaned.min(first[0]);
            }
        }
        case
    }

    fn obs(&self) -> ObservationSequence {
        if self.lookup != TimestampLookup::Given {
            let mut obs = ObservationSequence::new(self.lookup);
            for &(lo, hi) in &self.named {
                obs.name(&TimeMessage { lo, hi, ts: lo });
            }
            if self.cleaned > 0 {
                obs.clean_up_tp(self.cleaned - 1);
            }
            return obs;
        }
        let mut obs = ObservationSequence::init();
        for (tp, ts) in self.ts.iter().enumerate() {
            if let Some(ts) = ts {
                obs.insert(tp, *ts);
            }
        }
        obs
    }

    fn bounded(&self) -> TimeInterval {
        TimeInterval::new(self.a, TS::new(self.b))
    }

    fn unbounded(&self) -> TimeInterval {
        TimeInterval::new(self.a, TS::INFINITY)
    }

    /// The alpha runs of SINCE and UNTIL.
    fn alpha_runs(&self) -> PartialSequence {
        let mut alphas = PartialSequence::empty();
        for &(lo, hi) in &self.alphas {
            alphas.range_insert(if lo == hi { TransmissionRange::Single(lo) } else { TransmissionRange::Multiple(lo, hi) });
        }
        alphas
    }

    /// The alpha time points of NOT SINCE and NOT UNTIL.
    fn alpha_points(&self) -> AntiPartialSequence {
        let mut alphas = AntiPartialSequence::empty();
        for &(lo, hi) in &self.alphas {
            (lo..=hi).for_each(|tp| alphas.insert(tp));
        }
        alphas
    }

    fn view(&self) -> SettledView {
        let mut live = self.live.clone();
        live.push(open(self.tail));
        view_of(&live)
    }

    fn min_tp(&self) -> Option<usize> {
        self.runs.first().map(|r| r[0]).into_iter().chain(self.parked.first().map(|p| p.0)).min()
    }

    fn max_tp(&self) -> Option<usize> {
        self.runs.last().map(|r| r[1]).into_iter().chain(self.parked.last().map(|p| p.0)).max()
    }

    fn live_parked(&self) -> Parked<StretchBound> {
        Parked::from_members(self.parked.iter().map(|&(tp, seq)| (tp, StretchBound::At(seq))))
    }

    fn past(&self) -> (PastSatsA, frozen::PastSatsA) {
        let runs: Vec<PastSatA> = self
            .runs
            .iter()
            .map(|r| PastSatA { prev_tp: r[0], current_tp: r[1], lowest_out: r[2], seq: r[3], highest_out: r[4] })
            .collect();
        let live = PastSatsA { satisfactions: runs.clone(), parked: self.live_parked(), min_tp: self.min_tp(), max_tp: self.max_tp() };
        let parked = self.parked.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();
        (live, frozen::PastSatsA { satisfactions: runs, parked, min_tp: self.min_tp(), max_tp: self.max_tp() })
    }

    fn future(&self) -> (FutureSatsA, frozen::FutureSatsA) {
        let runs: Vec<FutureSatA> = self
            .runs
            .iter()
            .map(|r| FutureSatA { prev_tp: r[0], current_tp: r[1], seq: r[2], lowest_out: r[3], highest_out: r[4] })
            .collect();
        let live = FutureSatsA { satisfactions: runs.clone(), parked: self.live_parked(), min_tp: self.min_tp(), max_tp: self.max_tp() };
        let parked = self.parked.iter().map(|&(tp, seq)| FutureSeqA { tp, seq }).collect();
        (live, frozen::FutureSatsA { satisfactions: runs, parked, min_tp: self.min_tp(), max_tp: self.max_tp() })
    }

    /// A random interval of time points, as the alpha and time paths pass
    /// them.
    fn interval(rng: &mut Lcg, n: usize) -> Intervals {
        let lo = rng.below(n + 1);
        let hi = lo + rng.below(4);
        if lo == hi {
            Intervals::Literal(lo)
        } else {
            Intervals::Interval(lo, hi)
        }
    }
}

fn subscriber() -> Valuation {
    vec![Int(7)]
}

fn one<S>(s: S) -> HashMap<Valuation, S> {
    let mut map = HashMap::default();
    map.insert(subscriber(), s);
    map
}

/// What a subscriber holds, live: its parked entries in list order, its runs
/// and its bounds.
type Held = (Vec<(usize, usize)>, Vec<[usize; 5]>, Option<usize>, Option<usize>);

fn past_held(s: &PastSatsA) -> Held {
    (
        s.parked.members().map(|(tp, bound)| (tp, bound.at(tp))).collect(),
        s.satisfactions.iter().map(past_run).collect(),
        s.min_tp,
        s.max_tp,
    )
}

fn frozen_past_held(s: &frozen::PastSatsA) -> Held {
    (s.parked.iter().map(|p| (p.tp, p.seq)).collect(), s.satisfactions.iter().map(past_run).collect(), s.min_tp, s.max_tp)
}

fn future_held(s: &FutureSatsA) -> Held {
    (
        s.parked.members().map(|(tp, bound)| (tp, bound.at(tp))).collect(),
        s.satisfactions.iter().map(future_run).collect(),
        s.min_tp,
        s.max_tp,
    )
}

fn frozen_future_held(s: &frozen::FutureSatsA) -> Held {
    (s.parked.iter().map(|p| (p.tp, p.seq)).collect(), s.satisfactions.iter().map(future_run).collect(), s.min_tp, s.max_tp)
}

fn past_run(r: &PastSatA) -> [usize; 5] {
    [r.prev_tp, r.current_tp, r.lowest_out, r.seq, r.highest_out]
}

fn future_run(r: &FutureSatA) -> [usize; 5] {
    [r.prev_tp, r.current_tp, r.seq, r.lowest_out, r.highest_out]
}

/// What a walk emitted for each valuation: the positions, each with how often
/// it was emitted.
fn emitted_by_valuation(out: &[(Valuation, Vec<Range<usize>>)]) -> Vec<(Valuation, std::collections::BTreeMap<usize, usize>)> {
    out.iter().map(|(valuation, ranges)| (valuation.clone(), emitted_multiset(ranges))).collect()
}

/// The subscriber's holdings, or `None` when the key dropped it.
fn held<S, T>(subs: &HashMap<Valuation, S>, of: impl Fn(&S) -> T) -> Option<T> {
    subs.get(&subscriber()).map(of)
}

/// Counts how often the walks moved parked entries, so that a test that
/// never places, keeps or drops anything fails.
#[derive(Default, Debug)]
struct Tally {
    keys: usize,
    with_copies: usize,
    placed: usize,
    rewritten: usize,
    dropped: usize,
}

impl Tally {
    fn count(&mut self, case: &Case, before: &[(usize, usize)], after: &[(usize, usize)], placed: usize) {
        self.keys += 1;
        self.with_copies += case.parked.windows(2).any(|w| w[0].0 == w[1].0) as usize;
        self.placed += placed;
        let left = before.len() - after.len();
        self.dropped += left.saturating_sub(placed);
        self.rewritten += after.iter().filter(|e| !before.contains(e)).count();
    }

    fn assert_moved(&self, rewrites: bool) {
        eprintln!("{self:?}");
        assert!(self.with_copies > SEEDS as usize / 10, "{self:?}");
        assert!(self.placed + self.dropped > 0, "{self:?}");
        assert!(!rewrites || self.rewritten > 0, "{self:?}");
    }
}

/// The lookups the keys of the walks that answer alike runs take turns in.
const LOOKUPS: [TimestampLookup; 3] = [TimestampLookup::Given, TimestampLookup::Identity, TimestampLookup::IdentityInTrace];

/// The lookup of a random key: each in turn.
fn lookup_of(seed: u64) -> TimestampLookup {
    LOOKUPS[(seed % 3) as usize]
}

/// The members an unpark walks: those the band selects for `selection`, as
/// the alpha and time paths select them, or `every` member, which the band
/// never selects at once but whose answers the walk must give alike as well.
fn selected(parked: &Parked<StretchBound>, band: Band, selection: Intervals, every: bool) -> Option<Members> {
    if every {
        parked.within(0, usize::MAX)
    } else {
        select_parked(parked, band, selection)
    }
}

/// The same members of the frozen list, as an index range.
fn frozen_selected<E: crate::operators::data_structures::runs::record::BetaRecord>(
    parked: &[E],
    band: Band,
    selection: Intervals,
    every: bool,
) -> Option<Range<usize>> {
    if every {
        (!parked.is_empty()).then(|| 0..parked.len())
    } else {
        frozen::select(parked, band, selection)
    }
}

/// The members of placed runs, in list order, each with its bound.
fn placed_members(placed: &[ParkedRun<StretchBound>]) -> Vec<(usize, usize)> {
    placed.iter().flat_map(|run| (run.betas.lo..=run.betas.hi).map(move |tp| (tp, run.bound.at(tp)))).collect()
}

/// The SINCE unparks of the alpha and time paths, [a,b] and [a,*), and the
/// insert of the betas they place, against the frozen unparks with each
/// record inserted on its own: the band over the parked runs selects the
/// entries the band over the frozen list selects; the unpark, an alike run of
/// members at a time, raises the same bounds, places the same betas in the
/// same order, with the same records, and keeps the same entries in the same
/// order; the placed betas, a run of them at a time, leave the runs the
/// frozen records leave and emit every position as often.
#[test]
fn since_unparks_equal_the_frozen_unparks() {
    type Unpark = fn(&mut PastSatsA, Members, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<ParkedRun<StretchBound>>;
    type Insert = fn(&mut PastSatsA, ParkedRun<StretchBound>, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>;
    type Record = fn(usize, usize, TimeInterval, &mut ObservationSequence) -> Option<PastSatA>;
    type FrozenUnpark = fn(&mut frozen::PastSatsA, Range<usize>, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<PastSatA>;
    let variants: [(Band, Unpark, Insert, Record, FrozenUnpark, bool); 2] = [
        (Band::SinceReachByFirst, since_a_b::unpark_sats, since_a_b::insert_unparked, since_a_b::unparked_record, frozen::since::unpark_sats, true),
        (Band::SinceOpen, since_a_inf::unpark_sats, since_a_inf::insert_unparked, since_a_inf::unparked_record, frozen::since_inf::unpark_sats, false),
    ];
    for (band, unpark, insert, record, frozen_unpark, bounded) in variants {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random_with_runs(&mut rng, Side::Past, lookup_of(seed));
            let interval = if bounded { case.bounded() } else { case.unbounded() };
            let (selection, new_interval) = (Case::interval(&mut rng, case.n), Case::interval(&mut rng, case.n));
            let (mut live, mut old) = case.past();
            let before = frozen_past_held(&old).0;
            let mut obs = case.obs();
            let every = rng.below(3) == 0;
            let placed = match selected(&live.parked, band, selection, every) {
                Some(members) => unpark(&mut live, members, new_interval, interval, &mut obs),
                None => vec![],
            };
            let got_records: Vec<[usize; 5]> = placed_members(&placed)
                .into_iter()
                .map(|(tp, seq)| past_run(&record(tp, seq, interval, &mut obs).expect("a placed beta's record")))
                .collect();
            let got: Vec<Range<usize>> = placed.into_iter().flat_map(|run| insert(&mut live, run, interval, &mut obs)).collect();
            let mut frozen_obs = case.obs();
            let want_records = match frozen_selected(&old.parked, band, selection, every) {
                Some(span) => frozen_unpark(&mut old, span, new_interval, interval, &mut frozen_obs),
                None => vec![],
            };
            let placed = want_records.len();
            let want: Vec<Range<usize>> =
                want_records.iter().flat_map(|sat| insert_run::<_, Since>(&mut old.satisfactions, sat.clone())).collect();
            let ctx = format!("seed {seed} {:?} {band:?} {selection:?} {new_interval:?} {:?} {:?} {:?}", case.lookup, case.parked, case.ts, case.named);
            assert_eq!(got_records, want_records.iter().map(past_run).collect::<Vec<_>>(), "records: {ctx}");
            assert_eq!(emitted_multiset(&got), emitted_multiset(&want), "emitted: {ctx}");
            assert_eq!(past_held(&live), frozen_past_held(&old), "{ctx}");
            tally.count(&case, &before, &frozen_past_held(&old).0, placed);
        }
        tally.assert_moved(true);
    }
}

/// The SINCE clean-ups, [a,b] and [a,*), at every frontier: the live ones
/// drop an alike run of parked members at a time.
#[test]
fn since_clean_ups_equal_the_frozen_clean_ups() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random_with_runs(&mut rng, Side::Past, lookup_of(seed));
            let frontier = rng.below(case.n + 2);
            let (live, old) = case.past();
            let before = frozen_past_held(&old).0;
            let mut old = Key { satisfactions: case.alpha_runs(), subscribers: one(old), interval: case.bounded() };
            let (got, want, live) = if bounded {
                let mut live = SinceA { satisfactions: case.alpha_runs(), subscribers: one(live), interval: case.bounded(), seq_ceiling: 0 };
                let got = since_a_b::clean_up(&mut live, frontier, &mut case.obs());
                let want = frozen::since::clean_up(&mut old, frontier, &mut case.obs());
                (got, want, (live.satisfactions, live.subscribers))
            } else {
                old.interval = case.unbounded();
                let mut live = SinceAInf { satisfactions: case.alpha_runs(), subscribers: one(live), interval: case.unbounded() };
                let got = since_a_inf::clean_up(&mut live, frontier, &mut case.obs());
                let want = frozen::since_inf::clean_up(&mut old, frontier, &mut case.obs());
                (got, want, (live.satisfactions, live.subscribers))
            };
            let ctx = format!("seed {seed} bounded {bounded} frontier {frontier} {:?} {:?}", case.parked, case.ts);
            assert_eq!(got, want, "{ctx}");
            assert_eq!(held(&live.1, past_held), held(&old.subscribers, frozen_past_held), "{ctx}");
            assert_eq!(live.0, old.satisfactions, "{ctx}");
            let after = held(&old.subscribers, frozen_past_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, 0);
        }
        tally.assert_moved(false);
    }
}

/// The NOT SINCE activation, [a,b] and [a,*): the parked betas the alphas
/// place leave the list below the scan end and go in ascending, under every
/// settled cut. [a,*) first drops the parked betas an earlier one dominates,
/// a rule the frozen walk lacks: the frozen walk runs after the same drop
/// (`drop_dominated`).
#[test]
fn not_since_activations_equal_the_frozen_walk() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        let mut dominated = 0;
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Past);
            let view = case.view();
            let cut = view.cut(case.n + 2);
            let (live, old) = case.past();
            let before = frozen_past_held(&old).0;
            let mut old = Key { satisfactions: case.alpha_points(), subscribers: one(old), interval: case.bounded() };
            let (got, want, live) = if bounded {
                let mut live = NegSinceAB { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.bounded() };
                let got = NegSinceSeq::compute_sats(&mut live, &cut, &mut case.obs());
                let want = frozen::neg_since::compute_beta_neg_a(
                    &mut old.subscribers,
                    &mut old.satisfactions,
                    old.interval,
                    &cut,
                    &mut case.obs(),
                    frozen::neg_since::compute_sats,
                );
                (got, want, live.subscribers)
            } else {
                old.interval = case.unbounded();
                let mut live = NegSinceAInf { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.unbounded() };
                let got = NegSinceSeq::compute_sats(&mut live, &cut, &mut case.obs());
                dominated += drop_dominated(&mut old, &cut);
                let want = frozen::neg_since::compute_beta_neg_a(
                    &mut old.subscribers,
                    &mut old.satisfactions,
                    old.interval,
                    &cut,
                    &mut case.obs(),
                    frozen::neg_since_inf::compute_sats,
                );
                (got, want, live.subscribers)
            };
            let ctx = format!("seed {seed} bounded {bounded} cut {:?} {:?} {:?}", case.live, case.tail, case.parked);
            assert_eq!(got, want, "{ctx}");
            assert_eq!(held(&live, past_held), held(&old.subscribers, frozen_past_held), "{ctx}");
            let after = held(&old.subscribers, frozen_past_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, before.len() - after.len());
        }
        tally.assert_moved(false);
        assert!(bounded || dominated > 1000, "{dominated} dominated parked betas");
    }
}

/// The rule the frozen NOT SINCE [a,*) walk lacks: before the walk, a parked
/// beta that an earlier beta of its subscriber dominates leaves (no alpha
/// from the earlier one up to it, all of it settled under `cut`; see
/// `past_neg_since::variant_a_inf`). Copies of one time point stay. How many
/// left.
fn drop_dominated(key: &mut Key<AntiPartialSequence, frozen::PastSatsA>, cut: &SettledCut) -> usize {
    let Key { satisfactions: alphas, subscribers, .. } = key;
    let reach = |j: usize| alphas.first_alpha_after(j).unwrap_or(usize::MAX).min(cut.bound_from(j + 1)) - 1;
    let mut left = 0;
    for s in subscribers.values_mut() {
        let mut earlier: Vec<usize> = s.satisfactions.iter().map(|r| r.current_tp).collect();
        let before = s.parked.len();
        s.parked.retain(|p| {
            let dominated = earlier.iter().any(|&j| j < p.tp && reach(j) >= p.tp);
            if !dominated {
                earlier.push(p.tp);
            }
            !dominated
        });
        left += before - s.parked.len();
    }
    left
}

/// The NOT SINCE clean-ups, [a,b] and [a,*), with and without a due window.
#[test]
fn not_since_clean_ups_equal_the_frozen_clean_ups() {
    for bounded in [true, false] {
        for window in [false, true] {
            let mut tally = Tally::default();
            for seed in 0..SEEDS {
                let mut rng = Lcg::new(seed);
                let case = Case::random(&mut rng, Side::Past);
                let frontier = rng.below(case.n + 2);
                let (live, old) = case.past();
                let before = frozen_past_held(&old).0;
                let mut old = Key { satisfactions: case.alpha_points(), subscribers: one(old), interval: case.bounded() };
                let (got, want, live) = if bounded {
                    let mut live = NegSinceAB { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.bounded() };
                    let got = if window {
                        NegSinceSeq::clean_up_window(&mut live, frontier, &mut case.obs())
                    } else {
                        NegSinceSeq::clean_up(&mut live, frontier, &mut case.obs())
                    };
                    let want = frozen::neg_since::clean_up_a_b(&mut old, frontier, &mut case.obs(), window);
                    (got, want, (live.satisfactions, live.subscribers))
                } else {
                    old.interval = case.unbounded();
                    let mut live = NegSinceAInf { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.unbounded() };
                    let got = if window {
                        NegSinceSeq::clean_up_window(&mut live, frontier, &mut case.obs())
                    } else {
                        NegSinceSeq::clean_up(&mut live, frontier, &mut case.obs())
                    };
                    let want = frozen::neg_since_inf::clean_up_a_inf(&mut old, frontier, &mut case.obs(), window);
                    (got, want, (live.satisfactions, live.subscribers))
                };
                let ctx = format!("seed {seed} bounded {bounded} window {window} frontier {frontier} {:?}", case.parked);
                assert_eq!(got, want, "{ctx}");
                assert_eq!(held(&live.1, past_held), held(&old.subscribers, frozen_past_held), "{ctx}");
                assert_eq!(live.0, old.satisfactions, "{ctx}");
                let after = held(&old.subscribers, frozen_past_held).map_or(vec![], |h| h.0);
                tally.count(&case, &before, &after, 0);
            }
            tally.assert_moved(false);
        }
    }
}

/// The UNTIL unparks of the alpha and time paths, [a,b] and [a,*), and the
/// insert of the betas they place, as the SINCE ones.
#[test]
fn until_unparks_equal_the_frozen_unparks() {
    type Compute = fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>;
    let variants: [(Band, Compute, bool); 2] = [
        (Band::UntilReach, frozen::until::insert_alpha_compute_sat, true),
        (Band::UntilOpen, frozen::until_inf::insert_alpha_compute_sat, false),
    ];
    for (band, compute, bounded) in variants {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
            let interval = if bounded { case.bounded() } else { case.unbounded() };
            let (selection, new_interval) = (Case::interval(&mut rng, case.n), Case::interval(&mut rng, case.n));
            let (mut live, mut old) = case.future();
            let before = frozen_future_held(&old).0;
            let mut obs = case.obs();
            let every = rng.below(3) == 0;
            let placed = match selected(&live.parked, band, selection, every) {
                Some(members) => generic_unpark_sats(&mut live, members, new_interval, interval, &mut obs, compute),
                None => vec![],
            };
            let got_records: Vec<[usize; 5]> = placed_members(&placed)
                .into_iter()
                .map(|(tp, seq)| future_run(&unparked_record(tp, seq, interval, &mut obs, compute).expect("a placed beta's record")))
                .collect();
            let got: Vec<Range<usize>> =
                placed.into_iter().flat_map(|run| generic_insert_unparked(&mut live, run, interval, &mut obs, compute)).collect();
            let mut frozen_obs = case.obs();
            let want_records = match frozen_selected(&old.parked, band, selection, every) {
                Some(span) => frozen::until::generic_unpark_sats(&mut old, span, new_interval, interval, &mut frozen_obs, compute),
                None => vec![],
            };
            let placed = want_records.len();
            let want: Vec<Range<usize>> =
                want_records.iter().flat_map(|sat| insert_run::<_, Until>(&mut old.satisfactions, sat.clone())).collect();
            let ctx = format!("seed {seed} {:?} {band:?} {selection:?} {new_interval:?} {:?} {:?} {:?}", case.lookup, case.parked, case.ts, case.named);
            assert_eq!(got_records, want_records.iter().map(future_run).collect::<Vec<_>>(), "records: {ctx}");
            assert_eq!(emitted_multiset(&got), emitted_multiset(&want), "emitted: {ctx}");
            assert_eq!(future_held(&live), frozen_future_held(&old), "{ctx}");
            tally.count(&case, &before, &frozen_future_held(&old).0, placed);
        }
        tally.assert_moved(true);
    }
}

/// The UNTIL [a,b] clean-up at every frontier, which drops an alike run of
/// parked members at a time.
#[test]
fn until_clean_up_equals_the_frozen_clean_up() {
    let mut tally = Tally::default();
    for seed in 0..SEEDS {
        let mut rng = Lcg::new(seed);
        let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
        let frontier = rng.below(case.n + 2);
        let (live, old) = case.future();
        let before = frozen_future_held(&old).0;
        let mut live = until_a(&case, live, false);
        let mut old = Key { satisfactions: case.alpha_runs(), subscribers: one(old), interval: case.bounded() };
        let got = UntilSeq::clean_up(&mut live, frontier);
        let want = frozen::until::clean_up(&mut old, frontier);
        let ctx = format!("seed {seed} frontier {frontier} {:?}", case.parked);
        assert_eq!(got, want, "{ctx}");
        assert_eq!(held(&live.subscribers, future_held), held(&old.subscribers, frozen_future_held), "{ctx}");
        assert_eq!(live.satisfactions, old.satisfactions, "{ctx}");
        let after = held(&old.subscribers, frozen_future_held).map_or(vec![], |h| h.0);
        tally.count(&case, &before, &after, 0);
    }
    tally.assert_moved(false);
}

fn until_a(case: &Case, s: FutureSatsA, flushes: bool) -> UntilA {
    UntilA {
        satisfactions: case.alpha_runs(),
        subscribers: one(s),
        interval: case.bounded(),
        tp_ceiling: 0,
        resolved: Vec::new(),
        flushes,
    }
}

fn until_a_inf(case: &Case, s: FutureSatsA, flushes: bool) -> UntilAInf {
    UntilAInf { satisfactions: case.alpha_runs(), subscribers: one(s), interval: case.unbounded(), resolved: Vec::new(), flushes }
}

/// The UNTIL end-of-stream flush, [a,b] and [a,*): the same betas convert,
/// in list order, and the others stay with the bound the conversion
/// re-anchored; the live flush answers an alike run of members at a time and
/// inserts the converted ones a run at a time, emitting what the frozen one
/// emits, in the same order.
#[test]
fn until_flushes_equal_the_frozen_flush() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
            let (live, old) = case.future();
            let before = frozen_future_held(&old).0;
            let alphas = case.alpha_runs();
            let mut subscribers = one(old);
            let (got, want, live) = if bounded {
                let mut live = until_a(&case, live, true);
                let got = UntilSeq::flush_parked(&mut live, &mut case.obs());
                let want = frozen::until::flush_parked_a_generic(
                    &alphas,
                    &mut subscribers,
                    case.bounded(),
                    &mut case.obs(),
                    frozen::until::insert_alpha_compute_sat,
                );
                (got, want, live.subscribers)
            } else {
                let mut live = until_a_inf(&case, live, true);
                let got = UntilSeq::flush_parked(&mut live, &mut case.obs());
                let want = frozen::until::flush_parked_a_generic(
                    &alphas,
                    &mut subscribers,
                    case.unbounded(),
                    &mut case.obs(),
                    frozen::until_inf::insert_alpha_compute_sat,
                );
                (got, want, live.subscribers)
            };
            let ctx = format!("seed {seed} {:?} bounded {bounded} {:?} {:?} {:?} {:?}", case.lookup, case.parked, case.alphas, case.ts, case.named);
            assert_eq!(emitted_by_valuation(&got), emitted_by_valuation(&want), "{ctx}");
            assert_eq!(held(&live, future_held), held(&subscribers, frozen_future_held), "{ctx}");
            let after = held(&subscribers, frozen_future_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, before.len() - after.len());
        }
        tally.assert_moved(true);
    }
}

/// The UNTIL due visit, [a,b] and [a,*), converting or not: the parked
/// betas whose outcome is final resolve as the frozen walk resolves them,
/// and the records and parked betas whose window is settled go as the
/// frozen retain drops them; the live visit answers an alike run of members
/// at a time.
#[test]
fn until_due_visits_equal_the_frozen_visits() {
    for bounded in [true, false] {
        for flushes in [false, true] {
            let mut tally = Tally::default();
            for seed in 0..SEEDS {
                let mut rng = Lcg::new(seed);
                let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
                let view = case.view();
                let cut = view.cut(case.n + 2);
                let (live, old) = case.future();
                let before = frozen_future_held(&old).0;
                let alphas = case.alpha_runs();
                let mut subscribers = one(old);
                let mut obs = case.obs();
                let b = case.b;
                let (resolved, live) = if bounded {
                    let mut live = until_a(&case, live, flushes);
                    UntilSeq::clean_settled(&mut live, &cut, &mut case.obs());
                    (live.resolved, live.subscribers)
                } else {
                    let mut live = until_a_inf(&case, live, flushes);
                    UntilSeq::clean_settled(&mut live, &cut, &mut case.obs());
                    (live.resolved, live.subscribers)
                };
                let want = if bounded {
                    let want = frozen::until::resolve_parked_a_generic(
                        &alphas,
                        &mut subscribers,
                        case.bounded(),
                        &mut obs,
                        |alphas, p, obs| parked_resolution(Some(b), alphas, p.seq, p.tp, obs).settled_in(&cut),
                        flushes,
                        frozen::until::insert_alpha_compute_sat,
                    );
                    frozen::until::retain_unsettled_a(&mut subscribers, true, |_, first, last| {
                        bounded_window(&mut obs, first, last, b).settled_in(&cut)
                    });
                    want
                } else {
                    let want = frozen::until::resolve_parked_a_generic(
                        &alphas,
                        &mut subscribers,
                        case.unbounded(),
                        &mut obs,
                        |alphas, p, obs| parked_resolution(None, alphas, p.seq, p.tp, obs).settled_in(&cut),
                        flushes,
                        frozen::until_inf::insert_alpha_compute_sat,
                    );
                    frozen::until::retain_unsettled_a(&mut subscribers, false, |seq, _, last| {
                        until_item_window(true, &alphas, seq, last, &mut obs).settled_in(&cut)
                    });
                    want
                };
                let ctx =
                    format!("seed {seed} {:?} bounded {bounded} flushes {flushes} cut {:?} {} {:?}", case.lookup, case.live, case.tail, case.parked);
                assert_eq!(emitted_by_valuation(&resolved), emitted_by_valuation(&want), "{ctx}");
                assert_eq!(held(&live, future_held), held(&subscribers, frozen_future_held), "{ctx}");
                let after = held(&subscribers, frozen_future_held).map_or(vec![], |h| h.0);
                tally.count(&case, &before, &after, 0);
            }
            tally.assert_moved(false);
        }
    }
}

/// The NOT UNTIL activation, [a,b] (placed betas go in descending) and
/// [a,*) (ascending), under every settled cut, against the frozen walk and
/// the rule that walk did not have: a run reaches up to where the window of
/// its last beta ends under the timestamps known now
/// (`raise_to_window_tops`), since a window read while a timestamp it reads
/// was unknown widens as that timestamp arrives. VeriMon gives the verdicts
/// the rule adds in tests/neg_until_unbounded_window.rs and
/// tests/neg_until_bounded_window.rs. [a,*) also drops what can no longer
/// emit (`drop_dead_and_final`), after the raise.
/// - A key whose runs all lie at their windows' tops when the walk starts
///   meets no raise: the walk is the frozen walk, its emissions in order and
///   what it holds, less what [a,*) drops.
/// - Every key: the walk emits what the frozen walk and the raise of the
///   runs it leaves emit, each position as often; it keeps the frozen walk's
///   parked betas and bounds, less what [a,*) drops; its runs hold the
///   positions the raised frozen runs hold, and lie at their windows' tops. Inside the walk a run
///   reaches up before the runs above it reach down, so one of them can take
///   in the raised run and emit the same positions in other pieces, where
///   the frozen runs, raised after the walk, keep it beside them.
#[test]
fn not_until_activations_equal_the_frozen_walks_reaching_up_to_their_windows() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        let (mut at_tops, mut raised, mut dead) = (0, 0, 0);
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Future);
            let view = case.view();
            let cut = view.cut(case.n + 2);
            let interval = if bounded { case.bounded() } else { case.unbounded() };
            let compute: NegUntilSats = if bounded { frozen::neg_until::compute_sats } else { frozen::neg_until_inf::compute_sats };
            let raise = |runs: &mut [FutureSatA]| raise_to_window_tops(runs, &mut case.alpha_points(), interval, &cut, &mut case.obs(), compute);
            let (live, old) = case.future();
            let before = frozen_future_held(&old).0;
            let starts_at_tops = raise(&mut old.satisfactions.clone()).is_empty();
            let mut old = Key { satisfactions: case.alpha_points(), subscribers: one(old), interval };
            let (got, want, live) = if bounded {
                let mut live = NegUntilAB { satisfactions: case.alpha_points(), subscribers: one(live), interval, evidence_low: 0 };
                let got = NegUntilSeq::compute_sats(&mut live, &cut, &mut case.obs());
                let want = frozen::neg_until::compute_beta(&mut old, &cut, &mut case.obs());
                (got, want, live.subscribers)
            } else {
                let mut live = NegUntilAInf { satisfactions: case.alpha_points(), subscribers: one(live), interval, evidence_low: 0 };
                let got = NegUntilSeq::compute_sats(&mut live, &cut, &mut case.obs());
                let want = frozen::neg_until_inf::compute_beta(&mut old, &cut, &mut case.obs());
                (got, want, live.subscribers)
            };
            let ctx = format!("seed {seed} bounded {bounded} cut {:?} {} {:?} {:?} {:?}", case.live, case.tail, case.parked, case.runs, case.ts);
            if starts_at_tops {
                at_tops += 1;
                assert_eq!(got, want, "{ctx}");
            }
            let mut expected = want;
            for (tuple, s) in old.subscribers.iter_mut() {
                let gained = raise(&mut s.satisfactions);
                if !gained.is_empty() {
                    raised += 1;
                    expected.push((tuple.clone(), gained));
                }
            }
            // the frozen walk's placements, before [a,*) drops what is dead
            let placed = before.len() - old_held_parked(&old.subscribers);
            if !bounded {
                dead += drop_dead_and_final(&mut old, &mut case.obs());
            }
            if starts_at_tops {
                assert_eq!(held(&live, future_held), held(&old.subscribers, frozen_future_held), "{ctx}");
            }
            assert_eq!(emitted_by_position(&got), emitted_by_position(&expected), "{ctx}");
            let (live_held, old_held) = (held(&live, future_held), held(&old.subscribers, frozen_future_held));
            let parked_and_bounds = |h: &Held| (h.0.clone(), h.2, h.3);
            assert_eq!(live_held.as_ref().map(parked_and_bounds), old_held.as_ref().map(parked_and_bounds), "{ctx}");
            assert_eq!(
                held(&live, |s| positions_held(&s.satisfactions)),
                held(&old.subscribers, |s| positions_held(&s.satisfactions)),
                "{ctx}"
            );
            for s in live.values() {
                assert!(raise(&mut s.satisfactions.clone()).is_empty(), "{ctx}: a run below its window's top: {:?}", s.satisfactions);
            }
            let after = old_held.map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, placed);
        }
        eprintln!("bounded {bounded}: {at_tops} keys start at their windows' tops; the raise moves runs of {raised}; {dead} dead");
        tally.assert_moved(false);
        assert!(at_tops > SEEDS as usize / 2 && raised > 100, "bounded {bounded}: {at_tops} at the tops, {raised} raised");
        assert!(bounded || dead > 100, "{dead} parked betas and runs dropped");
    }
}

/// The parked entries the frozen subscriber holds.
fn old_held_parked(subscribers: &HashMap<Valuation, frozen::FutureSatsA>) -> usize {
    held(subscribers, |s| s.parked.len()).unwrap_or(0)
}

/// The other rule the frozen NOT UNTIL [a,*) walk lacks: a parked beta that
/// can witness nothing leaves (no run reaches it, or `parked_is_dead`), and
/// so does a final run (`sat_is_final`); a subscriber that lost something
/// then reads its earliest time point exactly, and goes when left with
/// nothing. What left.
fn drop_dead_and_final(key: &mut Key<AntiPartialSequence, frozen::FutureSatsA>, obs: &mut ObservationSequence) -> usize {
    let Key { satisfactions: alphas, subscribers, interval } = key;
    let mut left = 0;
    subscribers.retain(|_, s| {
        let before = s.parked.len() + s.satisfactions.len();
        s.parked.retain(|p| alphas.future_from_to(p.tp).is_some_and(|run| !parked_is_dead(obs, *interval, p.tp, run.low())));
        s.satisfactions.retain(|r| !sat_is_final(obs, alphas, *interval, r));
        let after = s.parked.len() + s.satisfactions.len();
        if after == before {
            return true;
        }
        left += before - after;
        s.min_tp = s.exact_min_tp();
        after > 0
    });
    left
}

/// The frozen placement of a NOT UNTIL beta (`compute_sats` of
/// `legacy_parked::seqs::neg_until` and `neg_until_inf`).
type NegUntilSats = fn(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>;

/// The rule the frozen NOT UNTIL walks lack: each of `runs`, while its
/// lower end lies at or below the cut's scan end, reaches up to where the
/// window of its last beta ends under the timestamps `obs` knows, as
/// `compute_sats` places that beta over the alpha-free run up to it, cut
/// where the stretch below it is live. The positions each run gains.
fn raise_to_window_tops(
    runs: &mut [FutureSatA],
    alphas: &mut AntiPartialSequence,
    interval: TimeInterval,
    cut: &SettledCut,
    obs: &mut ObservationSequence,
    compute_sats: NegUntilSats,
) -> Vec<Range<usize>> {
    let mut gained = Vec::new();
    for r in runs.iter_mut() {
        if r.prev_tp.min(r.lowest_out) > cut.scan_end() {
            break;
        }
        let top = alphas
            .future_from_to(r.current_tp)
            .and_then(|run| compute_sats(obs, interval, r.current_tp, run.clamp_lower(cut.settled_down_from(r.current_tp))))
            .map(|(_, high)| high);
        if let Some(top) = top.filter(|&top| top > r.highest_out) {
            gained.push(r.highest_out + 1..top + 1);
            r.highest_out = top;
        }
    }
    gained
}

/// What a walk emitted for each valuation, over all its pieces: the
/// positions, each with how often it was emitted.
fn emitted_by_position(out: &[(Valuation, Vec<Range<usize>>)]) -> BTreeMap<Valuation, BTreeMap<usize, usize>> {
    let mut all: BTreeMap<Valuation, BTreeMap<usize, usize>> = BTreeMap::new();
    for (valuation, ranges) in out {
        let positions = all.entry(valuation.clone()).or_default();
        for (tp, n) in emitted_multiset(ranges) {
            *positions.entry(tp).or_default() += n;
        }
    }
    all
}

/// The positions runs hold as outputs.
fn positions_held(runs: &[FutureSatA]) -> BTreeSet<usize> {
    runs.iter().flat_map(|r| r.lowest_out..=r.highest_out).collect()
}

/// The NOT UNTIL clean-up, with and without a time bound.
#[test]
fn not_until_clean_up_equals_the_frozen_clean_up() {
    let mut tally = Tally::default();
    for seed in 0..SEEDS {
        let mut rng = Lcg::new(seed);
        let case = Case::random(&mut rng, Side::Future);
        let frontier = rng.below(case.n + 2);
        let dead_below = (rng.below(3) > 0).then(|| rng.below(case.n + 2));
        let (live, old) = case.future();
        let before = frozen_future_held(&old).0;
        let (mut live_alphas, mut live_subscribers) = (case.alpha_points(), one(live));
        let (mut old_alphas, mut old_subscribers) = (case.alpha_points(), one(old));
        let got = clean_up_neg_future_a(&mut live_alphas, &mut live_subscribers, frontier, dead_below);
        let want = frozen::neg_until::clean_up_neg_future_a(&mut old_alphas, &mut old_subscribers, frontier, dead_below);
        let ctx = format!("seed {seed} frontier {frontier} dead below {dead_below:?} {:?}", case.parked);
        assert_eq!(got, want, "{ctx}");
        assert_eq!(held(&live_subscribers, future_held), held(&old_subscribers, frozen_future_held), "{ctx}");
        assert_eq!(live_alphas, old_alphas, "{ctx}");
        let after = held(&old_subscribers, frozen_future_held).map_or(vec![], |h| h.0);
        tally.count(&case, &before, &after, 0);
    }
    tally.assert_moved(false);
}

/// The due visit's drop of settled records and parked betas, as UNTIL and NOT
/// UNTIL [a,b] call it (an alike run of parked members at a time), and of
/// settled records alone, as the windows without an end call it, both under
/// bounded windows, under every settled cut, against the frozen retain.
#[test]
fn retain_unsettled_equals_the_frozen_retain() {
    for parked in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
            let view = case.view();
            let cut = view.cut(case.n + 2);
            let b = case.b;
            let (live, old) = case.future();
            let before = frozen_future_held(&old).0;
            let (mut live, mut old) = (one(live), one(old));
            let reads = bounded_window_reads(b);
            retain_unsettled_a(&mut live, &cut, &mut case.obs(), parked.then_some(&reads[..]), |_, first, last, obs| {
                bounded_window(obs, first, last, b)
            });
            let mut obs = case.obs();
            frozen::until::retain_unsettled_a(&mut old, parked, |_, first, last| bounded_window(&mut obs, first, last, b).settled_in(&cut));
            let ctx = format!("seed {seed} {:?} parked {parked} cut {:?} {} {:?} {:?}", case.lookup, case.live, case.tail, case.parked, case.runs);
            assert_eq!(held(&live, future_held), held(&old, frozen_future_held), "{ctx}");
            let after = held(&old, frozen_future_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, 0);
        }
        if parked {
            tally.assert_moved(false);
        }
    }
}

/// NOT UNTIL [a,b]'s due visit: the parked betas whose bounded window is
/// settled go, an alike run of members at a time, and the records whose
/// window is settled go, as the frozen retain drops them, under every
/// settled cut.
#[test]
fn not_until_a_b_due_visits_equal_the_frozen_visits() {
    let mut tally = Tally::default();
    for seed in 0..SEEDS {
        let mut rng = Lcg::new(seed);
        let case = Case::random_with_runs(&mut rng, Side::Future, lookup_of(seed));
        let view = case.view();
        let cut = view.cut(case.n + 2);
        let b = case.b;
        let (live, old) = case.future();
        let before = frozen_future_held(&old).0;
        let mut live =
            NegUntilAB { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.bounded(), evidence_low: 0 };
        NegUntilSeq::clean_settled(&mut live, &cut, &mut case.obs());
        let mut old = one(old);
        let mut obs = case.obs();
        frozen::until::retain_unsettled_a(&mut old, true, |_, first, last| bounded_window(&mut obs, first, last, b).settled_in(&cut));
        let ctx = format!("seed {seed} {:?} cut {:?} {} {:?} {:?}", case.lookup, case.live, case.tail, case.parked, case.runs);
        assert_eq!(held(&live.subscribers, future_held), held(&old, frozen_future_held), "{ctx}");
        let after = held(&old, frozen_future_held).map_or(vec![], |h| h.0);
        tally.count(&case, &before, &after, 0);
    }
    tally.assert_moved(false);
}
