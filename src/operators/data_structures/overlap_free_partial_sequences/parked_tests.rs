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
//! subscriber itself, and where the walk changes them the alphas.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_test_support::{open, view_of};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{
    NegativeBetaAlphaSequenceAB as NegUntilAB, NegativeBetaAlphaSequenceAInf as NegUntilAInf,
    OverlapFreePartialSequencesFuture as NegUntilSeq,
};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{
    clean_up_neg_future_a, generic_unpark_sats,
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
use crate::operators::data_structures::runs::legacy_parked::seqs::{self as frozen, Key};
use crate::operators::data_structures::runs::parked::{Parked, StretchBound};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::future_temporal::until_due::{bounded_window, parked_resolution, retain_unsettled_a, until_item_window};
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::progress::settled::SettledView;
use crate::timeunits::{TimeInterval, TS};
use crate::types::{Intervals, TransmissionRange, Valuation};
use std::ops::Range;

/// The time points a key reads.
const TPS: usize = 9;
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
    ts: Vec<Option<usize>>,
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
        let mut ts = Vec::with_capacity(TPS);
        let mut t = rng.below(3);
        for _ in 0..TPS {
            ts.push((rng.below(4) > 0).then_some(t));
            t += rng.below(3);
        }
        let mut alphas = Vec::new();
        for _ in 0..rng.below(4) {
            let lo = rng.below(TPS);
            alphas.push((lo, (lo + rng.below(4)).min(TPS - 1)));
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
            for tp in r[0]..=r[1].min(TPS - 1) {
                if ts[tp].is_none() {
                    ts[tp] = Some(ts[..tp].iter().rev().find_map(|t| *t).unwrap_or(0));
                }
            }
        }
        let free: Vec<usize> = (0..TPS).filter(|tp| !runs.iter().any(|r| r[0] <= *tp && *tp <= r[1])).collect();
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
        let tail = rng.below(TPS + 2);
        let live = match rng.below(3) {
            0 if tail > 1 => {
                let p = rng.below(tail - 1);
                vec![(p, p + rng.below(2).min(tail - 2 - p))]
            }
            _ => vec![],
        };
        Case { ts, alphas, parked, runs, a, b, live, tail }
    }

    fn obs(&self) -> ObservationSequence {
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
    fn interval(rng: &mut Lcg) -> Intervals {
        let lo = rng.below(TPS + 1);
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

/// The SINCE unparks of the alpha and time paths, [a,b] and [a,*): the band
/// over the parked runs selects the entries the band over the frozen list
/// selects, and the unpark raises the same bounds, places the same records
/// in the same order and keeps the same entries in the same order.
#[test]
fn since_unparks_equal_the_frozen_unparks() {
    type Unpark = fn(&mut PastSatsA, crate::operators::data_structures::runs::record::Members, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<PastSatA>;
    type FrozenUnpark = fn(&mut frozen::PastSatsA, Range<usize>, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<PastSatA>;
    let variants: [(Band, Unpark, FrozenUnpark, bool); 2] = [
        (Band::SinceReachByFirst, since_a_b::unpark_sats, frozen::since::unpark_sats, true),
        (Band::SinceOpen, since_a_inf::unpark_sats, frozen::since_inf::unpark_sats, false),
    ];
    for (band, unpark, frozen_unpark, bounded) in variants {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Past);
            let interval = if bounded { case.bounded() } else { case.unbounded() };
            let (selection, new_interval) = (Case::interval(&mut rng), Case::interval(&mut rng));
            let (mut live, mut old) = case.past();
            let before = frozen_past_held(&old).0;
            let got = match select_parked(&live.parked, band, selection) {
                Some(members) => unpark(&mut live, members, new_interval, interval, &mut case.obs()),
                None => vec![],
            };
            let want = match frozen::select(&old.parked, band, selection) {
                Some(span) => frozen_unpark(&mut old, span, new_interval, interval, &mut case.obs()),
                None => vec![],
            };
            let ctx = format!("seed {seed} {band:?} {selection:?} {new_interval:?} {:?} {:?}", case.parked, case.ts);
            assert_eq!(got.iter().map(past_run).collect::<Vec<_>>(), want.iter().map(past_run).collect::<Vec<_>>(), "{ctx}");
            assert_eq!(past_held(&live), frozen_past_held(&old), "{ctx}");
            tally.count(&case, &before, &frozen_past_held(&old).0, want.len());
        }
        tally.assert_moved(true);
    }
}

/// The SINCE clean-ups, [a,b] and [a,*), at every frontier.
#[test]
fn since_clean_ups_equal_the_frozen_clean_ups() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Past);
            let frontier = rng.below(TPS + 2);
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
/// settled cut.
#[test]
fn not_since_activations_equal_the_frozen_walk() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Past);
            let view = case.view();
            let cut = view.cut(TPS + 2);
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
    }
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
                let frontier = rng.below(TPS + 2);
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

/// The UNTIL unparks of the alpha and time paths, [a,b] and [a,*), as the
/// SINCE ones.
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
            let case = Case::random(&mut rng, Side::Future);
            let interval = if bounded { case.bounded() } else { case.unbounded() };
            let (selection, new_interval) = (Case::interval(&mut rng), Case::interval(&mut rng));
            let (mut live, mut old) = case.future();
            let before = frozen_future_held(&old).0;
            let got = match select_parked(&live.parked, band, selection) {
                Some(members) => generic_unpark_sats(&mut live, members, new_interval, interval, &mut case.obs(), compute),
                None => vec![],
            };
            let want = match frozen::select(&old.parked, band, selection) {
                Some(span) => frozen::until::generic_unpark_sats(&mut old, span, new_interval, interval, &mut case.obs(), compute),
                None => vec![],
            };
            let ctx = format!("seed {seed} {band:?} {selection:?} {new_interval:?} {:?} {:?}", case.parked, case.ts);
            assert_eq!(got.iter().map(future_run).collect::<Vec<_>>(), want.iter().map(future_run).collect::<Vec<_>>(), "{ctx}");
            assert_eq!(future_held(&live), frozen_future_held(&old), "{ctx}");
            tally.count(&case, &before, &frozen_future_held(&old).0, want.len());
        }
        tally.assert_moved(true);
    }
}

/// The UNTIL [a,b] clean-up at every frontier.
#[test]
fn until_clean_up_equals_the_frozen_clean_up() {
    let mut tally = Tally::default();
    for seed in 0..SEEDS {
        let mut rng = Lcg::new(seed);
        let case = Case::random(&mut rng, Side::Future);
        let frontier = rng.below(TPS + 2);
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
/// re-anchored.
#[test]
fn until_flushes_equal_the_frozen_flush() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Future);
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
            let ctx = format!("seed {seed} bounded {bounded} {:?} {:?} {:?}", case.parked, case.alphas, case.ts);
            assert_eq!(got, want, "{ctx}");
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
/// frozen retain drops them.
#[test]
fn until_due_visits_equal_the_frozen_visits() {
    for bounded in [true, false] {
        for flushes in [false, true] {
            let mut tally = Tally::default();
            for seed in 0..SEEDS {
                let mut rng = Lcg::new(seed);
                let case = Case::random(&mut rng, Side::Future);
                let view = case.view();
                let cut = view.cut(TPS + 2);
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
                let ctx = format!("seed {seed} bounded {bounded} flushes {flushes} cut {:?} {} {:?}", case.live, case.tail, case.parked);
                assert_eq!(resolved, want, "{ctx}");
                assert_eq!(held(&live, future_held), held(&subscribers, frozen_future_held), "{ctx}");
                let after = held(&subscribers, frozen_future_held).map_or(vec![], |h| h.0);
                tally.count(&case, &before, &after, 0);
            }
            tally.assert_moved(false);
        }
    }
}

/// The NOT UNTIL activation, [a,b] (placed betas go in descending) and
/// [a,*) (ascending), under every settled cut.
#[test]
fn not_until_activations_equal_the_frozen_walks() {
    for bounded in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Future);
            let view = case.view();
            let cut = view.cut(TPS + 2);
            let (live, old) = case.future();
            let before = frozen_future_held(&old).0;
            let mut old = Key { satisfactions: case.alpha_points(), subscribers: one(old), interval: case.bounded() };
            let (got, want, live) = if bounded {
                let mut live = NegUntilAB { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.bounded(), evidence_low: 0 };
                let got = NegUntilSeq::compute_sats(&mut live, &cut, &mut case.obs());
                let want = frozen::neg_until::compute_beta(&mut old, &cut, &mut case.obs());
                (got, want, live.subscribers)
            } else {
                old.interval = case.unbounded();
                let mut live =
                    NegUntilAInf { satisfactions: case.alpha_points(), subscribers: one(live), interval: case.unbounded(), evidence_low: 0 };
                let got = NegUntilSeq::compute_sats(&mut live, &cut, &mut case.obs());
                let want = frozen::neg_until_inf::compute_beta(&mut old, &cut, &mut case.obs());
                (got, want, live.subscribers)
            };
            let ctx = format!("seed {seed} bounded {bounded} cut {:?} {} {:?} {:?}", case.live, case.tail, case.parked, case.ts);
            assert_eq!(got, want, "{ctx}");
            assert_eq!(held(&live, future_held), held(&old.subscribers, frozen_future_held), "{ctx}");
            let after = held(&old.subscribers, frozen_future_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, before.len() - after.len());
        }
        tally.assert_moved(false);
    }
}

/// The NOT UNTIL clean-up, with and without a time bound.
#[test]
fn not_until_clean_up_equals_the_frozen_clean_up() {
    let mut tally = Tally::default();
    for seed in 0..SEEDS {
        let mut rng = Lcg::new(seed);
        let case = Case::random(&mut rng, Side::Future);
        let frontier = rng.below(TPS + 2);
        let dead_below = (rng.below(3) > 0).then(|| rng.below(TPS + 2));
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

/// The due visit's drop of settled records and parked betas under random
/// answers of `settled`, keyed by what it reads.
#[test]
fn retain_unsettled_equals_the_frozen_retain() {
    for parked in [true, false] {
        let mut tally = Tally::default();
        for seed in 0..SEEDS {
            let mut rng = Lcg::new(seed);
            let case = Case::random(&mut rng, Side::Future);
            let mask = rng.below(1 << 12);
            let settled = |seq: usize, first: usize, last: usize| mask >> ((seq * 5 + first * 3 + last) % 12) & 1 == 1;
            let (live, old) = case.future();
            let before = frozen_future_held(&old).0;
            let (mut live, mut old) = (one(live), one(old));
            retain_unsettled_a(&mut live, parked, settled);
            frozen::until::retain_unsettled_a(&mut old, parked, settled);
            let ctx = format!("seed {seed} parked {parked} mask {mask:b} {:?} {:?}", case.parked, case.runs);
            assert_eq!(held(&live, future_held), held(&old, frozen_future_held), "{ctx}");
            let after = held(&old, frozen_future_held).map_or(vec![], |h| h.0);
            tally.count(&case, &before, &after, 0);
        }
        if parked {
            tally.assert_moved(false);
        }
    }
}
