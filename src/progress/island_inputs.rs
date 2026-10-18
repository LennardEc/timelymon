//! The input capabilities of the monitor's source, held as its live stretches
//! (moved from `src/bin/main.rs`). The settled set the claims built is one
//! [`RunSet`]; the held capabilities are its complement.

use crate::core::run::{Run, RunSet};
use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
use timely::dataflow::operators::ActivateCapability;
use timely::order::PartialOrder as _;

/// The gap-carrying input protocol: both input handles' capabilities held as
/// the LIVE STRETCHES of the source, the antichain complement of the settled
/// set its claims built.
///
/// A watermark settles a prefix; an `>ELAPSED tp<` line settles one time
/// point. The held live stretches are what PUBLISH gaps: every
/// downstream operator sees an input frontier with holes exactly where the
/// trace has elapsed, which is what a settled-set reader
/// (--settled-set-antijoin) releases through. On a watermark-only trace the
/// list is always the single open tail and behaviour is identical to the
/// previous single capability.
pub struct IslandInputs {
    data: Vec<ActivateCapability<TDataTime>>,
    time: Vec<ActivateCapability<TDataTime>>,
    /// What the claims settled (formal `dn`): it only grows.
    elapsed: RunSet,
}

/// The live antichain: the complement of `elapsed`, every interior gap as a
/// bounded covering stamp, then the open tail. Pure for testability.
pub(crate) fn live_antichain(elapsed: &RunSet) -> impl Iterator<Item = TDataTime> + '_ {
    elapsed
        .gaps_in(0, elapsed.end())
        .map(|gap| TDataTime::covering(gap.lo, gap.hi))
        .chain(std::iter::once(TDataTime::open(open_tail(elapsed))))
}

/// Where the open tail starts: one past the settled set, except that a run
/// reaching `usize::MAX` does not move it. That exception is today's release
/// behaviour, kept: the replaced complement advanced its cursor by `hi + 1`,
/// which wraps for such a run, so the tail stayed one past the runs below it
/// (and the gap below the run stays a stretch the open tail already covers).
/// Only `>ELAPSED 18446744073709551615<` builds such a run.
fn open_tail(elapsed: &RunSet) -> usize {
    match elapsed.as_slice() {
        [.., below, last] if last.hi == usize::MAX => below.hi + 1,
        [last] if last.hi == usize::MAX => 0,
        _ => elapsed.end(),
    }
}

impl IslandInputs {
    pub fn new(data: ActivateCapability<TDataTime>, time: ActivateCapability<TDataTime>) -> Self {
        IslandInputs {
            data: vec![data],
            time: vec![time],
            elapsed: RunSet::new(),
        }
    }

    /// A capability at `stamp`, from the held one whose live stretch covers
    /// it; `None` when none does (part of it is settled).
    fn mint(held: &[ActivateCapability<TDataTime>], stamp: &TDataTime) -> Option<ActivateCapability<TDataTime>> {
        held.iter().find(|c| c.time().less_equal(stamp)).map(|c| c.delayed(stamp))
    }

    pub fn mint_data(&self, tp: usize) -> Option<ActivateCapability<TDataTime>> {
        Self::mint(&self.data, &TimePoint(tp))
    }

    pub fn mint_time(&self, tp: usize) -> Option<ActivateCapability<TDataTime>> {
        self.mint_time_stamp(&TimePoint(tp))
    }

    /// A time capability at `stamp`, a time point or a range of them.
    pub fn mint_time_stamp(&self, stamp: &TDataTime) -> Option<ActivateCapability<TDataTime>> {
        Self::mint(&self.time, stamp)
    }

    /// What the claims have settled so far.
    pub fn settled(&self) -> &RunSet {
        &self.elapsed
    }

    /// Settle `run`, then retire the held lists to the new live antichain.
    /// Every new live stretch is contained in exactly one old one (the
    /// settled set only grows), so the `delayed` mints are always legal.
    pub fn elapse(&mut self, run: Run) {
        self.elapsed.insert(run);
        for held in [&mut self.data, &mut self.time] {
            let old = std::mem::take(held);
            for isl in live_antichain(&self.elapsed) {
                let src = old.iter().find(|c| c.time().less_equal(&isl));
                debug_assert!(src.is_some(), "live island {isl:?} lost its parent");
                if let Some(c) = src {
                    held.push(c.delayed(&isl));
                }
            }
        }
    }

    /// The legacy prefix form: a watermark at `t` elapses `[0, t-1]`.
    pub fn watermark(&mut self, t: usize) {
        if t > 0 {
            self.elapse(Run::new(0, t - 1));
        }
    }
}

/// The complement and merge `RunSet` replaced, frozen byte for byte as the
/// oracle of the tests below.
#[cfg(test)]
mod legacy {
    use crate::types::TDataTime;

    /// The live antichain: the complement of the elapsed runs, interior gaps as
    /// bounded covers plus the open tail above the last run. Pure for testability.
    pub(crate) fn live_islands(elapsed: &[(usize, usize)]) -> Vec<TDataTime> {
        let mut live = Vec::with_capacity(elapsed.len() + 1);
        let mut next = 0usize;
        for &(lo, hi) in elapsed {
            if lo > next {
                live.push(TDataTime::covering(next, lo - 1));
            }
            next = next.max(hi + 1);
        }
        live.push(TDataTime::open(next));
        live
    }

    /// Standard disjoint-interval merge, coalescing adjacent runs.
    pub(crate) fn merge_elapsed(elapsed: &mut Vec<(usize, usize)>, lo: usize, hi: usize) {
        elapsed.push((lo, hi));
        elapsed.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(elapsed.len());
        for &(a, b) in elapsed.iter() {
            match merged.last_mut() {
                Some((_, mb)) if a <= mb.saturating_add(1) => *mb = (*mb).max(b),
                _ => merged.push((a, b)),
            }
        }
        *elapsed = merged;
    }
}

#[cfg(test)]
mod island_inputs {
    use super::legacy::{live_islands, merge_elapsed};
    use super::{live_antichain, IslandInputs};
    use crate::core::run::{Run, RunSet};
    use crate::operators::test_infrastructure::test_seeds;
    use crate::tools::seed::DerivedSeed;
    use crate::types::TDataTime::{self, TimePoint};
    use rand::RngExt;
    use timely::dataflow::operators::vec::UnorderedInput;

    const MAX: usize = usize::MAX;

    /// One claim as the feeder makes it.
    #[derive(Clone, Copy, Debug)]
    enum Claim {
        Elapse(usize, usize),
        Watermark(usize),
    }

    impl Claim {
        /// Applied to the legacy elapsed list.
        fn legacy(self, e: &mut Vec<(usize, usize)>) {
            match self {
                Claim::Elapse(lo, hi) => merge_elapsed(e, lo, hi),
                Claim::Watermark(t) if t > 0 => merge_elapsed(e, 0, t - 1),
                Claim::Watermark(_) => {}
            }
        }

        /// Applied to the source.
        fn apply(self, inputs: &mut IslandInputs) {
            match self {
                Claim::Elapse(lo, hi) => inputs.elapse(Run::new(lo, hi)),
                Claim::Watermark(t) => inputs.watermark(t),
            }
        }

        /// Applied to a settled set the way `IslandInputs` applies it.
        fn settle(self, set: &mut RunSet) {
            match self {
                Claim::Elapse(lo, hi) => set.insert(Run::new(lo, hi)),
                Claim::Watermark(t) if t > 0 => set.insert(Run::new(0, t - 1)),
                Claim::Watermark(_) => {}
            }
        }
    }

    /// A stamp by variant and bounds: `==` on `TDataTime` compares bounds
    /// only, so `TimePoint(t)` and `Interval(t, t)` would pass as equal.
    fn spelled(times: impl IntoIterator<Item = TDataTime>) -> Vec<(bool, Option<(usize, usize)>)> {
        times.into_iter().map(|t| (matches!(t, TimePoint(_)), t.bounds())).collect()
    }

    fn runs(set: &RunSet) -> Vec<(usize, usize)> {
        set.as_slice().iter().map(|r| (r.lo, r.hi)).collect()
    }

    /// The new settled set and live antichain equal the legacy ones, by
    /// representation and by spelling.
    fn assert_same(set: &RunSet, legacy: &[(usize, usize)], claims: &[Claim]) {
        assert_eq!(runs(set), legacy, "settled set after {claims:?}");
        assert_eq!(
            spelled(live_antichain(set)),
            spelled(live_islands(legacy)),
            "live antichain after {claims:?}"
        );
    }

    /// Interior gaps become bounded covers; the tail stays open; a
    /// watermark-only history is the single open tail.
    #[test]
    fn complement_shapes() {
        let of = |runs: &[(usize, usize)]| {
            let mut set = RunSet::new();
            set.extend_sorted(runs.iter().map(|&(lo, hi)| Run::new(lo, hi)));
            spelled(live_antichain(&set))
        };
        for (runs, expected) in [
            (&[][..], vec![TDataTime::open(0)]),
            (&[(0, 4)][..], vec![TDataTime::open(5)]),
            (&[(1, 3), (7, 9)][..], vec![TimePoint(0), TDataTime::covering(4, 6), TDataTime::open(10)]),
        ] {
            assert_eq!(live_islands(runs), expected);
            assert_eq!(of(runs), spelled(expected));
        }
    }

    /// The straggler shape the whole design targets: everything elapsed except
    /// one point pins a bounded live stretch there plus the open tail.
    #[test]
    fn straggler_pins_one_island() {
        let mut e = Vec::new();
        let mut set = RunSet::new();
        for tp in 1..=299usize {
            merge_elapsed(&mut e, tp, tp);
            set.insert(Run::point(tp));
        }
        assert_eq!(e, vec![(1, 299)]);
        assert_eq!(live_islands(&e), vec![TimePoint(0), TDataTime::open(300)]);
        assert_same(&set, &e, &[]);
    }

    #[test]
    fn merge_coalesces_adjacent_runs() {
        let mut e = Vec::new();
        let mut set = RunSet::new();
        for tp in [5, 3, 4] {
            merge_elapsed(&mut e, tp, tp);
            set.insert(Run::point(tp));
        }
        assert_eq!(e, vec![(3, 5)]);
        assert_eq!(set.as_slice(), [Run::new(3, 5)]);
    }

    /// The claim alphabet on `0..n`: every `elapse(lo, hi)` with
    /// `lo <= hi < n` and every `watermark(t)` with `t < n + 2`.
    fn claims_on(n: usize) -> Vec<Claim> {
        let elapses = (0..n).flat_map(|lo| (lo..n).map(move |hi| Claim::Elapse(lo, hi)));
        elapses.chain((0..n + 2).map(Claim::Watermark)).collect()
    }

    /// Every sequence of at most three of the 46 claims on 0..8 (36 elapses,
    /// 10 watermarks): 99,499 sequences, walked as a prefix-shared tree.
    #[test]
    fn every_short_claim_sequence_matches_the_legacy_merge_and_complement() {
        let alphabet = claims_on(8);
        assert_eq!(alphabet.len(), 46);
        fn walk(set: &RunSet, legacy: &[(usize, usize)], path: &mut Vec<Claim>, alphabet: &[Claim], seen: &mut usize) {
            *seen += 1;
            assert_same(set, legacy, path);
            if path.len() == 3 {
                return;
            }
            for &claim in alphabet {
                let mut set = set.clone();
                let mut legacy = legacy.to_vec();
                claim.settle(&mut set);
                claim.legacy(&mut legacy);
                path.push(claim);
                walk(&set, &legacy, path, alphabet, seen);
                path.pop();
            }
        }
        let mut seen = 0;
        walk(&RunSet::new(), &[], &mut Vec::new(), &alphabet, &mut seen);
        assert_eq!(seen, 1 + 46 + 46 * 46 + 46 * 46 * 46);
    }

    /// 50,000 seeded sequences of eight claims on 0..16; no claim ever shrinks
    /// the settled set.
    #[test]
    fn seeded_claim_sequences_match_the_legacy_merge_and_complement() {
        let seeds = test_seeds!();
        let mut rng = DerivedSeed::new(seeds.base()).label(seeds.test()).rng();
        let alphabet = claims_on(16);
        for _ in 0..50_000 {
            let mut set = RunSet::new();
            let mut legacy = Vec::new();
            let mut path = Vec::new();
            for _ in 0..8 {
                let claim = alphabet[rng.random_range(0..alphabet.len())];
                let before = set.clone();
                claim.settle(&mut set);
                claim.legacy(&mut legacy);
                path.push(claim);
                assert!(before.is_subset_of(&set), "settled set shrank after {path:?}");
                assert_same(&set, &legacy, &path);
            }
        }
    }

    /// The real `IslandInputs` on 2,000 seeded sequences of eight claims on
    /// 0..16: both held lists (the retire loop included) are the legacy live
    /// antichain, by spelling, after every claim. A time capability for a
    /// range is minted exactly when no time point of it is settled, so that
    /// it lies in one live stretch, and carries the range's stamp.
    #[test]
    fn held_capabilities_are_the_legacy_live_antichain() {
        let seeds = test_seeds!();
        let base = seeds.base();
        let test = seeds.test();
        timely::execute(timely::Config::thread(), move |worker| {
            let (data_cap, time_cap) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let ((_data, data_cap), _) = scope.new_unordered_input::<usize>();
                let ((_time, time_cap), _) = scope.new_unordered_input::<usize>();
                (data_cap, time_cap)
            });
            let mut rng = DerivedSeed::new(base).label(test).rng();
            let alphabet = claims_on(16);
            for _ in 0..2_000 {
                let mut inputs = IslandInputs::new(data_cap.clone(), time_cap.clone());
                let mut legacy = Vec::new();
                let mut path = Vec::new();
                for _ in 0..8 {
                    let claim = alphabet[rng.random_range(0..alphabet.len())];
                    claim.apply(&mut inputs);
                    claim.legacy(&mut legacy);
                    path.push(claim);
                    assert_eq!(runs(inputs.settled()), legacy, "settled set after {path:?}");
                    let expected = spelled(live_islands(&legacy));
                    for held in [&inputs.data, &inputs.time] {
                        assert_eq!(spelled(held.iter().map(|c| c.time().clone())), expected, "held after {path:?}");
                    }
                    for tp in 0..18 {
                        let live = !inputs.settled().contains(tp);
                        assert_eq!(inputs.mint_data(tp).is_some(), live, "mint_data({tp}) after {path:?}");
                        assert_eq!(inputs.mint_time(tp).is_some(), live, "mint_time({tp}) after {path:?}");
                    }
                    for lo in 0..18 {
                        for hi in lo..18 {
                            let stamp = TDataTime::covering(lo, hi);
                            let live = (lo..=hi).all(|tp| !inputs.settled().contains(tp));
                            let minted = inputs.mint_time_stamp(&stamp);
                            assert_eq!(minted.is_some(), live, "mint_time_stamp({lo}..={hi}) after {path:?}");
                            if let Some(cap) = minted {
                                assert_eq!(spelled([cap.time().clone()]), spelled([stamp]), "{lo}..={hi}");
                            }
                        }
                    }
                }
            }
        })
        .unwrap();
    }

    /// A claim at `usize::MAX` keeps today's release result: the run is kept
    /// in the settled set but does not move the open tail (the replaced
    /// complement's `hi + 1` wrapped), and the gap below it stays a bounded
    /// stretch that the open tail covers.
    #[test]
    fn a_claim_at_the_top_of_the_domain_keeps_the_tail() {
        let cases: [(&[Claim], &[(usize, usize)], Vec<TDataTime>); 4] = [
            (
                &[Claim::Elapse(MAX, MAX)],
                &[(MAX, MAX)],
                vec![TDataTime::covering(0, MAX - 1), TDataTime::open(0)],
            ),
            (
                &[Claim::Watermark(5), Claim::Elapse(MAX, MAX)],
                &[(0, 4), (MAX, MAX)],
                vec![TDataTime::covering(5, MAX - 1), TDataTime::open(5)],
            ),
            (
                &[Claim::Elapse(MAX, MAX), Claim::Elapse(MAX - 1, MAX - 1)],
                &[(MAX - 1, MAX)],
                vec![TDataTime::covering(0, MAX - 2), TDataTime::open(0)],
            ),
            (
                &[Claim::Elapse(MAX - 1, MAX - 1)],
                &[(MAX - 1, MAX - 1)],
                vec![TDataTime::covering(0, MAX - 2), TDataTime::open(MAX)],
            ),
        ];
        for (claims, settled, live) in cases {
            let mut set = RunSet::new();
            let mut legacy = Vec::new();
            for claim in claims {
                claim.settle(&mut set);
                claim.legacy(&mut legacy);
            }
            assert_eq!(runs(&set), settled, "{claims:?}");
            assert_eq!(legacy, settled, "{claims:?}");
            assert_eq!(spelled(live_antichain(&set)), spelled(live.clone()), "{claims:?}");
            // the replaced complement overflows here: in release it wraps,
            // which is the result pinned above
            #[cfg(not(debug_assertions))]
            assert_eq!(spelled(live_islands(&legacy)), spelled(live), "{claims:?}");
        }
    }
}
