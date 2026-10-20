//! Inserting the betas of transmitted ranges a run of betas at a time.
//!
//! An operator receives its operand's verdicts as ranges of time points. A
//! structure's per-point insert takes one beta ([`RangeInsert::insert_one`]);
//! the driver here ([`insert_ranges`]) takes whole ranges and hands the
//! structure either one beta, as the per-point insert takes it, or a run of
//! betas that the per-point insert would treat alike, in one step. Which runs
//! are alike is the structure's own rule ([`RangeInsert::run_from`]); by
//! default there are none, and every beta goes in on its own, which is the
//! per-point path ([`PerPoint`]).
//!
//! The rule every structure keeps: inserting ranges through the driver leaves
//! the same state, and emits every position as often, as inserting their time
//! points one by one, ascending, ranges in order. An alike run may always end
//! earlier than it could: that costs time, never a verdict.

use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::types::TransmissionRange;
use std::ops::Range;

/// What every beta of an alike run does when the per-point insert takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AlikeKind {
    /// It extends one run of the structure's run list, the one at index `at`,
    /// and touches no other run.
    Extend { at: usize },
    /// It waits for a timestamp or an alpha.
    Park,
    /// It can hold at no position.
    Drop,
    /// It changes only what the beta right after the run sets again.
    Skip,
}

/// A run of betas that the per-point insert treats alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Alike {
    pub betas: Run,
    pub kind: AlikeKind,
}

/// A structure that takes a range of betas an alike run at a time.
///
/// Between two alike runs the per-point insert takes one beta.
pub(crate) trait RangeInsert {
    /// The beta at `tp`, as the per-point insert takes it.
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>>;

    /// The longest run of betas that starts at `from`, ends at `to` at the
    /// latest and that the per-point insert would treat alike, or `None` when
    /// the beta at `from` goes in on its own. By default every beta goes in
    /// on its own.
    fn run_from(&mut self, _from: usize, _to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
        None
    }

    /// The betas of an alike run that `run_from` returned. By default they go
    /// in one by one, which every alike run equals.
    fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        let Run { lo, hi } = a.betas;
        (lo..=hi).flat_map(|tp| self.insert_one(tp, obs)).collect()
    }

    /// Checks, before `insert_alike` takes it, that the run holds what its
    /// kind says on the state reached so far; a structure with range rules
    /// re-derives the per-point branch of its first and last beta here.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_alike(&mut self, _a: &Alike, _obs: &mut ObservationSequence) {}
}

/// The first time point that `insert_ranges` inserts for `ranges`.
pub(crate) fn first_time_point(ranges: &[TransmissionRange]) -> Option<usize> {
    ranges.iter().find_map(TransmissionRange::time_points).map(|r| r.lo)
}

/// The positions the betas of `ranges` emit when inserted as the per-point
/// insert takes them, one by one, ascending, ranges in order. A `Single` goes
/// straight to `insert_one`; the time points of a `Multiple`
/// (`TransmissionRange::time_points`, which `flatten_transmission_ranges`
/// walks too) are walked upwards, an alike run or a beta at a time.
pub(crate) fn insert_ranges<S: RangeInsert + ?Sized>(
    s: &mut S,
    ranges: &[TransmissionRange],
    obs: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if let [TransmissionRange::Single(tp)] = ranges {
        return s.insert_one(*tp, obs);
    }
    let mut out = Vec::new();
    for range in ranges {
        match *range {
            TransmissionRange::Single(tp) => out.extend(s.insert_one(tp, obs)),
            TransmissionRange::Multiple(..) => {
                if let Some(betas) = range.time_points() {
                    walk_range(s, betas, obs, &mut out);
                }
            }
        }
    }
    out
}

/// The betas in the run `betas`, upwards, an alike run or a beta at a time.
fn walk_range<S: RangeInsert + ?Sized>(
    s: &mut S,
    betas: Run,
    obs: &mut ObservationSequence,
    out: &mut Vec<Range<usize>>,
) {
    let Run { lo, hi } = betas;
    let mut at = lo;
    loop {
        // the last beta this step inserts
        let reached = match s.run_from(at, hi, obs) {
            Some(alike) => {
                let last = alike.betas.hi;
                #[cfg(any(test, debug_assertions, feature = "checks"))]
                {
                    assert!(
                        alike.betas.lo == at && last <= hi,
                        "alike run {alike:?} does not start at {at} inside [{lo}, {hi}]"
                    );
                    s.check_alike(&alike, obs);
                }
                out.extend(s.insert_alike(alike, obs));
                last
            }
            None => {
                out.extend(s.insert_one(at, obs));
                at
            }
        };
        if reached == hi {
            return;
        }
        at = reached + 1;
    }
}

/// A per-point insert as a [`RangeInsert`] that knows no alike runs: every
/// beta goes in on its own. The family traits' `insert_betas` run their
/// per-point insert through it until a structure has range rules of its own.
pub(crate) struct PerPoint<F>(pub(crate) F);

impl<F: FnMut(usize, &mut ObservationSequence) -> Vec<Range<usize>>> RangeInsert for PerPoint<F> {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.0)(tp, obs)
    }
}

/// The positions of `out`, each with how often it was emitted: a range
/// insert must emit them as the per-point insert does, as a multiset.
#[cfg(test)]
pub(crate) fn emitted_multiset(out: &[Range<usize>]) -> std::collections::BTreeMap<usize, usize> {
    let mut m = std::collections::BTreeMap::new();
    for t in out.iter().flat_map(|r| r.clone()) {
        *m.entry(t).or_insert(0) += 1;
    }
    m
}

#[cfg(test)]
mod tests {
    //! The driver against model structures whose alike runs are found by
    //! brute force: every beta on its own, maximal alike runs, and alike runs
    //! cut at random points must all equal the per-point path, state and
    //! emitted multiset.
    use super::*;
    use crate::core::run::RunSet;
    use crate::operators::data_structures::observation_sequence::TimeSeq;
    use crate::operators::data_structures::runs::parked::Parked;
    use crate::types::TransmissionRange::{Multiple, Single};
    use std::collections::BTreeMap;

    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// What the model does with a beta.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Fate {
        /// It covers the positions `[x, y]`.
        Place(usize, usize),
        Park,
        Drop,
    }

    /// How the models' `run_from` answers.
    #[derive(Clone, Copy, Debug)]
    enum Runs {
        None,
        Maximal,
        /// Maximal, then cut at a random length.
        Cut(u64),
    }

    /// A structure with runs of covered positions, a parked list and a fold:
    /// a placed beta adds its positions and emits the ones not yet covered,
    /// a parked beta waits, a dropped beta only moves the fold. Its alike
    /// runs are runs of parked or of dropped betas.
    #[derive(Clone)]
    struct Model {
        fates: BTreeMap<usize, Fate>,
        covered: RunSet,
        parked: Parked,
        highest_beta: Option<usize>,
        runs: Runs,
        /// Betas taken in Park or Drop runs of more than one.
        aside: usize,
        /// Betas taken in Extend runs of more than one.
        extended: usize,
    }

    impl Model {
        fn fate(&self, tp: usize) -> Fate {
            self.fates.get(&tp).copied().unwrap_or(Fate::Drop)
        }

        fn state(&self) -> (Vec<Run>, Parked, Option<usize>) {
            (self.covered.as_slice().to_vec(), self.parked.clone(), self.highest_beta)
        }

        fn fold(&mut self, hi: usize) {
            self.highest_beta = Some(self.highest_beta.map_or(hi, |h| h.max(hi)));
        }

        /// `last`, or a random point of `from..=last` when the runs are cut.
        fn cut(&self, from: usize, last: usize, salt: u64) -> usize {
            match self.runs {
                Runs::Cut(seed) => from + Lcg(seed ^ salt).below(last - from + 1),
                _ => last,
            }
        }
    }

    impl RangeInsert for Model {
        fn insert_one(&mut self, tp: usize, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            self.fold(tp);
            match self.fate(tp) {
                Fate::Place(x, y) => {
                    let new: Vec<Range<usize>> = self.covered.gaps_in(x, y + 1).map(|r| r.lo..r.hi + 1).collect();
                    self.covered.insert(Run::new(x, y));
                    new
                }
                Fate::Park => {
                    self.parked.park(Run::point(tp), ());
                    vec![]
                }
                Fate::Drop => vec![],
            }
        }

        fn run_from(&mut self, from: usize, to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
            let kind = match self.fate(from) {
                Fate::Park => AlikeKind::Park,
                Fate::Drop => AlikeKind::Drop,
                Fate::Place(..) => return None,
            };
            if let Runs::None = self.runs {
                return None;
            }
            let mut last = from;
            while last < to && self.fate(last + 1) == self.fate(from) {
                last += 1;
            }
            let last = self.cut(from, last, from as u64);
            Some(Alike { betas: Run::new(from, last), kind })
        }

        fn insert_alike(&mut self, a: Alike, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            let Run { lo, hi } = a.betas;
            if hi > lo {
                self.aside += hi - lo + 1;
            }
            self.fold(hi);
            match a.kind {
                AlikeKind::Park => self.parked.park(a.betas, ()),
                AlikeKind::Drop => {}
                AlikeKind::Extend { .. } | AlikeKind::Skip => unreachable!("the model finds no {a:?}"),
            }
            vec![]
        }
    }

    /// The model with Extend runs too: placed betas whose positions extend
    /// one covered run, each starting inside the run as the betas before it
    /// left it and none reaching the next run, go in as one extension of
    /// that run.
    struct ExtendModel(Model);

    impl ExtendModel {
        /// The index of the covered run that the beta at `from` extends
        /// alone, and the last beta up to `to` until which the betas extend
        /// only that run: each covers positions that start inside the run, as
        /// the betas before it left it, or right after it, and stay below the
        /// next run.
        fn extension_from(&self, from: usize, to: usize) -> Option<(usize, usize)> {
            let Fate::Place(x, y) = self.0.fate(from) else { return None };
            let runs = self.0.covered.as_slice();
            let at = runs.partition_point(|r| r.hi.saturating_add(1) < x);
            let run = *runs.get(at)?;
            let next = runs.get(at + 1).map(|r| r.lo);
            let extends = |top: usize, (x, y): (usize, usize)| {
                run.lo <= x && x <= top.saturating_add(1) && next.map_or(true, |n| y.saturating_add(1) < n)
            };
            if !extends(run.hi, (x, y)) {
                return None;
            }
            let mut top = run.hi.max(y);
            let mut last = from;
            while last < to {
                let Fate::Place(x, y) = self.0.fate(last + 1) else { break };
                if !extends(top, (x, y)) {
                    break;
                }
                top = top.max(y);
                last += 1;
            }
            Some((at, last))
        }
    }

    impl RangeInsert for ExtendModel {
        fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            self.0.insert_one(tp, obs)
        }

        fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
            if let Runs::None = self.0.runs {
                return None;
            }
            let Some((at, last)) = self.extension_from(from, to) else {
                return self.0.run_from(from, to, obs);
            };
            let last = self.0.cut(from, last, (from as u64).rotate_left(7));
            Some(Alike { betas: Run::new(from, last), kind: AlikeKind::Extend { at } })
        }

        fn insert_alike(&mut self, a: Alike, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
            let AlikeKind::Extend { at } = a.kind else {
                return self.0.insert_alike(a, obs);
            };
            // one step: the run at `at` takes the highest position the betas
            // cover, and the positions above its old end are new
            let Run { lo, hi } = a.betas;
            if hi > lo {
                self.0.extended += hi - lo + 1;
            }
            let y = (lo..=hi)
                .map(|tp| match self.0.fate(tp) {
                    Fate::Place(_, y) => y,
                    fate => unreachable!("an Extend run over {fate:?}"),
                })
                .max()
                .unwrap();
            self.0.fold(hi);
            let run = self.0.covered.as_slice()[at];
            if y <= run.hi {
                return vec![];
            }
            self.0.covered.insert(Run::new(run.lo, y));
            vec![run.hi + 1..y + 1]
        }

        fn check_alike(&mut self, a: &Alike, _obs: &mut ObservationSequence) {
            if let AlikeKind::Extend { at } = a.kind {
                assert_eq!(
                    self.extension_from(a.betas.lo, a.betas.hi),
                    Some((at, a.betas.hi)),
                    "{a:?} is not an extension of one run"
                );
            }
        }
    }

    /// A random fate table on 0..n: runs of placed betas whose windows move
    /// with them, parked and dropped runs, and some scattered windows.
    fn fates(rng: &mut Lcg, n: usize) -> BTreeMap<usize, Fate> {
        let mut fates = BTreeMap::new();
        let mut t = 0;
        while t < n {
            let len = 1 + rng.below(5);
            let kind = rng.below(4);
            let base = rng.below(3);
            for k in 0..len.min(n - t) {
                let tp = t + k;
                let fate = match kind {
                    0 => Fate::Park,
                    1 => Fate::Drop,
                    2 => Fate::Place(tp + base, tp + base + rng.below(3)),
                    _ => {
                        let x = rng.below(n + 4);
                        Fate::Place(x, x + rng.below(4))
                    }
                };
                fates.insert(tp, fate);
            }
            t += len;
        }
        fates
    }

    fn ranges(rng: &mut Lcg, n: usize) -> Vec<TransmissionRange> {
        (0..1 + rng.below(3))
            .map(|_| {
                let lo = rng.below(n);
                let hi = lo + rng.below(n - lo);
                if lo == hi && rng.below(2) == 0 {
                    Single(lo)
                } else {
                    Multiple(lo, hi)
                }
            })
            .collect()
    }

    #[test]
    fn stretches_of_every_length_equal_the_per_point_path() {
        let mut obs = ObservationSequence::init();
        // betas taken in alike runs of more than one: parked or dropped, and
        // placed
        let (mut aside, mut placed) = (0, 0);
        for seed in 0..4000u64 {
            let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 4 + rng.below(14);
            let base = Model {
                fates: fates(&mut rng, n),
                covered: RunSet::new(),
                parked: Parked::new(),
                highest_beta: None,
                runs: Runs::None,
                aside: 0,
                extended: 0,
            };
            // earlier betas, one by one
            let mut start = base.clone();
            for _ in 0..rng.below(4) {
                let tp = rng.below(n);
                start.insert_one(tp, &mut obs);
            }
            let script: Vec<Vec<TransmissionRange>> = (0..1 + rng.below(3)).map(|_| ranges(&mut rng, n)).collect();
            // the reference: each time point on its own, ranges in order,
            // each range ascending
            let mut reference = start.clone();
            let mut want = Vec::new();
            for record in &script {
                for range in record {
                    for tp in range.start()..=range.end() {
                        want.extend(reference.insert_one(tp, &mut obs));
                    }
                }
            }
            for runs in [Runs::None, Runs::Maximal, Runs::Cut(seed)] {
                let mut model = start.clone();
                model.runs = runs;
                let mut extend = ExtendModel(start.clone());
                extend.0.runs = runs;
                let (mut got, mut got_extend) = (Vec::new(), Vec::new());
                for record in &script {
                    got.extend(insert_ranges(&mut model, record, &mut obs));
                    got_extend.extend(insert_ranges(&mut extend, record, &mut obs));
                }
                let ctx = format!("seed {seed}, {runs:?}, script {script:?}");
                assert_eq!(model.state(), reference.state(), "state: {ctx}");
                assert_eq!(emitted_multiset(&got), emitted_multiset(&want), "emitted: {ctx}");
                assert_eq!(extend.0.state(), reference.state(), "state with extensions: {ctx}");
                assert_eq!(emitted_multiset(&got_extend), emitted_multiset(&want), "emitted with extensions: {ctx}");
                if let Runs::None = runs {
                    // the per-point path emits the same vector, in order
                    assert_eq!(got, want, "per-point vector: {ctx}");
                    assert_eq!(got_extend, want, "per-point vector: {ctx}");
                    assert_eq!(model.aside + extend.0.aside + extend.0.extended, 0, "{ctx}");
                }
                aside += model.aside;
                placed += extend.0.extended;
            }
        }
        assert!(aside > 10_000 && placed > 10_000, "betas in alike runs: {aside} parked or dropped, {placed} placed");
    }

    /// A single time point goes straight to `insert_one`; the first time
    /// point of the ranges is the first the driver inserts.
    #[test]
    fn singles_and_first_time_points() {
        let mut obs = ObservationSequence::init();
        let mut seen = Vec::new();
        let out = insert_ranges(
            &mut PerPoint(|tp, _: &mut ObservationSequence| {
                seen.push(tp);
                vec![tp..tp + 1]
            }),
            &[Single(3), Multiple(5, 7), Single(1)],
            &mut obs,
        );
        assert_eq!(seen, [3, 5, 6, 7, 1]);
        assert_eq!(out, [3..4, 5..6, 6..7, 7..8, 1..2]);
        assert_eq!(first_time_point(&[Multiple(4, 6), Single(1)]), Some(4));
        assert_eq!(first_time_point(&[Multiple(6, 4), Single(1)]), Some(1));
        assert_eq!(first_time_point(&[]), None);
        assert_eq!(first_time_point(&[Single(usize::MAX)]), Some(usize::MAX));
    }

    /// A range ending at `usize::MAX` holds no beta in a build without
    /// overflow checks (`TransmissionRange::time_points`), as
    /// `flatten_transmission_ranges` gives.
    #[cfg(not(debug_assertions))]
    #[test]
    fn a_range_to_the_top_of_the_domain_holds_no_beta_as_flatten_gives() {
        let mut obs = ObservationSequence::init();
        let ranges = vec![Multiple(5, usize::MAX), Single(usize::MAX)];
        let mut seen = Vec::new();
        insert_ranges(
            &mut PerPoint(|tp, _: &mut ObservationSequence| {
                seen.push(tp);
                vec![]
            }),
            &ranges,
            &mut obs,
        );
        assert_eq!(seen, crate::types::flatten_transmission_ranges(ranges.clone()));
        assert_eq!(first_time_point(&ranges), Some(usize::MAX));
    }
}
