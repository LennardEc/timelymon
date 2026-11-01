//! Sets of time points, interval-compressed: the one value type for every
//! settled set a progress reader keeps (the source's claims, the due index's
//! settled stretches, the SETTLED announcer).
//!
//! A [`RunSet`] is the formal `tpset` (OOOMon/Base.thy:266, a sorted list of
//! distinct time points) stored as its maximal stretches of consecutive time
//! points: sorted, disjoint and non-adjacent [`Run`]s, so each set has exactly
//! one representation. `contains` is `covered` (Base.thy:1046) and
//! `first_absent_from` is `min_unc` (Base.thy:296); `first_absent_from(0)` is
//! `hull_of` (Base.thy:1049).
//!
//! Domain. Time points are `usize` and a run may reach `usize::MAX`: legacy
//! readers spell a drained frontier as `Interval(next, MAX)`, and claim and
//! fact lines can name `MAX`. Every `+ 1` therefore saturates, so `end()` of a
//! set whose last run reaches `MAX` is `MAX` and `first_absent_from(x)` is
//! `MAX` for an `x` covered up to `MAX`, although `MAX` itself is then in the
//! set. A caller that must tell the two apart asks `contains(usize::MAX)`.
//!
//! The invariant (runs sorted, disjoint, non-adjacent, `lo <= hi`) is checked
//! after every `&mut` method in debug builds, in the library's unit tests and
//! under the `checks` feature.

use crate::types::TransmissionRange;

/// A stretch `[lo, hi]` of consecutive time points, both ends included,
/// `lo <= hi`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Run {
    pub lo: usize,
    pub hi: usize,
}

impl Run {
    pub fn new(lo: usize, hi: usize) -> Run {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        assert!(lo <= hi, "run [{lo}, {hi}] is empty");
        Run { lo, hi }
    }

    /// The run of the one time point `tp`.
    pub const fn point(tp: usize) -> Run {
        Run { lo: tp, hi: tp }
    }

    pub fn contains(&self, tp: usize) -> bool {
        self.lo <= tp && tp <= self.hi
    }
}

/// A set of time points as its sorted, disjoint, non-adjacent runs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunSet {
    runs: Vec<Run>,
}

impl RunSet {
    pub fn new() -> RunSet {
        RunSet::default()
    }

    /// Empties the set and keeps its capacity.
    pub fn clear(&mut self) {
        self.runs.clear();
    }

    /// The runs in ascending order.
    pub fn as_slice(&self) -> &[Run] {
        &self.runs
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// Index of the first run with `hi >= tp`, i.e. the only run that can
    /// contain `tp` or lie above it first.
    fn first_reaching(&self, tp: usize) -> usize {
        self.runs.partition_point(|r| r.hi < tp)
    }

    /// Whether `tp` is in the set (formal `covered`).
    pub fn contains(&self, tp: usize) -> bool {
        self.runs.get(self.first_reaching(tp)).is_some_and(|r| r.lo <= tp)
    }

    /// The first run with `hi >= tp`: the run containing `tp`, or else the
    /// lowest run above it.
    pub fn successor(&self, tp: usize) -> Option<Run> {
        self.runs.get(self.first_reaching(tp)).copied()
    }

    /// The highest time point `< x` in the set: the top of the last run
    /// starting below `x`, cut at `x - 1`.
    pub fn last_below(&self, x: usize) -> Option<usize> {
        let starting_below = self.runs.partition_point(|r| r.lo < x);
        starting_below.checked_sub(1).map(|i| self.runs[i].hi.min(x - 1))
    }

    /// The least time point `>= x` that is not in the set (formal `min_unc`),
    /// saturating at `usize::MAX` (see the module doc).
    pub fn first_absent_from(&self, x: usize) -> usize {
        match self.successor(x) {
            Some(r) if r.lo <= x => r.hi.saturating_add(1),
            _ => x,
        }
    }

    /// One past the highest time point in the set, saturating at
    /// `usize::MAX`; 0 when the set is empty.
    pub fn end(&self) -> usize {
        self.runs.last().map_or(0, |r| r.hi.saturating_add(1))
    }

    /// Adds `run`, coalescing every run it overlaps or touches: one binary
    /// search for each end and one splice.
    pub fn insert(&mut self, run: Run) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        assert!(run.lo <= run.hi, "insert of the empty run {run:?}");
        // runs[i..j] overlap or touch `run`
        let i = self.runs.partition_point(|r| r.hi.saturating_add(1) < run.lo);
        let j = self.runs.partition_point(|r| r.lo <= run.hi.saturating_add(1));
        let merged = if i < j {
            Run { lo: run.lo.min(self.runs[i].lo), hi: run.hi.max(self.runs[j - 1].hi) }
        } else {
            run
        };
        self.runs.splice(i..j, std::iter::once(merged));
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
    }

    /// Removes every time point of `run`, the dual of `insert`: one binary
    /// search for each end and one splice, which cuts a run reaching across
    /// either end of `run` there.
    pub fn remove(&mut self, run: Run) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        assert!(run.lo <= run.hi, "remove of the empty run {run:?}");
        // runs[i..j] overlap `run`
        let i = self.first_reaching(run.lo);
        let j = self.runs.partition_point(|r| r.lo <= run.hi);
        if i >= j {
            return;
        }
        let (first, last) = (self.runs[i], self.runs[j - 1]);
        let below = (first.lo < run.lo).then(|| Run { lo: first.lo, hi: run.lo - 1 });
        let above = (last.hi > run.hi).then(|| Run { lo: run.hi + 1, hi: last.hi });
        self.runs.splice(i..j, below.into_iter().chain(above));
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
    }

    /// Adds runs given in ascending order of `lo`, none starting below the
    /// set's last run; they may overlap or touch each other and that run.
    pub fn extend_sorted(&mut self, runs: impl IntoIterator<Item = Run>) {
        for run in runs {
            #[cfg(any(test, debug_assertions, feature = "checks"))]
            {
                assert!(run.lo <= run.hi, "extend_sorted with the empty run {run:?}");
                if let Some(last) = self.runs.last() {
                    assert!(last.lo <= run.lo, "extend_sorted: {run:?} starts below {last:?}");
                }
            }
            match self.runs.last_mut() {
                Some(last) if run.lo <= last.hi.saturating_add(1) => last.hi = last.hi.max(run.hi),
                _ => self.runs.push(run),
            }
        }
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
    }

    /// Removes every time point below `b`: the runs that end below `b` go,
    /// and a run that starts below `b` and reaches it is cut at `b`.
    pub fn remove_below(&mut self, b: usize) {
        let i = self.first_reaching(b);
        self.runs.drain(..i);
        if let Some(first) = self.runs.first_mut() {
            first.lo = first.lo.max(b);
        }
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
    }

    /// `out` becomes `self` minus `other`, walking both run lists once.
    pub fn subtract_into(&self, other: &RunSet, out: &mut RunSet) {
        out.runs.clear();
        let mut cut = other.runs.iter().peekable();
        for &run in &self.runs {
            // `other`'s runs that end below `run` cannot reach any later run either
            while cut.next_if(|c| c.hi < run.lo).is_some() {}
            // the lowest time point of `run` not yet removed, None once all are
            let mut lo = Some(run.lo);
            while let Some(from) = lo {
                let Some(&&c) = cut.peek().filter(|c| c.lo <= run.hi) else {
                    break;
                };
                if c.lo > from {
                    out.runs.push(Run { lo: from, hi: c.lo - 1 });
                }
                if c.hi >= run.hi {
                    // `c` may reach into the next run of `self`: keep it
                    lo = None;
                } else {
                    lo = Some(c.hi + 1);
                    cut.next();
                }
            }
            if let Some(from) = lo {
                out.runs.push(Run { lo: from, hi: run.hi });
            }
        }
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        out.check();
    }

    /// The time points of `[from, to_excl)` that are not in the set, as runs
    /// in ascending order.
    pub fn gaps_in(&self, from: usize, to_excl: usize) -> GapsIn<'_> {
        GapsIn { runs: &self.runs[self.first_reaching(from)..], next: from, to_excl }
    }

    /// The invariant: the runs are sorted, disjoint and non-adjacent, each with
    /// `lo <= hi`.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub fn check(&self) {
        for r in &self.runs {
            assert!(r.lo <= r.hi, "RunSet holds the empty run {r:?}: {:?}", self.runs);
        }
        for w in self.runs.windows(2) {
            assert!(
                w[0].hi < usize::MAX && w[0].hi + 1 < w[1].lo,
                "RunSet runs {:?} and {:?} are unsorted, overlapping or adjacent: {:?}",
                w[0],
                w[1],
                self.runs
            );
        }
    }

    /// Whether every time point of `self` is in `other`. Both are normalised,
    /// so each run of `self` must lie inside one run of `other`.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub fn is_subset_of(&self, other: &RunSet) -> bool {
        let mut cover = other.runs.iter().peekable();
        self.runs.iter().all(|r| {
            while cover.next_if(|c| c.hi < r.lo).is_some() {}
            cover.peek().is_some_and(|c| c.lo <= r.lo && r.hi <= c.hi)
        })
    }
}

/// The time points of a transmitted range as a run
/// (`TransmissionRange::time_points`); the range must hold one.
impl From<&TransmissionRange> for Run {
    fn from(range: &TransmissionRange) -> Run {
        range.time_points().expect("a transmitted range that holds no time point is no run")
    }
}

/// A run as a transmitted range, written by `TransmissionRange::set_range`:
/// one time point is a `Single`, so `-m 1` prints `x` and never `x-x`.
impl From<Run> for TransmissionRange {
    fn from(run: Run) -> TransmissionRange {
        let mut range = TransmissionRange::Single(run.lo);
        range.set_range(run.lo, run.hi);
        range
    }
}

/// The complement of a [`RunSet`] inside `[from, to_excl)`, in ascending
/// order (`RunSet::gaps_in`).
pub struct GapsIn<'a> {
    /// The set's runs with `hi >= next`.
    runs: &'a [Run],
    /// The lowest time point not yet passed.
    next: usize,
    to_excl: usize,
}

impl Iterator for GapsIn<'_> {
    type Item = Run;

    fn next(&mut self) -> Option<Run> {
        while self.next < self.to_excl {
            match self.runs.first() {
                Some(r) if r.lo <= self.next => {
                    // `r` covers `next`
                    if r.hi >= self.to_excl - 1 {
                        self.next = self.to_excl;
                        return None;
                    }
                    self.next = r.hi + 1;
                    self.runs = &self.runs[1..];
                }
                above => {
                    let hi = above.map_or(usize::MAX, |r| r.lo - 1).min(self.to_excl - 1);
                    let gap = Run { lo: self.next, hi };
                    self.next = hi + 1;
                    return Some(gap);
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::{Run, RunSet};
    use std::collections::BTreeSet;

    const MAX: usize = usize::MAX;

    /// The time points of `set`, through the public API only.
    fn points(set: &RunSet) -> BTreeSet<usize> {
        set.as_slice().iter().flat_map(|r| r.lo..=r.hi).collect()
    }

    /// The unique normalised runs of a point set: the expected representation.
    fn runs_of(model: &BTreeSet<usize>) -> Vec<Run> {
        let mut runs: Vec<Run> = Vec::new();
        for &tp in model {
            match runs.last_mut() {
                Some(last) if last.hi + 1 == tp => last.hi = tp,
                _ => runs.push(Run::point(tp)),
            }
        }
        runs
    }

    fn set_of(model: &BTreeSet<usize>) -> RunSet {
        let mut set = RunSet::new();
        set.extend_sorted(runs_of(model));
        set
    }

    /// Every run with both ends in `0..=max`.
    fn all_runs(max: usize) -> Vec<Run> {
        (0..=max).flat_map(|lo| (lo..=max).map(move |hi| Run::new(lo, hi))).collect()
    }

    /// Every set of at most two runs on `0..=max`, as point sets.
    fn sets_of_at_most_two_runs(max: usize) -> Vec<BTreeSet<usize>> {
        let runs = all_runs(max);
        let mut sets = vec![BTreeSet::new()];
        for a in &runs {
            sets.push((a.lo..=a.hi).collect());
            for b in runs.iter().filter(|b| b.lo > a.hi + 1) {
                sets.push((a.lo..=a.hi).chain(b.lo..=b.hi).collect());
            }
        }
        sets
    }

    /// Every query of the set against the model, on `0..=limit`.
    fn assert_queries(set: &RunSet, model: &BTreeSet<usize>, limit: usize) {
        set.check();
        assert_eq!(&points(set), model);
        let runs = runs_of(model);
        assert_eq!(set.as_slice(), runs.as_slice(), "representation of {model:?}");
        assert_eq!(set.is_empty(), model.is_empty());
        assert_eq!(set.end(), model.last().map_or(0, |m| m + 1));
        for x in 0..=limit {
            assert_eq!(set.contains(x), model.contains(&x), "contains({x}) of {model:?}");
            let absent = (x..).find(|y| !model.contains(y)).unwrap();
            assert_eq!(set.first_absent_from(x), absent, "first_absent_from({x}) of {model:?}");
            let succ = runs.iter().find(|r| r.hi >= x).copied();
            assert_eq!(set.successor(x), succ, "successor({x}) of {model:?}");
            let below = model.range(..x).next_back().copied();
            assert_eq!(set.last_below(x), below, "last_below({x}) of {model:?}");
        }
    }

    /// Every sequence of at most three inserts over the 36 runs on 0..=7
    /// (47,989 sequences, walked as a prefix-shared tree): representation and
    /// every query equal to a `BTreeSet` model after each insert.
    #[test]
    fn insert_sequences_match_the_point_model() {
        let runs = all_runs(7);
        assert_eq!(runs.len(), 36);
        fn walk(set: &RunSet, model: &BTreeSet<usize>, runs: &[Run], depth: usize, seen: &mut usize) {
            *seen += 1;
            assert_queries(set, model, 9);
            if depth == 3 {
                return;
            }
            for &r in runs {
                let mut set = set.clone();
                let mut model = model.clone();
                set.insert(r);
                model.extend(r.lo..=r.hi);
                walk(&set, &model, runs, depth + 1, seen);
            }
        }
        let mut seen = 0;
        walk(&RunSet::new(), &BTreeSet::new(), &runs, 0, &mut seen);
        assert_eq!(seen, 1 + 36 + 36 * 36 + 36 * 36 * 36);
    }

    /// `subtract_into` and `is_subset_of` over all 163 x 163 = 26,569 pairs of
    /// sets with at most two runs on 0..=7.
    #[test]
    fn subtract_and_subset_match_the_point_model() {
        let sets = sets_of_at_most_two_runs(7);
        assert_eq!(sets.len(), 163);
        let built: Vec<RunSet> = sets.iter().map(set_of).collect();
        let mut out = RunSet::new();
        // a non-empty `out` must be overwritten, not appended to
        out.insert(Run::new(20, 30));
        for (a, sa) in sets.iter().zip(&built) {
            for (b, sb) in sets.iter().zip(&built) {
                sa.subtract_into(sb, &mut out);
                let expected: BTreeSet<usize> = a.difference(b).copied().collect();
                assert_eq!(out.as_slice(), runs_of(&expected).as_slice(), "{a:?} - {b:?}");
                assert_eq!(sa.is_subset_of(sb), a.is_subset(b), "{a:?} <= {b:?}");
            }
        }
    }

    /// `gaps_in(from, to)` for every from, to in 0..=9 over the 163 sets.
    #[test]
    fn gaps_match_the_point_model() {
        for model in sets_of_at_most_two_runs(7) {
            let set = set_of(&model);
            for from in 0..=9 {
                for to in 0..=9 {
                    let gaps: Vec<Run> = set.gaps_in(from, to).collect();
                    let expected: BTreeSet<usize> = (from..to).filter(|x| !model.contains(x)).collect();
                    assert_eq!(gaps, runs_of(&expected), "gaps_in({from}, {to}) of {model:?}");
                }
            }
        }
    }

    /// `extend_sorted` onto each of the 163 sets with every ascending
    /// sequence of at most two runs on 0..=8 that starts at or above the
    /// set's last run, overlapping, touching and repeated runs included.
    #[test]
    fn extend_sorted_matches_the_point_model() {
        let runs = all_runs(8);
        for model in sets_of_at_most_two_runs(7) {
            let base = set_of(&model);
            let floor = base.as_slice().last().map_or(0, |r| r.lo);
            let mut unchanged = base.clone();
            unchanged.extend_sorted([]);
            assert_eq!(unchanged, base);
            for &a in runs.iter().filter(|a| a.lo >= floor) {
                let mut one = base.clone();
                one.extend_sorted([a]);
                let mut expected = model.clone();
                expected.extend(a.lo..=a.hi);
                assert_queries(&one, &expected, 10);
                for &b in runs.iter().filter(|b| b.lo >= a.lo) {
                    let mut two = base.clone();
                    two.extend_sorted([a, b]);
                    let mut expected = expected.clone();
                    expected.extend(b.lo..=b.hi);
                    assert_queries(&two, &expected, 10);
                }
            }
        }
    }

    /// `remove_below(x)` for every bound x in 0..=9 over the 163 sets with at
    /// most two runs on 0..=7: representation and every query equal to the
    /// model cut at x. At the top of the domain the bound `usize::MAX` keeps
    /// the time point `usize::MAX`.
    #[test]
    fn point_queries_and_removals_match_the_point_model() {
        for model in sets_of_at_most_two_runs(7) {
            let set = set_of(&model);
            for x in 0..=9 {
                let mut cut = set.clone();
                cut.remove_below(x);
                let kept: BTreeSet<usize> = model.range(x..).copied().collect();
                assert_queries(&cut, &kept, 10);
            }
        }
        let mut top = RunSet::new();
        top.extend_sorted([Run::new(0, 4), Run::new(MAX - 2, MAX)]);
        let mut cut = top.clone();
        cut.remove_below(5);
        assert_eq!(cut.as_slice(), [Run::new(MAX - 2, MAX)]);
        top.remove_below(MAX - 1);
        assert_eq!(top.as_slice(), [Run::new(MAX - 1, MAX)]);
        top.remove_below(MAX);
        assert_eq!(top.as_slice(), [Run::point(MAX)]);
        top.remove_below(MAX);
        assert_eq!(top.as_slice(), [Run::point(MAX)]);
        let mut below_top = RunSet::new();
        below_top.insert(Run::new(MAX - 2, MAX - 1));
        below_top.remove_below(MAX);
        assert!(below_top.is_empty());
    }

    /// A run of one time point is a `Single`, a longer one a `Multiple`; a
    /// transmitted range comes back as itself once it is written that way.
    #[test]
    fn runs_convert_to_and_from_transmitted_ranges() {
        use crate::types::TransmissionRange::{self, Multiple, Single};
        assert_eq!(Run::from(&Single(4)), Run::point(4));
        assert_eq!(Run::from(&Multiple(2, 9)), Run::new(2, 9));
        assert_eq!(Run::from(&Multiple(4, 4)), Run::point(4));
        assert_eq!(TransmissionRange::from(Run::point(7)), Single(7));
        assert_eq!(TransmissionRange::from(Run::new(7, 8)), Multiple(7, 8));
        assert_eq!(TransmissionRange::from(Run::new(0, MAX)), Multiple(0, MAX));
        assert_eq!(TransmissionRange::from(Run::point(MAX)), Single(MAX));
        assert_eq!(TransmissionRange::from(Run::point(7)).stringify(), "7");
        for run in all_runs(5) {
            let range = TransmissionRange::from(run);
            assert_eq!(Run::from(&range), run);
            assert_eq!(TransmissionRange::from(Run::from(&range)), range);
        }
    }

    /// A transmitted range holds the time points from its start to its end, a
    /// reversed one none; flattening and iterating a range walk exactly those.
    #[test]
    fn a_transmitted_range_holds_the_time_points_from_its_start_to_its_end() {
        use crate::types::flatten_transmission_ranges;
        use crate::types::TransmissionRange::{Multiple, Single};
        assert_eq!(Single(MAX).time_points(), Some(Run::point(MAX)));
        for lo in 0..6 {
            let mut ranges = vec![Single(lo)];
            ranges.extend((0..6).map(|hi| Multiple(lo, hi)));
            for range in ranges {
                let held = (lo <= range.end()).then(|| Run::new(lo, range.end()));
                let points: Vec<usize> = (lo..=range.end()).collect();
                assert_eq!(range.time_points(), held, "{range:?}");
                assert_eq!(flatten_transmission_ranges(vec![range.clone()]), points, "{range:?}");
                assert_eq!(range.points().collect::<Vec<_>>(), points, "{range:?}");
            }
        }
    }

    /// `remove` is the inverse of `insert`: random inserts and removes of runs
    /// on 0..40, the top of the domain included, against a point model, with
    /// the invariant and every query checked after each.
    #[test]
    fn remove_is_the_inverse_of_insert() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        for _ in 0..2_000 {
            let (mut set, mut model) = (RunSet::new(), BTreeSet::new());
            for _ in 0..12 {
                let lo = next(40);
                let run = Run::new(lo, lo + next(6));
                if next(3) == 0 {
                    set.insert(run);
                    model.extend(run.lo..=run.hi);
                } else {
                    set.remove(run);
                    for tp in run.lo..=run.hi {
                        model.remove(&tp);
                    }
                }
                assert_queries(&set, &model, 48);
            }
        }
        // a run of every point, then each removed: back to the empty set
        let mut set = RunSet::new();
        set.insert(Run::new(0, 9));
        for tp in [4, 0, 9, 5, 1, 8, 2, 7, 3, 6] {
            set.remove(Run::point(tp));
        }
        assert!(set.is_empty());
        let mut top = RunSet::new();
        top.insert(Run::new(MAX - 3, MAX));
        top.remove(Run::new(MAX - 1, MAX - 1));
        assert_eq!(top.as_slice(), [Run::new(MAX - 3, MAX - 2), Run::point(MAX)]);
        top.remove(Run::new(MAX - 2, MAX));
        assert_eq!(top.as_slice(), [Run::point(MAX - 3)]);
    }

    #[test]
    #[should_panic(expected = "starts below")]
    fn extend_sorted_refuses_a_run_below_the_last() {
        let mut set = RunSet::new();
        set.extend_sorted([Run::new(5, 6), Run::new(2, 3)]);
    }

    #[test]
    fn clear_keeps_the_capacity() {
        let mut set = RunSet::new();
        set.extend_sorted([Run::new(0, 1), Run::new(3, 4), Run::new(6, 7)]);
        let capacity = set.runs.capacity();
        set.clear();
        assert!(set.is_empty());
        assert_eq!(set.runs.capacity(), capacity);
    }

    /// Runs that reach `usize::MAX`: every `+ 1` saturates.
    #[test]
    fn runs_at_the_top_of_the_domain() {
        let mut set = RunSet::new();
        set.insert(Run::new(0, 4));
        set.insert(Run::point(MAX));
        assert_eq!(set.as_slice(), [Run::new(0, 4), Run::point(MAX)]);
        assert_eq!(set.end(), MAX);
        assert!(set.contains(MAX) && !set.contains(MAX - 1));
        assert_eq!(set.first_absent_from(MAX - 1), MAX - 1);
        assert_eq!(set.first_absent_from(MAX), MAX);
        assert_eq!(set.successor(5), Some(Run::point(MAX)));
        assert_eq!(set.last_below(MAX), Some(4));
        assert_eq!(set.last_below(0), None);
        assert_eq!(set.gaps_in(0, MAX).collect::<Vec<_>>(), [Run::new(5, MAX - 1)]);
        assert_eq!(set.gaps_in(MAX - 3, MAX).collect::<Vec<_>>(), [Run::new(MAX - 3, MAX - 1)]);
        set.insert(Run::point(MAX - 1));
        assert_eq!(set.as_slice(), [Run::new(0, 4), Run::new(MAX - 1, MAX)]);
        assert_eq!(set.first_absent_from(MAX - 1), MAX);
        assert_eq!(set.gaps_in(0, MAX).collect::<Vec<_>>(), [Run::new(5, MAX - 2)]);
        // touching MAX - 2 from below coalesces with a run that ends at MAX
        set.insert(Run::new(5, MAX - 2));
        assert_eq!(set.as_slice(), [Run::new(0, MAX)]);
        assert_eq!(set.gaps_in(0, MAX).count(), 0);

        let mut top = RunSet::new();
        top.extend_sorted([Run::new(MAX - 1, MAX - 1), Run::new(MAX, MAX), Run::new(MAX, MAX)]);
        assert_eq!(top.as_slice(), [Run::new(MAX - 1, MAX)]);

        let mut out = RunSet::new();
        let full = {
            let mut s = RunSet::new();
            s.insert(Run::new(0, MAX));
            s
        };
        let point_max = {
            let mut s = RunSet::new();
            s.insert(Run::point(MAX));
            s
        };
        full.subtract_into(&point_max, &mut out);
        assert_eq!(out.as_slice(), [Run::new(0, MAX - 1)]);
        top.subtract_into(&point_max, &mut out);
        assert_eq!(out.as_slice(), [Run::point(MAX - 1)]);
        point_max.subtract_into(&full, &mut out);
        assert!(out.is_empty());
        top.subtract_into(&RunSet::new(), &mut out);
        assert_eq!(out.as_slice(), top.as_slice());
        assert!(point_max.is_subset_of(&full) && point_max.is_subset_of(&top));
        assert!(!full.is_subset_of(&top));
    }
}
