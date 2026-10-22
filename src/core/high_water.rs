//! The end of stream an operator reads from the time points its inputs
//! delivered, and the folds of an optional lowest or highest value.
//!
//! An operator's end of stream lies one past the highest time point that
//! the inputs it reads have delivered (`HighWater::eos`, 0 before the first).
//! Which inputs those are, and which time point of a record counts, is the
//! operator's rule; the source type `S` of a [`HighWater<S>`] names it, so
//! two trackers fed from different inputs are different types and a time-fed
//! end of stream cannot stand in for a data-fed one.
//!
//! A source reads its time points in one of two ways:
//! - a [`NamedSource`] reads them as the trace's domain does
//!   (`TraceDomain::reach`): `usize::MAX`, the stamp of the open element,
//!   never joins, since the open element is read as live from there on;
//! - a [`FoldedSource`] folds in every value it is given, `usize::MAX`
//!   included, after which `eos` overflows.
//!
//! Each site keeps its own read: `eos()`, or its own rule on `highest()`,
//! such as a ceiling `highest().unwrap_or(0)`, a sweep's cut
//! `highest().unwrap_or(0) + 1` (1 before anything was seen), or the
//! `Option` itself.

use std::fmt;
use std::marker::PhantomData;

/// The end of stream of the erosion cuts: once nothing is live, everything
/// up to the top of the domain is settled. Each consumer keeps its own end
/// of stream; the erosions of the future aggregations (`eventually_agg`,
/// `until_agg`) read a finite one, the end of stream of their rule floors.
pub const EOS_UNBOUNDED: usize = usize::MAX;

/// Where the time points of a [`HighWater`] come from.
pub trait EosSource: 'static {}

/// A source whose time points are read as time points of the trace:
/// `usize::MAX`, the open element's stamp, never joins
/// (`TraceDomain::reach`).
pub trait NamedSource: EosSource {}

/// A source whose values are folded in as plain numbers, `usize::MAX`
/// included.
pub trait FoldedSource: EosSource {}

/// The time messages: each names the time points of its range.
pub enum TimeInput {}

/// Every time point of the ranges of the operands' records (NOT UNTIL).
pub enum DataInputs {}

/// The ranges of the time messages and the lowest time point of each
/// operand's stamp (NOT SINCE).
pub enum AllInputs {}

/// The lowest time point of each stamp an anti-join is notified of (by a
/// `StampNotifier`, or by timely's `FrontierNotificator` in the anti-joins on
/// a LETPAST cycle).
pub enum StampLows {}

/// The highest end of each batch the operator emits (the cross products).
pub enum EmittedHighs {}

/// The upper bound of each stamp registered (the due index).
pub enum RegisteredStamps {}

impl EosSource for TimeInput {}
impl EosSource for DataInputs {}
impl EosSource for AllInputs {}
impl EosSource for StampLows {}
impl EosSource for EmittedHighs {}
impl EosSource for RegisteredStamps {}
impl NamedSource for TimeInput {}
impl NamedSource for DataInputs {}
impl NamedSource for AllInputs {}
impl FoldedSource for StampLows {}
impl FoldedSource for EmittedHighs {}
impl FoldedSource for RegisteredStamps {}

/// The highest time point a source delivered, and the end of stream read
/// from it. It only moves up.
pub struct HighWater<S: EosSource> {
    max: Option<usize>,
    _src: PhantomData<S>,
}

// Written by hand: a derive would ask the source types, which have no
// values, for the same traits.
impl<S: EosSource> Default for HighWater<S> {
    fn default() -> Self {
        HighWater { max: None, _src: PhantomData }
    }
}

impl<S: EosSource> Clone for HighWater<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: EosSource> Copy for HighWater<S> {}

impl<S: EosSource> fmt::Debug for HighWater<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("HighWater").field(&self.max).finish()
    }
}

impl<S: EosSource> HighWater<S> {
    /// The highest time point delivered so far; `None` before the first.
    pub fn highest(&self) -> Option<usize> {
        self.max
    }

    /// The end of stream: one past the highest time point delivered, 0
    /// before the first.
    pub fn eos(&self) -> usize {
        self.max.map_or(0, |m| m + 1)
    }
}

impl<S: NamedSource> HighWater<S> {
    /// The source names `tp`. `usize::MAX` never joins: it is the stamp of
    /// the open element, read as live from there on.
    pub fn name(&mut self, tp: usize) {
        if tp != usize::MAX {
            self.max = fold_max(self.max, tp);
        }
    }

    /// The source names every time point of `lo..=hi`; debug builds check
    /// that the range is not reversed and ends below `usize::MAX`. Release
    /// builds read a range that ends at `usize::MAX` as the trace's domain
    /// does: the first range named is taken whole, so it raises the highest
    /// time point to `usize::MAX`, and a later one is named by its two ends,
    /// so only `lo` joins.
    pub fn name_range(&mut self, lo: usize, hi: usize) {
        debug_assert!(
            lo <= hi && hi < usize::MAX,
            "a named range {lo}..={hi} is reversed or ends at the open element's stamp"
        );
        if self.max.is_none() {
            self.max = Some(hi);
        } else {
            self.name(lo);
            self.name(hi);
        }
    }
}

impl<S: FoldedSource> HighWater<S> {
    /// The source delivers `tp`, folded in as a plain number: `usize::MAX`
    /// too, after which `eos` overflows.
    pub fn observe(&mut self, tp: usize) {
        self.max = fold_max(self.max, tp);
    }
}

/// `o` with `v` folded in as a maximum: `v` when `o` is `None`.
#[inline]
pub fn fold_max(o: Option<usize>, v: usize) -> Option<usize> {
    Some(o.map_or(v, |m| m.max(v)))
}

/// `o` with `v` folded in as a minimum: `v` when `o` is `None`.
#[inline]
pub fn fold_min(o: Option<usize>, v: usize) -> Option<usize> {
    Some(o.map_or(v, |m| m.min(v)))
}

/// The lower of two optional values, a missing one ignored: `None` only
/// when both are missing.
#[inline]
pub fn min_present(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (x, None) => x,
        (None, y) => y,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::legacy::{option_max, option_min, option_pair_min};
    use crate::progress::trace_domain::TraceDomain;

    const MAX: usize = usize::MAX;
    const VALUES: [usize; 6] = [0, 1, 2, 5, MAX - 1, MAX];

    #[derive(Clone, Copy, Debug)]
    enum Named {
        Point(usize),
        Range(usize, usize),
    }

    /// `name` of every value and `name_range` of every `lo <= hi` among
    /// them. Debug builds leave out the ranges that end at `usize::MAX`,
    /// which both the trace's domain and `HighWater` refuse there.
    fn named_ops() -> Vec<Named> {
        let mut ops: Vec<Named> = VALUES.iter().map(|&tp| Named::Point(tp)).collect();
        for (i, &lo) in VALUES.iter().enumerate() {
            for &hi in &VALUES[i..] {
                if !(cfg!(debug_assertions) && hi == MAX) {
                    ops.push(Named::Range(lo, hi));
                }
            }
        }
        ops
    }

    /// The number of sequences of at most four of `n` operations.
    fn sequences(n: usize) -> usize {
        (0..=4).map(|k| n.pow(k)).sum()
    }

    fn walk_named<S: NamedSource>(
        water: HighWater<S>,
        domain: TraceDomain,
        ops: &[Named],
        path: &mut Vec<Named>,
        seen: &mut usize,
    ) {
        *seen += 1;
        assert_eq!(water.highest(), domain.highest(), "after {path:?}");
        if domain.highest().is_none_or(|h| h < MAX) {
            assert_eq!(water.eos(), domain.highest().map_or(0, |m| m + 1), "after {path:?}");
        }
        if path.len() == 4 {
            return;
        }
        for &op in ops {
            let (mut water, mut domain) = (water, domain);
            match op {
                Named::Point(tp) => {
                    water.name(tp);
                    domain.name(tp);
                }
                Named::Range(lo, hi) => {
                    water.name_range(lo, hi);
                    domain.name_range(lo, hi);
                }
            }
            path.push(op);
            walk_named(water, domain, ops, path, seen);
            path.pop();
        }
    }

    fn check_named<S: NamedSource>() {
        let ops = named_ops();
        let mut seen = 0;
        walk_named(HighWater::<S>::default(), TraceDomain::default(), &ops, &mut Vec::new(), &mut seen);
        assert_eq!(seen, sequences(ops.len()));
    }

    /// Every sequence of at most four names and named ranges over 0, 1, 2,
    /// 5, `usize::MAX - 1` and `usize::MAX` (551,881 in release builds,
    /// 204,205 in debug builds), for each named source: the highest time
    /// point is the trace domain's after every step, and the end of stream
    /// lies one past it (0 before the first) wherever it is below
    /// `usize::MAX`.
    #[test]
    fn a_named_source_reads_its_time_points_as_the_trace_domain() {
        check_named::<TimeInput>();
        check_named::<DataInputs>();
        check_named::<AllInputs>();
    }

    fn walk_folded<S: FoldedSource>(water: HighWater<S>, fold: Option<usize>, path: &mut Vec<usize>, seen: &mut usize) {
        *seen += 1;
        assert_eq!(water.highest(), fold, "after observing {path:?}");
        if fold.is_none_or(|h| h < MAX) {
            assert_eq!(water.eos(), fold.map_or(0, |m| m + 1), "after observing {path:?}");
        }
        if path.len() == 4 {
            return;
        }
        for &tp in &VALUES {
            let mut water = water;
            water.observe(tp);
            path.push(tp);
            walk_folded(water, option_max(fold, tp), path, seen);
            path.pop();
        }
    }

    fn check_folded<S: FoldedSource>() {
        let mut seen = 0;
        walk_folded(HighWater::<S>::default(), None, &mut Vec::new(), &mut seen);
        assert_eq!(seen, sequences(VALUES.len()));
    }

    /// Every sequence of at most four values out of the six above (1,555),
    /// for each folded source: the highest value is the frozen fold's,
    /// `usize::MAX` included, and the end of stream lies one past it (0
    /// before the first) wherever it is below `usize::MAX`.
    #[test]
    fn a_folded_source_folds_every_value() {
        check_folded::<StampLows>();
        check_folded::<EmittedHighs>();
        check_folded::<RegisteredStamps>();
    }

    /// Debug builds refuse a named range that is reversed or ends at the
    /// open element's stamp, first or later, as the trace's domain does.
    #[test]
    #[cfg(debug_assertions)]
    fn debug_builds_refuse_a_range_the_trace_domain_refuses() {
        use std::panic::{catch_unwind, AssertUnwindSafe};
        for first in [None, Some(4)] {
            for (lo, hi) in [(3, MAX), (0, MAX), (MAX, MAX), (5, 2)] {
                let mut domain = TraceDomain::default();
                let mut water = HighWater::<TimeInput>::default();
                if let Some(tp) = first {
                    domain.name(tp);
                    water.name(tp);
                }
                assert!(catch_unwind(AssertUnwindSafe(|| domain.name_range(lo, hi))).is_err(), "{lo}..={hi}");
                assert!(catch_unwind(AssertUnwindSafe(|| water.name_range(lo, hi))).is_err(), "{lo}..={hi}");
            }
        }
    }

    /// The folds against the helpers they replace: `fold_max` and
    /// `fold_min` over every `Option` of 0..=3 and value of 0..=3, and
    /// `min_present` over every pair of `Option`s of 0..=3.
    #[test]
    fn the_folds_equal_the_helpers_they_replace() {
        let options = [None, Some(0), Some(1), Some(2), Some(3)];
        for o in options {
            for v in 0..=3 {
                assert_eq!(fold_max(o, v), option_max(o, v), "{o:?}, {v}");
                assert_eq!(fold_min(o, v), option_min(o, v), "{o:?}, {v}");
            }
            for b in options {
                assert_eq!(min_present(o, b), option_pair_min(o, b), "{o:?}, {b:?}");
            }
        }
    }
}
