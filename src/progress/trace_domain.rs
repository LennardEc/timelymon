//! Under `--tp-eq-ts`: which time points belong to the trace.
//!
//! The flag promises timestamp = time point for every time point of the
//! trace, so the timestamp lookup is the identity and keeps no state. Whether
//! a time point belongs to the trace is a question of the input, not of
//! timestamps: the trace starts at the lowest time point the input names and
//! ends, at the end of the input, at the highest one it names. A fact names
//! its own time point, an ELAPSED claim the one it settles, a WATERMARK w the
//! highest one it settles, w - 1. Every time point in between belongs to the
//! trace, also one no line names: it is a real, empty time point.
//!
//! [`TraceDomain`] holds the lowest and the highest named time point. The
//! source keeps one and gives every time point that joins the trace its
//! timestamp message, one per time point, so the operators that read the time
//! stream see every time point of the trace. An operator that answers
//! timestamps by the identity keeps one built from those messages and so
//! knows the same bounds: the lowest and the highest message it received are
//! the lowest and the highest named time point as far as they reached it.

use std::ops::RangeInclusive;

/// The lowest and the highest time point the input named so far (see the
/// module doc). Both only move outwards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TraceDomain {
    bounds: Option<(usize, usize)>,
}

impl TraceDomain {
    /// No time point joins.
    pub const NONE: RangeInclusive<usize> = 1..=0;

    /// The lowest and the highest named time point; `None` before the first.
    pub fn bounds(&self) -> Option<(usize, usize)> {
        self.bounds
    }

    /// The lowest named time point: the trace starts there, as far as the
    /// input has told so far.
    pub fn lowest(&self) -> Option<usize> {
        self.bounds.map(|(lo, _)| lo)
    }

    /// The highest named time point: at the end of the input the trace ends
    /// there.
    pub fn highest(&self) -> Option<usize> {
        self.bounds.map(|(_, hi)| hi)
    }

    /// Whether `tp` lies between the lowest and the highest named time point.
    pub fn contains(&self, tp: usize) -> bool {
        self.bounds.is_some_and(|(lo, hi)| lo <= tp && tp <= hi)
    }

    /// Whether `tp` lies below the lowest named time point (or nothing is
    /// named yet): it is not a time point of the trace unless the input names
    /// it or one below it later.
    pub fn below_start(&self, tp: usize) -> bool {
        self.lowest().is_none_or(|lo| tp < lo)
    }

    /// The input names `tp`: the domain grows to it, from below or from
    /// above. Returns the time points that join, in increasing order: every
    /// one between `tp` and the domain joins with it. `usize::MAX` never
    /// joins: it is the stamp of the open element, read as live from there
    /// on, so no time point can carry a timestamp there.
    pub fn reach(&mut self, tp: usize) -> RangeInclusive<usize> {
        if tp == usize::MAX {
            return Self::NONE;
        }
        let (joined, bounds) = match self.bounds {
            None => (tp..=tp, (tp, tp)),
            Some((lo, hi)) if tp < lo => (tp..=lo - 1, (tp, hi)),
            Some((lo, hi)) if tp > hi => (hi + 1..=tp, (lo, tp)),
            Some(_) => return Self::NONE,
        };
        self.bounds = Some(bounds);
        joined
    }

    /// The domain grows to cover `lo..=hi` (`lo <= hi`, neither the open
    /// element's stamp `usize::MAX`). Returns the time points that join, below
    /// the domain and above it, each in increasing order; when nothing was
    /// named before, all of `lo..=hi` joins as the second.
    pub fn reach_span(&mut self, lo: usize, hi: usize) -> [RangeInclusive<usize>; 2] {
        debug_assert!(lo <= hi && hi < usize::MAX, "reach_span({lo}, {hi})");
        if self.bounds.is_none() {
            self.bounds = Some((lo, hi));
            return [Self::NONE, lo..=hi];
        }
        [self.reach(lo), self.reach(hi)]
    }

    /// How many time points naming `tp` would add, without naming it.
    pub fn would_add(&self, tp: usize) -> usize {
        if tp == usize::MAX {
            return 0;
        }
        match self.bounds {
            None => 1,
            Some((lo, _)) if tp < lo => lo - tp,
            Some((_, hi)) if tp > hi => tp - hi,
            Some(_) => 0,
        }
    }

    /// The input names `tp` (an operator reading a timestamp message).
    pub fn name(&mut self, tp: usize) {
        let _ = self.reach(tp);
    }

    /// The input names every time point of `lo..=hi` (an operator reading a
    /// time message): the domain grows to cover them. Within one activation
    /// an operator reads its time messages in the order of their stamps, not
    /// of their arrival, so a range may lie apart from the domain until the
    /// ranges between them are read too.
    pub fn name_range(&mut self, lo: usize, hi: usize) {
        let _ = self.reach_span(lo, hi);
    }
}

#[cfg(test)]
mod tests {
    use super::TraceDomain;

    #[test]
    fn the_domain_grows_from_below_and_from_above() {
        let mut d = TraceDomain::default();
        assert!(d.below_start(0) && !d.contains(5));
        assert_eq!(d.would_add(5), 1);
        assert_eq!(d.reach(5), 5..=5);
        assert_eq!(d.reach(5), TraceDomain::NONE);
        assert_eq!(d.would_add(8), 3);
        assert_eq!(d.reach(8), 6..=8);
        assert_eq!(d.would_add(3), 2);
        assert_eq!(d.reach(3), 3..=4);
        assert_eq!(d.reach(7), TraceDomain::NONE);
        assert_eq!(d.would_add(7), 0);
        assert_eq!(d.reach(10), 9..=10);
        assert_eq!(d.reach(usize::MAX), TraceDomain::NONE);
        assert_eq!(d.would_add(usize::MAX), 0);
        assert_eq!(d.bounds(), Some((3, 10)));
        assert_eq!((d.lowest(), d.highest()), (Some(3), Some(10)));
        assert!(d.contains(3) && d.contains(10) && !d.contains(2) && !d.contains(11));
        assert!(d.below_start(2) && !d.below_start(3) && !d.below_start(11));
        assert_eq!(TraceDomain::NONE.count(), 0);
    }

    #[test]
    fn a_span_joins_below_and_above() {
        let mut d = TraceDomain::default();
        assert_eq!(d.reach_span(4, 6), [TraceDomain::NONE, 4..=6]);
        assert_eq!(d.reach_span(5, 6), [TraceDomain::NONE, TraceDomain::NONE]);
        assert_eq!(d.reach_span(2, 9), [2..=3, 7..=9]);
        assert_eq!(d.reach_span(0, 3), [0..=1, TraceDomain::NONE]);
        assert_eq!(d.reach_span(9, 12), [TraceDomain::NONE, 10..=12]);
        assert_eq!(d.bounds(), Some((0, 12)));
    }

    #[test]
    fn naming_a_range_covers_it() {
        let mut d = TraceDomain::default();
        d.name_range(5, 9);
        assert_eq!(d.bounds(), Some((5, 9)));
        d.name_range(10, 10);
        d.name_range(1, 2);
        assert_eq!(d.bounds(), Some((1, 10)));
        d.name_range(3, 4);
        assert_eq!(d.bounds(), Some((1, 10)));
    }

    #[test]
    fn naming_moves_only_the_bounds() {
        let mut d = TraceDomain::default();
        for tp in [7, 9, 4, 8, 4] {
            d.name(tp);
        }
        assert_eq!(d.bounds(), Some((4, 9)));
    }
}
