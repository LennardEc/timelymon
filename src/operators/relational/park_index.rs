//! The anti-joins' parked alphas by position, so that a change of the beta
//! side's settled set visits only the keys it releases, instead of every key.
//!
//! An alpha parked at time point `p` waits for the beta side to settle `p`: its
//! window is `p` alone, and it is released exactly when the settled set covers
//! it. A change of the settled set therefore releases the alphas parked inside
//! the regions it newly settles, and only the keys with a parked interval that
//! meets such a region have anything to release. That is an interval check
//! against the newly settled regions, never against the settled prefix: a
//! region settled above a live island releases what is parked in it while the
//! island holds its own alphas back, and nothing else.
//!
//! What a visit releases is still decided by the alpha's own unpark rule
//! against the whole settled set; the index only decides which keys to look at.

use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
    AllElapsed, ElapsedUpTo, NoneElapsed,
};
use crate::types::Intervals;
use std::collections::BTreeMap;

/// The anti-join's keys with parked alphas, by the positions of their parked
/// alphas.
///
/// Under the interval order the beta side settles a SET: a region can settle
/// above a time point that stays live and release the alphas parked in it
/// while an earlier one of the same key stays parked. Filing a key under its
/// earliest parked alpha only, as development does, would miss those, so a key
/// is filed under the start of EACH of its parked intervals, and a change of
/// the settled set takes out the keys filed in the stretches it settles part
/// of (`released_ranges`). The caller files a taken key again under its parked
/// intervals that start in the range taken or right above it (a settled region
/// cuts an interval, which starts anew right after the region). An entry whose
/// interval has moved or gone stays behind and costs a visit when taken;
/// updates never search.
///
/// The stretches cover only what was unsettled, so a key whose insert left a
/// time point the beta side had already settled parked is kept apart and
/// visited at the next change, whatever it settles, as the walk over every key
/// did (`revisit`).
///
/// For the prefix release (a negated side that is not covering) the index also
/// keeps the time points at which alphas are parked (`parked_points`): what
/// each insert left parked, less everything at or below the bound of each
/// release, which takes every alpha parked there. So the anti-join reads them
/// without a walk over every key.
pub(crate) struct ParkIndex<K> {
    buckets: BTreeMap<usize, Vec<K>>,
    /// Keys to visit at the next change, with the span of the insert that
    /// left a settled time point parked.
    revisits: Vec<(K, usize, usize)>,
    /// The time points alphas are parked at, under the prefix release.
    points: RunSet,
}

impl<K> ParkIndex<K> {
    pub(crate) fn new() -> Self {
        Self { buckets: BTreeMap::new(), revisits: Vec::new(), points: RunSet::new() }
    }

    /// Under the prefix release: an insert left alphas parked at `[lo, hi]`.
    pub(crate) fn note_parked(&mut self, lo: usize, hi: usize) {
        self.points.insert(Run::new(lo, hi));
    }

    /// Under the prefix release: a release took every alpha parked at or
    /// below `upto`.
    pub(crate) fn release_upto(&mut self, upto: usize) {
        match upto.checked_add(1) {
            Some(above) => self.points.remove_below(above),
            None => self.points.clear(),
        }
    }

    /// Under the prefix release, the time points alphas are parked at.
    pub(crate) fn parked_points(&self) -> &RunSet {
        &self.points
    }

    /// File key `id` under a parked interval starting at `pos`.
    pub(crate) fn file(&mut self, pos: usize, id: K) {
        self.buckets.entry(pos).or_default().push(id);
    }

    /// Visit key `id` at the next change: an insert spanning `[lo, hi]` left a
    /// settled time point parked.
    pub(crate) fn revisit(&mut self, id: K, lo: usize, hi: usize) {
        self.revisits.push((id, lo, hi));
    }

    /// Move the keys to visit at this change into `out`.
    pub(crate) fn take_revisits(&mut self, out: &mut Vec<(K, usize, usize)>) {
        out.append(&mut self.revisits);
    }

    /// The keys to visit at the next change, with the spans of their
    /// inserts.
    pub(crate) fn revisits(&self) -> &[(K, usize, usize)] {
        &self.revisits
    }

    /// Move into `out` the ids filed at positions in `[lo, hi]`. They may
    /// include stale entries and repeats.
    pub(crate) fn take_range(&mut self, lo: usize, hi: usize, out: &mut Vec<K>) {
        while let Some((&pos, _)) = self.buckets.range(lo..).next() {
            if pos > hi {
                break;
            }
            out.extend(self.buckets.remove(&pos).unwrap());
        }
    }

    /// Number of entries, stale ones included.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.buckets.values().map(|ids| ids.len()).sum()
    }

    /// Is `id` filed at `pos`?
    #[cfg(test)]
    pub(crate) fn is_filed<Q: ?Sized + PartialEq>(&self, pos: usize, id: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
    {
        self.buckets.get(&pos).map_or(false, |ids| ids.iter().any(|k| k.borrow() == id))
    }

    /// Will the next change visit `id` and file it again at `pos`?
    #[cfg(test)]
    pub(crate) fn is_revisited<Q: ?Sized + PartialEq>(&self, pos: usize, id: &Q) -> bool
    where
        K: std::borrow::Borrow<Q>,
    {
        self.revisits
            .iter()
            .any(|(k, lo, hi)| k.borrow() == id && *lo <= pos && pos <= hi.saturating_add(1))
    }
}

/// The parked positions an advance of the scalar beta frontier releases:
/// `Some(None)` for all of them, nothing while no beta time point has elapsed.
///
/// Only for a negated side that is not covering (a LETPAST binding), whose
/// stamps do not bound their payload: there the alphas are released against
/// the scalar frontier (`ElapsedUpTo`), and the index takes exactly the
/// positions that release can reach. A covering negated side releases against
/// the settled set and takes its positions from `released_ranges`.
pub(crate) fn released_upto(beta_frontier: BetaFrontierInfo) -> Option<Option<usize>> {
    match beta_frontier {
        NoneElapsed => None,
        ElapsedUpTo(tp) => Some(Some(tp)),
        AllElapsed => Some(None),
        BetaFrontierInfo::Elapsed(_) => None,
    }
}

/// The ranges of parked positions a change of the settled set from `prev` to
/// `now` (both the negated side's settled set as its view spells it,
/// `SettledView::intervals_into`) can release: for each stretch that
/// `prev` leaves unsettled and `now` settles part of, from the stretch's first
/// time point to the last one `now` settles in it.
///
/// A parked interval holds only time points that were unsettled when it was
/// filed or last released against (an insert that parked a settled one is
/// revisited instead, see `ParkIndex`), so it lies inside one stretch of
/// `prev` and starts at or above the stretch's first time point. Hence an
/// interval that meets a region `now` newly settles, even one that straddles
/// the region's start, is filed inside the range of its stretch. Both sets are
/// sorted and disjoint, so this is a linear merge.
pub(crate) fn released_ranges(prev: &[Intervals], now: &[Intervals], out: &mut Vec<(usize, usize)>) {
    // The last time point `now` settles in the stretch `[a, b]`; `j` walks
    // `now` monotonically over the stretches.
    fn settles_up_to(now: &[Intervals], j: &mut usize, a: usize, b: usize) -> Option<usize> {
        while *j < now.len() && now[*j].maximum_of() < a {
            *j += 1;
        }
        let mut last = None;
        while *j < now.len() && now[*j].minimum_of() <= b {
            let hi = now[*j].maximum_of();
            last = Some(hi.min(b));
            if hi > b {
                // it reaches past the stretch; the next one may need it
                break;
            }
            *j += 1;
        }
        last
    }
    out.clear();
    let mut j = 0usize;
    // the lowest time point not yet accounted for; `None` once past usize::MAX
    let mut cursor = Some(0usize);
    for (lo, hi) in prev.iter().map(|i| i.flatten()) {
        let Some(c) = cursor else { break };
        if lo > c {
            if let Some(e) = settles_up_to(now, &mut j, c, lo - 1) {
                out.push((c, e));
            }
        }
        cursor = c.max(hi).checked_add(1);
    }
    if let Some(c) = cursor {
        if let Some(e) = settles_up_to(now, &mut j, c, usize::MAX) {
            out.push((c, e));
        }
    }
}

#[cfg(test)]
mod park_index_tests {
    use super::{released_ranges, ParkIndex};
    use crate::types::Intervals::{self, Interval, Literal};

    #[test]
    fn parked_keys_come_out_by_range() {
        let mut p = ParkIndex::new();
        p.file(8, 1);
        p.file(3, 2);
        p.file(5, 2);
        assert_eq!(p.len(), 3);
        let mut out = Vec::new();
        p.take_range(4, 6, &mut out);
        assert_eq!(out, vec![2]);
        out.clear();
        // key 2's entry at 3 lies below the range taken before and stays
        p.take_range(0, usize::MAX, &mut out);
        assert_eq!(out, vec![2, 1]);
        assert_eq!(p.len(), 0);
        p.revisit(3, 1, 4);
        let mut next = Vec::new();
        p.take_revisits(&mut next);
        assert_eq!(next, vec![(3, 1, 4)]);
        p.take_revisits(&mut next);
        assert_eq!(next.len(), 1);
    }

    fn set(v: &[(usize, usize)]) -> Vec<Intervals> {
        v.iter().map(|&(a, b)| if a == b { Literal(a) } else { Interval(a, b) }).collect()
    }

    fn ranges(prev: &[(usize, usize)], now: &[(usize, usize)]) -> Vec<(usize, usize)> {
        let mut out = vec![(7, 7)];
        released_ranges(&set(prev), &set(now), &mut out);
        out
    }

    const MAX: usize = usize::MAX;

    #[test]
    fn a_prefix_advance_takes_the_new_part_of_the_tail() {
        assert_eq!(ranges(&[], &[(0, 9)]), vec![(0, 9)]);
        assert_eq!(ranges(&[(0, 9)], &[(0, 14)]), vec![(10, 14)]);
        assert_eq!(ranges(&[(0, 9)], &[(0, 9)]), vec![]);
        assert_eq!(ranges(&[(0, 9)], &[(0, MAX)]), vec![(10, MAX)]);
        assert_eq!(ranges(&[(0, MAX)], &[(0, MAX)]), vec![]);
    }

    /// A region settled above a live point reaches back to the start of the
    /// stretch it lies in: an interval parked from there straddles it. The
    /// live point itself is never taken for a region above its stretch.
    #[test]
    fn a_region_above_a_live_point_starts_at_its_stretch() {
        // tp 10 stays live, 11 and 13..=14 settle
        assert_eq!(ranges(&[(0, 9)], &[(0, 9), (11, 11), (13, 14)]), vec![(10, 14)]);
        // later 12 settles: its stretch is 12 alone
        assert_eq!(ranges(&[(0, 9), (11, 11), (13, 14)], &[(0, 9), (11, 14)]), vec![(12, 12)]);
        // the tail moves on above the live 10: the stretch starts at 15
        assert_eq!(ranges(&[(0, 9), (11, 14)], &[(0, 9), (11, 30)]), vec![(15, 30)]);
        // two stretches gain, one region spans a settled one
        assert_eq!(
            ranges(&[(0, 2), (6, 8), (20, 30)], &[(0, 4), (6, 8), (12, 30), (40, MAX)]),
            vec![(3, 4), (9, 19), (31, MAX)]
        );
        // a region of `now` that covers a stretch and the settled part after it
        assert_eq!(ranges(&[(0, 2), (6, 8)], &[(0, 8), (10, 10)]), vec![(3, 5), (9, 10)]);
    }
}
