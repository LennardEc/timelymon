//! Time points that wait for a timestamp.
//!
//! A beta whose window cannot be placed when it arrives is parked under its
//! time point until the timestamps that place it are known: PREVIOUS waits
//! for the timestamps of the beta's time point and of the one after it, NEXT
//! for those of the beta's time point and of the one before it, the bounded
//! ONCE and EVENTUALLY windows that start above 0 for a time point whose
//! timestamp lies certainly inside the window. A parked point is only ever
//! probed against the timestamps known at that moment, and [`Probe`] is the
//! answer: placed, still waiting, or dead.
//!
//! The formal model keeps a parked record while its time point is alive
//! (`alive_park`, OOOMon/Temporal.thy:176, 539-543); a dead point is one no
//! timestamp can make alive again, so dropping it keeps every verdict.

use std::ops::Range;

use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord, RunKey};

/// What the timestamps known now make of a parked time point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe<P> {
    /// The window can be placed now; `P` is what placing it needs.
    Placed(P),
    /// A timestamp still to come can place it.
    Waiting,
    /// No timestamp still to come can place it: the timestamps it reads are
    /// known, or bounded by known neighbours, and leave no time point inside
    /// its window.
    Dead,
}

/// The parked time points of one key, ascending, each once.
///
/// A beta that arrives twice at the same time point (an operator upstream
/// can emit a position twice) is parked once: a probe answers both the same.
///
/// PREVIOUS and NEXT release the points inside a band of time points
/// ([`ParkedPoints::within`]). ONCE and EVENTUALLY release by the band rule
/// of their run lists ([`ParkedPoints::band`]): the band skips the list when
/// it lies outside the span of the points parked since the list was last
/// empty, a span that a leaving point does not narrow; inside that span, a
/// band that meets no point selects the last point below it or the first
/// above it ([`Band::Witnesses`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParkedPoints {
    points: Vec<usize>,
    /// The lowest and the highest point parked since the list was last
    /// empty; `None` exactly when the list is empty.
    span: Option<(usize, usize)>,
}

impl ParkedPoints {
    pub fn new() -> ParkedPoints {
        ParkedPoints::default()
    }

    /// No point waits: with no run left either, the key is finished.
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    pub fn len(&self) -> usize {
        self.points.len()
    }

    /// The earliest parked point.
    pub fn first(&self) -> Option<usize> {
        self.points.first().copied()
    }

    /// The parked points, ascending.
    pub fn as_slice(&self) -> &[usize] {
        &self.points
    }

    /// Parks `tp`; a point that is parked already stays parked once.
    pub fn park(&mut self, tp: usize) {
        if let Err(at) = self.points.binary_search(&tp) {
            self.points.insert(at, tp);
        }
        self.span = Some(self.span.map_or((tp, tp), |(lo, hi)| (lo.min(tp), hi.max(tp))));
        self.changed();
    }

    /// Whether the band `[lo, hi]` skips the list (see the type).
    pub fn band_rejects(&self, lo: usize, hi: usize) -> bool {
        self.span.map_or(true, |(first, last)| hi < first || lo > last)
    }

    /// An edge such that every band starting above it skips the list: the
    /// top of the span, 0 for an empty list.
    pub fn band_edge(&self) -> usize {
        self.span.map_or(0, |(_, last)| last)
    }

    /// The points the band `[lo, hi]` selects (see the type), as an index
    /// range for [`ParkedPoints::release`].
    pub fn band(&self, lo: usize, hi: usize) -> Option<Range<usize>> {
        if self.band_rejects(lo, hi) {
            return None;
        }
        band_span(&self.points, Band::Witnesses, lo, hi).map(|m| m.runs())
    }

    /// The points in `[lo, hi]`, as an index range.
    pub fn within(&self, lo: usize, hi: usize) -> Range<usize> {
        let from = self.points.partition_point(|p| *p < lo);
        let to = self.points.partition_point(|p| *p <= hi);
        from..to.max(from)
    }

    /// Probes the points at the index range `indices`, ascending: a placed
    /// or a dead point leaves the list, a waiting one stays. Returns the
    /// placed points, each with what placing it needs, ascending.
    pub fn release<P>(&mut self, indices: Range<usize>, mut probe: impl FnMut(usize) -> Probe<P>) -> Vec<(usize, P)> {
        let mut placed = Vec::new();
        let mut kept = indices.start;
        for at in indices.clone() {
            let tp = self.points[at];
            match probe(tp) {
                Probe::Placed(p) => placed.push((tp, p)),
                Probe::Waiting => {
                    self.points[kept] = tp;
                    kept += 1;
                }
                Probe::Dead => {}
            }
        }
        self.points.drain(kept..indices.end);
        self.changed();
        placed
    }

    /// Probes every point and drops the dead ones (the clean-up). A placed
    /// point stays: the clean-up emits nothing, an update that reaches the
    /// point places it.
    pub fn drop_dead<P>(&mut self, mut probe: impl FnMut(usize) -> Probe<P>) {
        self.points.retain(|tp| !matches!(probe(*tp), Probe::Dead));
        self.changed();
    }

    /// Ends every change: a list left empty forgets its span, then the
    /// check.
    fn changed(&mut self) {
        if self.points.is_empty() {
            self.span = None;
        }
        self.check();
    }

    /// The points ascend strictly and lie in the span, which is unset exactly
    /// when no point is left (checked in debug builds, in the library's unit
    /// tests and under the `checks` feature).
    #[inline(always)]
    fn check(&self) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            if let Some(i) = self.points.windows(2).position(|p| p[0] >= p[1]) {
                panic!("parked points {} and {} at {i} and {} do not ascend", self.points[i], self.points[i + 1], i + 1);
            }
            match (self.points.first(), self.points.last(), self.span) {
                (None, None, None) => {}
                (Some(first), Some(last), Some((lo, hi))) if lo <= *first && *last <= hi => {}
                (first, last, span) => panic!("parked points from {first:?} to {last:?} with the span {span:?}"),
            }
        }
    }
}

/// A parked point is a record of the one beta at it, for the band rule of
/// the run lists.
impl RunKey for usize {
    fn search_key(&self) -> usize {
        *self
    }
}

impl BetaRecord for usize {
    fn witnesses(&self) -> (usize, usize) {
        (*self, *self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    /// The list against a set: every script of up to four operations on time
    /// points 0..=4, where an operation parks a point, releases one of six
    /// bands with one of three probes, or drops the dead with one of them,
    /// leaves the set the model leaves and releases what the model releases.
    #[test]
    fn parked_points_behave_as_a_set() {
        // probe k answers by tp % 3: placed, waiting, dead, rotated by k
        fn probe(k: usize, tp: usize) -> Probe<usize> {
            match (tp + k) % 3 {
                0 => Probe::Placed(tp * 10),
                1 => Probe::Waiting,
                _ => Probe::Dead,
            }
        }
        #[derive(Clone, Copy, Debug)]
        enum Op {
            Park(usize),
            Release(usize, usize, usize),
            DropDead(usize),
        }
        let mut ops = Vec::new();
        for tp in 0..=4 {
            ops.push(Op::Park(tp));
        }
        for (lo, hi) in [(0, 4), (1, 2), (2, 2), (3, 4), (0, 0), (4, 5)] {
            for k in 0..3 {
                ops.push(Op::Release(lo, hi, k));
            }
        }
        for k in 0..3 {
            ops.push(Op::DropDead(k));
        }
        let mut scripts: Vec<Vec<Op>> = vec![vec![]];
        let mut cases = 0usize;
        while let Some(script) = scripts.pop() {
            let mut list = ParkedPoints::new();
            let mut model: BTreeSet<usize> = BTreeSet::new();
            for op in &script {
                match *op {
                    Op::Park(tp) => {
                        list.park(tp);
                        model.insert(tp);
                    }
                    Op::Release(lo, hi, k) => {
                        let got = list.release(list.within(lo, hi), |tp| probe(k, tp));
                        let expected: Vec<(usize, usize)> = model
                            .range(lo..=hi)
                            .filter_map(|&tp| match probe(k, tp) {
                                Probe::Placed(p) => Some((tp, p)),
                                _ => None,
                            })
                            .collect();
                        model.retain(|&tp| !(lo..=hi).contains(&tp) || probe(k, tp) == Probe::Waiting);
                        assert_eq!(got, expected, "{script:?}");
                    }
                    Op::DropDead(k) => {
                        list.drop_dead(|tp| probe(k, tp));
                        model.retain(|&tp| probe(k, tp) != Probe::Dead);
                    }
                }
                assert_eq!(list.as_slice(), model.iter().copied().collect::<Vec<_>>().as_slice(), "{script:?}");
                assert_eq!(list.is_empty(), model.is_empty());
                assert_eq!(list.first(), model.first().copied());
            }
            cases += 1;
            if script.len() < 4 {
                for op in &ops {
                    let mut grown = script.clone();
                    grown.push(*op);
                    scripts.push(grown);
                }
            }
        }
        assert_eq!(cases, 1 + 26 + 26 * 26 + 26 * 26 * 26 + 26 * 26 * 26 * 26);
    }
}
