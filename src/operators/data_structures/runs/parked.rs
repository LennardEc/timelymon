//! Time points that wait for a timestamp.
//!
//! A beta whose window cannot be placed when it arrives is parked under its
//! time point until the timestamps that place it are known: PREVIOUS waits
//! for the timestamps of the beta's time point and of the one after it, NEXT
//! for those of the beta's time point and of the one before it. A parked
//! point is only ever probed against the timestamps known at that moment, and
//! [`Probe`] is the answer: placed, still waiting, or dead.
//!
//! The formal model keeps a parked record while its time point is alive
//! (`alive_park`, OOOMon/Temporal.thy:176, 539-543); a dead point is one no
//! timestamp can make alive again, so dropping it keeps every verdict.

use std::ops::Range;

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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParkedPoints {
    points: Vec<usize>,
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
        self.check();
    }

    /// The points in `[lo, hi]`, as an index range.
    pub fn within(&self, lo: usize, hi: usize) -> Range<usize> {
        let from = self.points.partition_point(|p| *p < lo);
        let to = self.points.partition_point(|p| *p <= hi);
        from..to.max(from)
    }

    /// Probes the points at `span`, ascending: a placed or a dead point
    /// leaves the list, a waiting one stays. Returns the placed points, each
    /// with what placing it needs, ascending.
    pub fn release<P>(&mut self, span: Range<usize>, mut probe: impl FnMut(usize) -> Probe<P>) -> Vec<(usize, P)> {
        let mut placed = Vec::new();
        let mut kept = span.start;
        for at in span.clone() {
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
        self.points.drain(kept..span.end);
        self.check();
        placed
    }

    /// Probes every point and drops the dead ones (the clean-up). A placed
    /// point stays: the clean-up emits nothing, an update that reaches the
    /// point places it.
    pub fn drop_dead<P>(&mut self, mut probe: impl FnMut(usize) -> Probe<P>) {
        self.points.retain(|tp| !matches!(probe(*tp), Probe::Dead));
        self.check();
    }

    /// The points ascend strictly (checked in debug builds, in the library's
    /// unit tests and under the `checks` feature).
    #[inline(always)]
    fn check(&self) {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        if let Some(i) = self.points.windows(2).position(|p| p[0] >= p[1]) {
            panic!("parked points {} and {} at {i} and {} do not ascend", self.points[i], self.points[i + 1], i + 1);
        }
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
