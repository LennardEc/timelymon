//! The input capabilities of the monitor's source as an island list (moved
//! verbatim from `src/bin/main.rs`; step 1 of the refactor plan folds
//! `live_islands` and `merge_elapsed` into `RunSet`).

use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
use timely::dataflow::operators::ActivateCapability;
use timely::order::PartialOrder as _;

/// The gap-carrying input protocol: both input handles' capabilities held as an
/// ISLAND LIST, the antichain complement of the elapsed set.
///
/// A watermark settles a prefix; an `>ELAPSED tp @ ts<` line settles one
/// time-point. The held islands are what PUBLISH gaps: every downstream
/// operator sees an input frontier with holes exactly where the trace has
/// elapsed, which is what a settled-set reader (--settled-set-antijoin)
/// releases through. On a watermark-only trace the list is always the single
/// open tail and behaviour is identical to the previous single capability.
pub struct IslandInputs {
    data: Vec<ActivateCapability<TDataTime>>,
    time: Vec<ActivateCapability<TDataTime>>,
    /// sorted, merged, disjoint elapsed runs
    elapsed: Vec<(usize, usize)>,
}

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

impl IslandInputs {
    pub fn new(data: ActivateCapability<TDataTime>, time: ActivateCapability<TDataTime>) -> Self {
        IslandInputs {
            data: vec![data],
            time: vec![time],
            elapsed: Vec::new(),
        }
    }

    fn mint(held: &[ActivateCapability<TDataTime>], tp: usize) -> Option<ActivateCapability<TDataTime>> {
        held.iter()
            .find(|c| c.time().less_equal(&TimePoint(tp)))
            .map(|c| c.delayed(&TimePoint(tp)))
    }

    pub fn mint_data(&self, tp: usize) -> Option<ActivateCapability<TDataTime>> {
        Self::mint(&self.data, tp)
    }

    pub fn mint_time(&self, tp: usize) -> Option<ActivateCapability<TDataTime>> {
        Self::mint(&self.time, tp)
    }

    /// Retire the held lists to the new live antichain. Every new island is
    /// contained in exactly one old island (the elapsed set only grows), so the
    /// `delayed` mints are always legal.
    pub fn elapse(&mut self, lo: usize, hi: usize) {
        merge_elapsed(&mut self.elapsed, lo, hi);
        let live = live_islands(&self.elapsed);
        for held in [&mut self.data, &mut self.time] {
            let old = std::mem::take(held);
            for isl in &live {
                let src = old.iter().find(|c| c.time().less_equal(isl));
                debug_assert!(src.is_some(), "live island {isl:?} lost its parent");
                if let Some(c) = src {
                    held.push(c.delayed(isl));
                }
            }
        }
    }

    /// The legacy prefix form: a watermark at `t` elapses `[0, t-1]`.
    pub fn watermark(&mut self, t: usize) {
        if t > 0 {
            self.elapse(0, t - 1);
        }
    }
}

#[cfg(test)]
mod island_inputs {
    use super::{live_islands, merge_elapsed};
    use crate::types::TDataTime::{self, TimePoint};

    /// Interior gaps become bounded covers; the tail stays open; a
    /// watermark-only history is the single open tail.
    #[test]
    fn complement_shapes() {
        assert_eq!(live_islands(&[]), vec![TDataTime::open(0)]);
        assert_eq!(live_islands(&[(0, 4)]), vec![TDataTime::open(5)]);
        assert_eq!(
            live_islands(&[(1, 3), (7, 9)]),
            vec![TimePoint(0), TDataTime::covering(4, 6), TDataTime::open(10)]
        );
    }

    /// The straggler shape the whole design targets: everything elapsed except
    /// one point pins a bounded island there plus the open tail.
    #[test]
    fn straggler_pins_one_island() {
        let mut e = Vec::new();
        for tp in 1..=299usize {
            merge_elapsed(&mut e, tp, tp);
        }
        assert_eq!(e, vec![(1, 299)]);
        assert_eq!(
            live_islands(&e),
            vec![TimePoint(0), TDataTime::open(300)]
        );
    }

    #[test]
    fn merge_coalesces_adjacent_runs() {
        let mut e = Vec::new();
        merge_elapsed(&mut e, 5, 5);
        merge_elapsed(&mut e, 3, 3);
        merge_elapsed(&mut e, 4, 4);
        assert_eq!(e, vec![(3, 5)]);
    }
}
