//! Frontier notifications at time points, without a capability per request.

use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
use crate::types::SettledCut;
use std::collections::BTreeSet;
use timely::progress::frontier::MutableAntichain;

/// Pending notifications at time points, delivered in ascending order once
/// no input frontier can still reach them: the contract of timely's
/// `FrontierNotificator`, which the source used to clear its duplicate stash.
///
/// That notificator holds a capability per request, and a time point was
/// requested once per input batch. Each capability is progress-tracked, and
/// every activation re-sorted and rescanned all pending requests. Under the
/// interval order the held capabilities are also frontier elements of their
/// own: distinct time points are incomparable, so once the open tail goes,
/// every downstream frontier becomes an antichain of all pending time points.
/// The operators never needed the capabilities: they emit within the
/// activation, under the incoming message's time, or through their own owed
/// capabilities, so the requests never held output back.
///
/// A frontier reaches `TimePoint(tp)` exactly when one of its elements covers
/// `tp`, so `less_equal(&TimePoint(tp))` reads "`tp` is live" under the
/// interval order as it did under the total one.
#[derive(Default)]
pub(crate) struct TpNotifier {
    pending: BTreeSet<usize>,
}

impl TpNotifier {
    pub(crate) fn notify_at(&mut self, tp: usize) {
        self.pending.insert(tp);
    }

    /// Calls `logic` on each pending time point that no frontier is at or
    /// below, in ascending order, up to the first one still live: the settled
    /// PREFIX of the pending time points (all of them once every input is
    /// done).
    #[allow(dead_code)]
    pub(crate) fn for_each(&mut self, frontiers: &[&MutableAntichain<TDataTime>], mut logic: impl FnMut(usize)) {
        while let Some(&tp) = self.pending.first() {
            if frontiers.iter().any(|f| f.less_equal(&TimePoint(tp))) {
                break;
            }
            self.pending.pop_first();
            logic(tp);
        }
    }

    /// Calls `logic` on EVERY pending time point that no frontier is at or
    /// below, in ascending order: the settled SET, which is what
    /// `FrontierNotificator` delivered. A time point above a live island is
    /// delivered while the island stays pending; `for_each` stops at the
    /// island.
    ///
    /// Drains the pending time points region by region over the inputs'
    /// `SettledCut`, whose settled regions are the complement of the union of
    /// the live sets, clamped below the lowest open tail.
    pub(crate) fn for_each_settled(&mut self, frontiers: &[&MutableAntichain<TDataTime>], mut logic: impl FnMut(usize)) {
        let (Some(&first), Some(&last)) = (self.pending.first(), self.pending.last()) else {
            return;
        };
        // Every settled region lies below the lowest open tail, so nothing is
        // due while the first pending time point is at or above one.
        let under_tail = frontiers.iter().any(|f| {
            f.frontier()
                .iter()
                .any(|t| matches!(t.bounds(), Some((lo, usize::MAX)) if lo <= first))
        });
        if under_tail {
            return;
        }
        let frontiers: Vec<_> = frontiers.iter().map(|f| f.frontier()).collect();
        // `eos` bounds the regions once nothing is live at all: every pending
        // time point is settled then.
        let cut = SettledCut::from_frontiers(&frontiers, last.saturating_add(1));
        for (lo, hi) in cut.settled_regions() {
            while let Some(&tp) = self.pending.range(lo..=hi).next() {
                self.pending.remove(&tp);
                logic(tp);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A live antichain from bounds: `(lo, usize::MAX)` is the open tail at
    /// `lo`, `(t, t)` the single live time point `t`.
    fn antichain(live: &[(usize, usize)]) -> MutableAntichain<TDataTime> {
        let mut a = MutableAntichain::new();
        a.update_iter(live.iter().map(|&(lo, hi)| (TDataTime::covering(lo, hi), 1)));
        a
    }

    fn open(tp: usize) -> (usize, usize) {
        (tp, usize::MAX)
    }

    fn notifier(tps: &[usize]) -> TpNotifier {
        let mut n = TpNotifier::default();
        for &tp in tps {
            n.notify_at(tp);
        }
        n
    }

    /// Open tails only, the frontiers of a claim-free or watermark-only input:
    /// both deliveries agree, each time point once and in order.
    #[test]
    fn delivers_each_time_point_once_in_order_below_every_frontier() {
        for settled in [false, true] {
            let mut n = notifier(&[7, 3, 5, 3, 9, 5]);
            let deliver = |n: &mut TpNotifier, fs: &[&MutableAntichain<TDataTime>], got: &mut Vec<usize>| {
                if settled {
                    n.for_each_settled(fs, |tp| got.push(tp));
                } else {
                    n.for_each(fs, |tp| got.push(tp));
                }
            };
            let (a, b) = (antichain(&[open(6)]), antichain(&[open(8)]));
            let mut got = Vec::new();
            deliver(&mut n, &[&a, &b], &mut got);
            assert_eq!(got, vec![3, 5]);
            // an empty frontier holds nothing back
            let done = antichain(&[]);
            deliver(&mut n, &[&done, &b], &mut got);
            assert_eq!(got, vec![3, 5, 7]);
            deliver(&mut n, &[&done], &mut got);
            assert_eq!(got, vec![3, 5, 7, 9]);
        }
    }

    /// A bare `TimePoint(t)` frontier holds `t` alone, not the time points
    /// after it.
    #[test]
    fn a_time_point_frontier_holds_only_that_time_point() {
        let mut n = notifier(&[3, 6, 7, 9]);
        let a = antichain(&[(6, 6)]);
        let mut got = Vec::new();
        n.for_each(&[&a], |tp| got.push(tp));
        assert_eq!(got, vec![3]);
        n.for_each_settled(&[&a], |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9]);
    }

    /// A gapped antichain: the prefix stops at the live island, the settled
    /// set delivers past it, and the island's time points follow once it goes.
    #[test]
    fn settled_delivery_passes_live_islands() {
        let fs = antichain(&[(4, 6), open(10)]);
        let mut prefix = notifier(&[3, 5, 7, 9, 12]);
        let mut got = Vec::new();
        prefix.for_each(&[&fs], |tp| got.push(tp));
        assert_eq!(got, vec![3]);

        let mut set = notifier(&[3, 5, 7, 9, 12]);
        let mut got = Vec::new();
        set.for_each_settled(&[&fs], |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9]);
        // the island settles; the tail still holds 12
        let fs = antichain(&[open(10)]);
        set.for_each_settled(&[&fs], |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9, 5]);
        set.for_each_settled(&[&antichain(&[])], |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9, 5, 12]);
    }

    /// Several inputs: a time point is settled only when no input holds it,
    /// and an island of one input above another input's tail settles nothing
    /// (SettledCut's tail clamp).
    #[test]
    fn settled_delivery_reads_the_union_of_the_live_sets() {
        let mut n = notifier(&[3, 5, 7, 8, 9]);
        let (a, b) = (antichain(&[(7, 7), open(20)]), antichain(&[open(9)]));
        let mut got = Vec::new();
        n.for_each_settled(&[&a, &b], |tp| got.push(tp));
        assert_eq!(got, vec![3, 5, 8]);

        let mut n = notifier(&[2, 5, 25]);
        let (a, b) = (antichain(&[open(4)]), antichain(&[(6, 6), open(20)]));
        let mut got = Vec::new();
        n.for_each_settled(&[&a, &b], |tp| got.push(tp));
        assert_eq!(got, vec![2]);
    }
}
