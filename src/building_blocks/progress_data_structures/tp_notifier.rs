//! Frontier notifications at time points, without a capability per request.

use crate::types::TDataTime;
use crate::types::TDataTime::TimePoint;
use crate::types::SettledCut;
use std::collections::{BTreeMap, BTreeSet};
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

/// Pending notifications at message stamps, delivered by their lowest time
/// point once no input frontier is at or below the stamp: the rule of timely's
/// `FrontierNotificator`, without a capability per request.
///
/// Under the interval order a frontier is at or below a stamp when one of its
/// elements CONTAINS the stamp. For a covering stamp that is weaker than
/// covering its lowest time point, which is what `TpNotifier` waits for: a
/// stamp whose lowest time point lies in a live island ending inside the stamp
/// is delivered here and held there. A caller that reads only the lowest time
/// point of a delivered stamp needs the widest stamp per lowest time point:
/// whenever a narrower one is no longer contained, neither is the widest, so
/// each lowest time point is delivered at the first activation the notificator
/// delivered any of its stamps.
#[derive(Default)]
pub(crate) struct StampNotifier {
    /// lowest time point -> highest upper end requested at it
    pending: BTreeMap<usize, usize>,
}

impl StampNotifier {
    /// `Top` is at or below no other stamp and so is delivered only once every
    /// frontier is empty; it carries no time point to deliver and is not kept.
    pub(crate) fn notify_at(&mut self, stamp: &TDataTime) {
        if let Some((lo, hi)) = stamp.bounds() {
            let widest = self.pending.entry(lo).or_insert(hi);
            *widest = (*widest).max(hi);
        }
    }

    /// Calls `logic` with the lowest time point of every pending stamp that no
    /// frontier element contains, in ascending order. An open tail at `t`
    /// contains every stamp starting at or above `t`, and a bounded island the
    /// stamps inside it; `Top` contains none.
    pub(crate) fn for_each(&mut self, frontiers: &[&MutableAntichain<TDataTime>], mut logic: impl FnMut(usize)) {
        if self.pending.is_empty() {
            return;
        }
        let mut tail: Option<usize> = None;
        let mut islands: Vec<(usize, usize)> = Vec::new();
        for f in frontiers {
            for (lo, hi) in f.frontier().iter().filter_map(|t| t.bounds()) {
                if hi == usize::MAX {
                    tail = Some(tail.map_or(lo, |t: usize| t.min(lo)));
                } else {
                    islands.push((lo, hi));
                }
            }
        }
        let below_tail = match tail {
            Some(t) => self.pending.range(..t),
            None => self.pending.range(..),
        };
        let due: Vec<usize> = below_tail
            .filter(|&(&lo, &hi)| !islands.iter().any(|&(a, b)| a <= lo && hi <= b))
            .map(|(&lo, _)| lo)
            .collect();
        for lo in due {
            self.pending.remove(&lo);
            logic(lo);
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

    /// A covering stamp is held while a frontier element contains it, not
    /// while its lowest time point is live: an island covering only the
    /// stamp's start lets it through, where `for_each_settled` holds it.
    #[test]
    fn stamp_delivery_follows_containment() {
        let stamp = TDataTime::covering(5, 8);
        let deliver = |fs: &[&MutableAntichain<TDataTime>]| {
            let mut n = StampNotifier::default();
            n.notify_at(&stamp);
            let mut got = Vec::new();
            n.for_each(fs, |tp| got.push(tp));
            got
        };
        // live islands at the start of the stamp, none containing it
        let (a, b) = (antichain(&[(5, 5), open(20)]), antichain(&[(3, 6), open(30)]));
        assert_eq!(deliver(&[&a, &b]), vec![5]);
        let mut by_tp = notifier(&[5]);
        let mut got = Vec::new();
        by_tp.for_each_settled(&[&a, &b], |tp| got.push(tp));
        assert!(got.is_empty());
        // an island or a tail containing it holds it
        assert!(deliver(&[&antichain(&[(4, 9), open(20)])]).is_empty());
        assert!(deliver(&[&antichain(&[open(5)])]).is_empty());
        assert_eq!(deliver(&[&antichain(&[open(6)])]), vec![5]);
        assert_eq!(deliver(&[&antichain(&[]), &antichain(&[(9, 9)])]), vec![5]);
    }

    /// Against the notificator's own rule (a pending request is delivered once
    /// `!f.less_equal(time)` for every frontier `f`), one request per stamp,
    /// over random stamps and antichains: each lowest time point is first
    /// delivered at the same activation, so the highest delivered lowest time
    /// point agrees after every activation.
    #[test]
    fn stamp_delivery_matches_the_notificator_rule() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        for _ in 0..300 {
            let mut n = StampNotifier::default();
            let mut requests: Vec<TDataTime> = Vec::new();
            let (mut first_n, mut first_rule) = (BTreeMap::new(), BTreeMap::new());
            let (mut max_n, mut max_rule): (Option<usize>, Option<usize>) = (None, None);
            for step in 0..12 {
                for _ in 0..next(4) {
                    let lo = next(16);
                    let stamp = TDataTime::covering(lo, lo + next(4));
                    n.notify_at(&stamp);
                    requests.push(stamp);
                }
                let mut fs = Vec::new();
                for _ in 0..2 {
                    let mut live = Vec::new();
                    for _ in 0..next(4) {
                        let lo = next(18);
                        live.push((lo, lo + next(5)));
                    }
                    if next(3) > 0 {
                        live.push(open(next(20)));
                    }
                    fs.push(antichain(&live));
                }
                let fs: Vec<&MutableAntichain<TDataTime>> = fs.iter().collect();
                n.for_each(&fs, |lo| {
                    first_n.entry(lo).or_insert(step);
                    max_n = Some(max_n.map_or(lo, |m: usize| m.max(lo)));
                });
                requests.retain(|stamp| {
                    if fs.iter().all(|f| !f.less_equal(stamp)) {
                        let lo = stamp.bounds().unwrap().0;
                        first_rule.entry(lo).or_insert(step);
                        max_rule = Some(max_rule.map_or(lo, |m: usize| m.max(lo)));
                        false
                    } else {
                        true
                    }
                });
                assert_eq!(max_n, max_rule, "step {step}");
            }
            assert_eq!(first_n, first_rule);
        }
    }
}
