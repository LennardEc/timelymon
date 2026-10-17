//! Frontier notifications at time points, without a capability per request.

use crate::progress::settled::SettledView;
use crate::types::TDataTime;
use std::collections::{BTreeMap, BTreeSet};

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

    /// Whether a time point waits for delivery.
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Calls `logic` on EVERY pending time point that `view` reads as
    /// settled, in ascending order: the settled SET, which is what
    /// `FrontierNotificator` delivered. A time point above a live stretch is
    /// delivered while the stretch stays pending.
    ///
    /// Drains the pending time points stretch by stretch over the view's
    /// settled stretches, cut at one past the last pending time point: once
    /// nothing is live at all, every pending time point is settled.
    pub(crate) fn for_each_settled(&mut self, view: &SettledView, mut logic: impl FnMut(usize)) {
        let (Some(&first), Some(&last)) = (self.pending.first(), self.pending.last()) else {
            return;
        };
        // Every settled stretch lies below the tail, so nothing is due while
        // the first pending time point is at or above it.
        if view.tail().is_some_and(|t| t <= first) {
            return;
        }
        for stretch in view.cut(last.saturating_add(1)).settled_stretches() {
            while let Some(&tp) = self.pending.range(stretch.lo..=stretch.hi).next() {
                self.pending.remove(&tp);
                logic(tp);
            }
        }
    }
}

/// The notifiers as they read the input frontiers themselves, frozen byte
/// for byte over the pending set they drain: the oracles of the tests below.
/// `for_each_settled` is `TpNotifier`'s (an open-element probe, then
/// `types::SettledCut::from_frontiers`), `stamp_for_each` `StampNotifier`'s
/// `for_each` (its own parse of the tail and the non-open elements).
#[cfg(test)]
mod legacy {
    use crate::types::SettledCut;
    use crate::types::TDataTime;
    use std::collections::{BTreeMap, BTreeSet};
    use timely::progress::frontier::MutableAntichain;

    pub(crate) fn stamp_for_each(
        pending: &mut BTreeMap<usize, usize>,
        frontiers: &[&MutableAntichain<TDataTime>],
        mut logic: impl FnMut(usize),
    ) {
        if pending.is_empty() {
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
            Some(t) => pending.range(..t),
            None => pending.range(..),
        };
        let due: Vec<usize> = below_tail
            .filter(|&(&lo, &hi)| !islands.iter().any(|&(a, b)| a <= lo && hi <= b))
            .map(|(&lo, _)| lo)
            .collect();
        for lo in due {
            pending.remove(&lo);
            logic(lo);
        }
    }

    pub(crate) fn for_each_settled(
        pending: &mut BTreeSet<usize>,
        frontiers: &[&MutableAntichain<TDataTime>],
        mut logic: impl FnMut(usize),
    ) {
        let (Some(&first), Some(&last)) = (pending.first(), pending.last()) else {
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
            while let Some(&tp) = pending.range(lo..=hi).next() {
                pending.remove(&tp);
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
    /// The lowest time points one `for_each` delivers; kept for its capacity.
    due: Vec<usize>,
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
    /// frontier element `view` read contains, in ascending order. An open
    /// element at `t` contains every stamp starting at or above `t` (the tail
    /// is the lowest), a non-open element the stamps inside it; `Top`
    /// contains none.
    ///
    /// The rule is per element, not per live stretch (proposed D45): a stamp
    /// spanning two adjacent non-open elements is delivered while every time
    /// point of it is live, and one inside an element that reaches across the
    /// tail is held. So it reads `stretch_elements`, unmerged and uncut.
    pub(crate) fn for_each(&mut self, view: &SettledView, mut logic: impl FnMut(usize)) {
        if self.pending.is_empty() {
            return;
        }
        let below_tail = match view.tail() {
            Some(t) => self.pending.range(..t),
            None => self.pending.range(..),
        };
        self.due.clear();
        self.due.extend(
            below_tail
                .filter(|&(&lo, &hi)| !view.stretch_elements().any(|e| e.lo <= lo && hi <= e.hi))
                .map(|(&lo, _)| lo),
        );
        for &lo in &self.due {
            self.pending.remove(&lo);
            logic(lo);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use timely::progress::frontier::MutableAntichain;

    /// A live antichain from bounds: `(lo, usize::MAX)` is the open tail at
    /// `lo`, `(t, t)` the single live time point `t`.
    fn antichain(live: &[(usize, usize)]) -> MutableAntichain<TDataTime> {
        antichain_of(live.iter().map(|&(lo, hi)| TDataTime::covering(lo, hi)))
    }

    /// The antichain of `elements`' minimal ones, as a held input frontier.
    fn antichain_of(elements: impl IntoIterator<Item = TDataTime>) -> MutableAntichain<TDataTime> {
        let mut a = MutableAntichain::new();
        a.update_iter(elements.into_iter().map(|el| (el, 1)));
        a
    }

    /// The view the source rereads, of these inputs' frontiers.
    fn view(fs: &[&MutableAntichain<TDataTime>]) -> SettledView {
        let frontiers: Vec<_> = fs.iter().map(|f| f.frontier()).collect();
        SettledView::read(&frontiers)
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
    /// each time point once and in order.
    #[test]
    fn delivers_each_time_point_once_in_order_below_every_frontier() {
        let mut n = notifier(&[7, 3, 5, 3, 9, 5]);
        let (a, b) = (antichain(&[open(6)]), antichain(&[open(8)]));
        let mut got = Vec::new();
        n.for_each_settled(&view(&[&a, &b]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 5]);
        // an empty frontier holds nothing back
        let done = antichain(&[]);
        n.for_each_settled(&view(&[&done, &b]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 5, 7]);
        n.for_each_settled(&view(&[&done]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 5, 7, 9]);
    }

    /// A bare `TimePoint(t)` frontier holds `t` alone, not the time points
    /// after it.
    #[test]
    fn a_time_point_frontier_holds_only_that_time_point() {
        let mut n = notifier(&[3, 6, 7, 9]);
        let a = antichain(&[(6, 6)]);
        let mut got = Vec::new();
        n.for_each_settled(&view(&[&a]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9]);
    }

    /// A gapped antichain: the settled set delivers past the live island, and
    /// the island's time points follow once it goes.
    #[test]
    fn settled_delivery_passes_live_islands() {
        let fs = antichain(&[(4, 6), open(10)]);
        let mut set = notifier(&[3, 5, 7, 9, 12]);
        let mut got = Vec::new();
        set.for_each_settled(&view(&[&fs]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9]);
        // the island settles; the tail still holds 12
        let fs = antichain(&[open(10)]);
        set.for_each_settled(&view(&[&fs]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 7, 9, 5]);
        set.for_each_settled(&view(&[&antichain(&[])]), |tp| got.push(tp));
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
        n.for_each_settled(&view(&[&a, &b]), |tp| got.push(tp));
        assert_eq!(got, vec![3, 5, 8]);

        let mut n = notifier(&[2, 5, 25]);
        let (a, b) = (antichain(&[open(4)]), antichain(&[(6, 6), open(20)]));
        let mut got = Vec::new();
        n.for_each_settled(&view(&[&a, &b]), |tp| got.push(tp));
        assert_eq!(got, vec![2]);
    }

    /// One step of the view delivery equals one step of the frozen legacy
    /// delivery: the same time points in the same order, the same pending
    /// set left. A step is a pure function of (pending, frontiers), so equal
    /// steps give equal chains.
    ///
    /// Live sets S u [t, MAX] for every S of 0..=6 and t in {none, 0..=7}
    /// (1,152), each spelled as one antichain of S's maximal runs plus
    /// open(t), a seeded quarter also split over two inputs; then one
    /// frontier per shape: a time point, an interval, open, {Top}, empty,
    /// {Top} beside open, TimePoint(MAX) and stretches at the domain top.
    /// Each against 64 seeded pending sets of 0..=10 plus {}, {0}, {10},
    /// 0..=10 and sets holding usize::MAX (never delivered: the cut's eos
    /// saturates).
    #[test]
    fn view_delivery_is_the_legacy_delivery() {
        const MAX: usize = usize::MAX;
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        let mut pendings: Vec<BTreeSet<usize>> =
            vec![BTreeSet::new(), BTreeSet::from([0]), BTreeSet::from([10]), (0..=10).collect()];
        pendings.extend([BTreeSet::from([MAX]), BTreeSet::from([3, MAX - 1, MAX]), BTreeSet::from([0, 8, MAX])]);
        for _ in 0..64 {
            pendings.push((0..=10).filter(|_| next(2) == 0).collect());
        }

        let mut cases: Vec<Vec<MutableAntichain<TDataTime>>> = Vec::new();
        for s in 0u32..1 << 7 {
            let mut elements: Vec<TDataTime> = Vec::new();
            let mut tp = 0;
            while tp <= 6 {
                if s & 1 << tp == 0 {
                    tp += 1;
                    continue;
                }
                let lo = tp;
                while tp < 6 && s & 1 << (tp + 1) != 0 {
                    tp += 1;
                }
                elements.push(TDataTime::covering(lo, tp));
                tp += 1;
            }
            for t in std::iter::once(None).chain((0..=7).map(Some)) {
                let mut elements = elements.clone();
                elements.extend(t.map(TDataTime::open));
                cases.push(vec![antichain_of(elements.iter().cloned())]);
                if next(4) == 0 {
                    let (a, b): (Vec<TDataTime>, Vec<TDataTime>) = elements.into_iter().partition(|_| next(2) == 0);
                    cases.push(vec![antichain_of(a), antichain_of(b)]);
                }
            }
        }
        assert!(cases.len() > 1_152);
        let shapes: [&[&[TDataTime]]; 9] = [
            &[&[TDataTime::TimePoint(4)]],
            &[&[TDataTime::Interval(2, 5)]],
            &[&[TDataTime::open(3)]],
            &[&[TDataTime::Top]],
            &[&[]],
            &[&[TDataTime::Top], &[TDataTime::open(6)]],
            &[&[TDataTime::TimePoint(MAX)]],
            &[&[TDataTime::TimePoint(2), TDataTime::Interval(5, MAX - 1)]],
            &[&[TDataTime::TimePoint(MAX - 1)], &[TDataTime::Interval(1, 2), TDataTime::open(9)]],
        ];
        for shape in shapes {
            cases.push(shape.iter().map(|els| antichain_of(els.iter().cloned())).collect());
        }

        let mut source_view = SettledView::new();
        for fs in &cases {
            let refs: Vec<&MutableAntichain<TDataTime>> = fs.iter().collect();
            source_view.reread(fs.iter().map(|f| f.frontier()));
            for pending in &pendings {
                let mut n = TpNotifier { pending: pending.clone() };
                let mut got = Vec::new();
                n.for_each_settled(&source_view, |tp| got.push(tp));
                let (mut legacy_pending, mut legacy_got) = (pending.clone(), Vec::new());
                legacy::for_each_settled(&mut legacy_pending, &refs, |tp| legacy_got.push(tp));
                let at = || fs.iter().map(|f| f.frontier().to_vec()).collect::<Vec<_>>();
                assert_eq!(got, legacy_got, "delivered from {pending:?} over {:?}", at());
                assert_eq!(n.pending, legacy_pending, "left of {pending:?} over {:?}", at());
                assert_eq!(n.has_pending(), !legacy_pending.is_empty());
            }
        }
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
            n.for_each(&view(fs), |tp| got.push(tp));
            got
        };
        // live islands at the start of the stamp, none containing it
        let (a, b) = (antichain(&[(5, 5), open(20)]), antichain(&[(3, 6), open(30)]));
        assert_eq!(deliver(&[&a, &b]), vec![5]);
        let mut by_tp = notifier(&[5]);
        let mut got = Vec::new();
        by_tp.for_each_settled(&view(&[&a, &b]), |tp| got.push(tp));
        assert!(got.is_empty());
        // an island or a tail containing it holds it
        assert!(deliver(&[&antichain(&[(4, 9), open(20)])]).is_empty());
        assert!(deliver(&[&antichain(&[open(5)])]).is_empty());
        assert_eq!(deliver(&[&antichain(&[open(6)])]), vec![5]);
        assert_eq!(deliver(&[&antichain(&[]), &antichain(&[(9, 9)])]), vec![5]);
    }

    /// Containment is per frontier element, not per live stretch: a stamp
    /// spanning two adjacent elements is delivered although every time point
    /// of it is live, and a stamp inside an element that reaches across
    /// another element's tail is held although the live stretch is cut at
    /// the tail.
    #[test]
    fn stamp_containment_reads_the_unmerged_elements() {
        let deliver = |stamp: TDataTime, fs: &[&MutableAntichain<TDataTime>]| {
            let mut n = StampNotifier::default();
            n.notify_at(&stamp);
            let mut got = Vec::new();
            n.for_each(&view(fs), |tp| got.push(tp));
            got
        };
        let adjacent = antichain(&[(4, 6), (7, 9), open(20)]);
        assert_eq!(deliver(TDataTime::covering(5, 8), &[&adjacent]), vec![5]);
        let across = antichain_of([TDataTime::Interval(3, 6), TDataTime::open(4)]);
        assert_eq!(across.frontier().len(), 2);
        assert!(deliver(TDataTime::covering(3, 5), &[&across]).is_empty());
    }

    /// One delivery of the view notifier equals one of the frozen legacy
    /// notifier: the same lowest time points in the same order, the same
    /// pending stamps left. A delivery is a pure function of (pending,
    /// frontiers). Two inputs, the lhs every antichain of at most two
    /// elements on 0..=5 and the rhs every one of at most one (each with the
    /// empty one and `{Top}`), pooled as the anti-joins pool them; pending
    /// stamps from at most two requests out of the 21 stamps on 0..=5 and
    /// `Top`.
    #[test]
    fn view_stamp_delivery_is_the_legacy_delivery() {
        use crate::progress::frontier_domain::antichains;
        let mut stamps: Vec<TDataTime> = vec![TDataTime::Top];
        for lo in 0..=5 {
            stamps.extend((lo..=5).map(|hi| TDataTime::covering(lo, hi)));
        }
        assert_eq!(stamps.len(), 22);
        let mut requests: Vec<Vec<&TDataTime>> = vec![Vec::new()];
        for (i, a) in stamps.iter().enumerate() {
            requests.push(vec![a]);
            requests.extend(stamps[i + 1..].iter().map(|b| vec![a, b]));
        }
        let pendings: Vec<StampNotifier> = requests
            .iter()
            .map(|r| {
                let mut n = StampNotifier::default();
                r.iter().for_each(|stamp| n.notify_at(stamp));
                n
            })
            .collect();
        let held = |a: &timely::progress::Antichain<TDataTime>| antichain_of(a.iter().cloned());
        let (lhs, rhs) = (antichains(5, 2), antichains(5, 1));
        let mut data = SettledView::new();
        for a in &lhs {
            for b in &rhs {
                let fs = [held(a), held(b)];
                let refs = [&fs[0], &fs[1]];
                data.reread(fs.iter().map(|f| f.frontier()));
                for pending in &pendings {
                    let mut n = StampNotifier { pending: pending.pending.clone(), due: Vec::new() };
                    let mut got = Vec::new();
                    n.for_each(&data, |lo| got.push(lo));
                    let (mut legacy_pending, mut legacy_got) = (pending.pending.clone(), Vec::new());
                    legacy::stamp_for_each(&mut legacy_pending, &refs, |lo| legacy_got.push(lo));
                    assert_eq!(got, legacy_got, "delivered from {:?} over {a:?}, {b:?}", pending.pending);
                    assert_eq!(n.pending, legacy_pending, "left of {:?} over {a:?}, {b:?}", pending.pending);
                }
            }
        }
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
                n.for_each(&view(&fs), |lo| {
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
