//! What an operator still owes ([`OwedSet`]), published as its capability set
//! at the end of each activation, and a future operator's rule floor
//! ([`RuleFloor`]), whose owed set is the complement of what its release has
//! freed.
//!
//! An operator emits only under a capability it holds, so the set it
//! publishes is its promise of where it may still emit: every time point at
//! which it can still give a verdict lies inside one of its elements, and the
//! output frontier passes everything else. Each activation computes the set
//! afresh and downgrades to it as its last statement, so every emission of
//! the activation minted from the set held before.

use crate::core::run::{Run, RunSet};
use crate::types::{clip_to_held, TDataTime};
use timely::dataflow::operators::CapabilitySet;
use timely::order::PartialOrder;

/// What an operator still owes, published as its capability set at the end
/// of an activation.
///
/// Guaranteed elements are clipped to what the set can still hold
/// (`types::clip_to_held`), never dropped silently: one with nothing left to
/// clip to is a lost claim, which debug and checks builds refuse ("owed
/// element .. has no covering parent"). Best-effort elements (claims on a
/// port whose arrivals mint a capability of their own) are kept only where a
/// held capability parents them. The buffers are reused, so an operator that
/// keeps its set allocates nothing once warm.
#[derive(Clone, Debug, Default)]
pub struct OwedSet {
    guaranteed: Vec<TDataTime>,
    best_effort: Vec<TDataTime>,
    /// The capability times the last downgrade read.
    current: Vec<TDataTime>,
    /// The last downgrade's target.
    target: Vec<TDataTime>,
}

impl OwedSet {
    /// Empties the set and keeps its capacity.
    pub fn clear(&mut self) {
        self.guaranteed.clear();
        self.best_effort.clear();
    }

    pub fn push_guaranteed(&mut self, el: TDataTime) {
        self.guaranteed.push(el);
    }

    pub fn push_best_effort(&mut self, el: TDataTime) {
        self.best_effort.push(el);
    }

    /// The guaranteed elements, in the order they were pushed.
    pub fn guaranteed(&self) -> &[TDataTime] {
        &self.guaranteed
    }

    /// The set becomes the complement of `runs` from time point 0, owed as
    /// guaranteed elements: one per gap, then `open(end)`, where `end` lies
    /// one past the highest time point of `runs` (0 when there is none).
    /// `runs` ascend by `lo`; they may overlap or touch.
    ///
    /// With a `ceiling`, the bounded elements are clipped to it (a gap that
    /// starts above it goes), and `open(end)` stays only while
    /// `end <= ceiling` (the LETPAST twins' strict rule). Nothing at all is
    /// owed when `drained`. Returns `end`.
    pub fn set_complement(
        &mut self,
        runs: impl IntoIterator<Item = Run>,
        ceiling: Option<usize>,
        drained: bool,
    ) -> usize {
        self.clear();
        let mut end = 0usize;
        for Run { lo, hi } in runs {
            if lo > end && !drained {
                // The ceiling only ever shrinks an element, so it stays
                // inside the one that held it.
                let top = ceiling.map_or(lo - 1, |c| c.min(lo - 1));
                if end <= top {
                    self.guaranteed.push(TDataTime::covering(end, top));
                }
            }
            end = end.max(hi.saturating_add(1));
        }
        // At `end == ceiling` the open element is still published: on a
        // LETPAST loop the operator's own capability then comes back as
        // `open(ceiling + 1)`, and what is parked at the last time point keeps
        // a capability for one more round. Leaving it out there loses every
        // verdict at that time point.
        if !drained && ceiling.is_none_or(|c| end <= c) {
            self.guaranteed.push(TDataTime::open(end));
        }
        end
    }

    /// The parked-state floor: `open(pending)` joins the guaranteed elements
    /// unless an element of either kind holds `pending`, the lowest position
    /// at which a verdict is still parked.
    pub fn ensure_covers(&mut self, pending: Option<usize>) {
        let Some(pending) = pending else {
            return;
        };
        if !self.guaranteed.iter().chain(&self.best_effort).any(|el| el.covers(pending)) {
            self.guaranteed.push(TDataTime::open(pending));
        }
    }

    /// Downgrades `caps` to the set ([`target`](Self::target)) and empties
    /// the set. Debug and checks builds panic on a guaranteed element with
    /// nothing left to clip to; release builds leave it out.
    pub fn downgrade(&mut self, caps: &mut CapabilitySet<TDataTime>) {
        let mut current = std::mem::take(&mut self.current);
        current.clear();
        current.extend(caps.iter().map(|c| c.time().clone()));
        let (_, lost) = self.target(&current);
        // A GUARANTEED element with nothing left to clip to is a LOST claim:
        // any output later computed inside it becomes unmintable. Debug and
        // checks builds refuse it, so that holes surface wherever the checks
        // build runs.
        if cfg!(any(debug_assertions, feature = "checks")) {
            assert!(
                lost == 0,
                "owed element {:?} has no covering parent in caps {current:?}: a lost claim, which debug and checks builds refuse",
                self.guaranteed.iter().find(|el| clip_to_held(&current, el).is_none()).unwrap()
            );
        }
        // An owed set the capabilities already hold, element for element,
        // leaves them as they are: re-minting it would retire and mint the same
        // times, which changes nothing but costs a pointstamp exchange.
        if self.target != current {
            caps.downgrade(&self.target);
        }
        self.current = current;
        self.clear();
    }

    /// The target of a downgrade from the capability times `current`, and
    /// how many guaranteed elements it loses: each guaranteed element clipped
    /// to what `current` can still hold, a lost one left out, then each
    /// best-effort element that a time of `current` parents, both in the
    /// order pushed. The set itself is unchanged.
    pub(crate) fn target(&mut self, current: &[TDataTime]) -> (&[TDataTime], usize) {
        self.target.clear();
        let mut lost = 0;
        for el in &self.guaranteed {
            match clip_to_held(current, el) {
                Some(held) => self.target.push(held),
                None => lost += 1,
            }
        }
        // A best-effort element is not clipped. It claims a live stretch of a
        // port whose arrivals mint a capability of their own, which covers
        // what an arrival causes, so dropping a claim nothing parents keeps
        // that coverage. On a LETPAST cycle such a stretch can lie below the
        // floor already published, and holding a capability the operator
        // would otherwise give up risks a deadlock there rather than a lost
        // verdict. The guaranteed elements carry the soundness obligation.
        let parented = self.best_effort.iter().filter(|el| current.iter().any(|c| c.less_equal(el)));
        self.target.extend(parented.cloned());
        (&self.target, lost)
    }
}

/// A future operator's rule floor: the stretches its release has freed,
/// merged and only ever growing, and as its owed set their complement from
/// time point 0.
///
/// A stretch is freed once the release has emitted everything the operator
/// derives there: below the cut-off of a settled stretch, where every window
/// ends inside it ([`absorb`](Self::absorb)), or as an erosion emits it
/// ([`release`](Self::release)).
#[derive(Clone, Debug, Default)]
pub struct RuleFloor {
    released: RunSet,
    owed: OwedSet,
}

impl RuleFloor {
    /// Frees, for each settled stretch `[lo, hi]` of `stretches`, the time
    /// points `[lo, a - 1]` below its cut-off `a = cut_off(hi)` (the
    /// operator's `release_cut_off`) when `a > lo`; a stretch without a
    /// cut-off frees nothing.
    pub fn absorb(
        &mut self,
        stretches: impl IntoIterator<Item = Run>,
        mut cut_off: impl FnMut(usize) -> Option<usize>,
    ) {
        for Run { lo, hi } in stretches {
            match cut_off(hi) {
                Some(a) if a > lo => self.released.insert(Run::new(lo, a - 1)),
                _ => {}
            }
        }
    }

    /// Frees `run`, a stretch an erosion has released, so that the floor
    /// gives up exactly what the erosion emitted.
    pub fn release(&mut self, run: Run) {
        self.released.insert(run);
    }

    /// The owed set: nothing when `drained`, else the complement of what was
    /// freed.
    pub fn owed(&mut self, drained: bool) -> &mut OwedSet {
        self.owed.set_complement(self.released.as_slice().iter().copied(), None, drained);
        &mut self.owed
    }
}

/// The owed sets as the operators computed them before `OwedSet` and
/// `RuleFloor`, frozen: the oracles of the tests, one copy per shape. What a
/// block read from its operator is a parameter.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::core::run::Run;
    use crate::types::{clip_to_held, TDataTime};
    use timely::order::PartialOrder;

    /// `until_finite`'s rule floor (`eventually_finite`, `eventually_agg`
    /// and `neg_until` wrote the same block), with `cut_off` its
    /// `release_cut_off(hi, b, obs)`.
    pub(crate) fn rule_floor(
        released_acc: &mut Vec<(usize, usize)>,
        stretches: impl IntoIterator<Item = Run>,
        mut cut_off: impl FnMut(usize) -> Option<usize>,
        rdrained: bool,
    ) -> Vec<TDataTime> {
        for Run { lo, hi } in stretches {
            let Some(a) = cut_off(hi) else {
                continue;
            };
            if a > lo {
                released_acc.push((lo, a - 1));
            }
        }
        released_acc.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for (lo, hi) in released_acc.drain(..) {
            match merged.last_mut() {
                Some((_, mh)) if lo <= mh.saturating_add(1) => *mh = (*mh).max(hi),
                _ => merged.push((lo, hi)),
            }
        }
        *released_acc = merged;
        if rdrained {
            Vec::new()
        } else {
            let mut o: Vec<TDataTime> = Vec::new();
            let mut cursor = 0usize;
            for (lo, hi) in released_acc.iter().copied() {
                if lo > cursor {
                    o.push(TDataTime::covering(cursor, lo - 1));
                }
                cursor = cursor.max(hi.saturating_add(1));
            }
            o.push(TDataTime::open(cursor));
            o
        }
    }

    /// `until_agg`'s rule floor, which takes the stretches its erosion
    /// released (`eroded`).
    pub(crate) fn rule_floor_taking(
        released_acc: &mut Vec<(usize, usize)>,
        eroded: &mut Vec<(usize, usize)>,
        rdrained: bool,
    ) -> Vec<TDataTime> {
        released_acc.append(eroded);
        released_acc.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for (lo, hi) in released_acc.drain(..) {
            match merged.last_mut() {
                Some((_, mh)) if lo <= mh.saturating_add(1) => *mh = (*mh).max(hi),
                _ => merged.push((lo, hi)),
            }
        }
        *released_acc = merged;
        if rdrained {
            Vec::new()
        } else {
            let mut o: Vec<TDataTime> = Vec::new();
            let mut cursor = 0usize;
            for (lo, hi) in released_acc.iter().copied() {
                if lo > cursor {
                    o.push(TDataTime::covering(cursor, lo - 1));
                }
                cursor = cursor.max(hi.saturating_add(1));
            }
            o.push(TDataTime::open(cursor));
            o
        }
    }

    /// The LETPAST relational operators' complement of what they declare
    /// settled (`letpast_owed`), cut at the time domain's `ceiling`.
    pub(crate) fn letpast_complement(declared: &[Run], ceiling: Option<usize>) -> Vec<TDataTime> {
        let mut owed = Vec::new();
        let mut cursor = 0usize;
        for run in declared {
            if run.lo > cursor {
                let end = ceiling.map_or(run.lo - 1, |c| (run.lo - 1).min(c));
                if cursor <= end {
                    owed.push(TDataTime::covering(cursor, end));
                }
            }
            cursor = cursor.max(run.hi.saturating_add(1));
        }
        if ceiling.map_or(true, |c| cursor <= c) {
            owed.push(TDataTime::open(cursor));
        }
        owed
    }

    /// PREVIOUS off the cycle: the complement of its inputs' settled
    /// stretches shifted up by one, time point 0 staying 0.
    pub(crate) fn prev_complement(stretches: impl IntoIterator<Item = Run>, drained: bool) -> Vec<TDataTime> {
        if drained {
            Vec::new()
        } else {
            let mut o: Vec<TDataTime> = Vec::new();
            let mut cursor = 0usize;
            for Run { lo, hi } in stretches {
                let olo = if lo == 0 { 0 } else { lo + 1 };
                let ohi = hi + 1;
                if olo > cursor {
                    o.push(TDataTime::covering(cursor, olo - 1));
                }
                cursor = cursor.max(ohi.saturating_add(1));
            }
            o.push(TDataTime::open(cursor));
            o
        }
    }

    /// `since_agg`'s and `once_agg`'s parked-state floor, with `pending`
    /// their lowest parked position.
    pub(crate) fn parked_floor(
        owed: (Vec<TDataTime>, Vec<TDataTime>),
        pending: Option<usize>,
    ) -> (Vec<TDataTime>, Vec<TDataTime>) {
        let mut owed = owed;
        if let Some(pending) = pending {
            let covered = owed.0.iter().chain(owed.1.iter()).any(|el| {
                el.bounds()
                    .is_some_and(|(lo, hi)| lo <= pending && pending <= hi)
            });
            if !covered {
                owed.0.push(TDataTime::open(pending));
            }
        }
        owed
    }

    /// The downgrade every operator called before `OwedSet::downgrade`
    /// (`types::downgrade_owed_hulls`, removed), up to the downgrade itself,
    /// with `current` the capability times it read: the target, and how many
    /// guaranteed elements its debug assertion reported lost.
    pub(crate) fn downgrade_target(
        current: &[TDataTime],
        owed: (Vec<TDataTime>, Vec<TDataTime>),
    ) -> (Vec<TDataTime>, usize) {
        let (guaranteed, best_effort) = owed;
        let mut lost = 0;
        let mut target: Vec<TDataTime> = guaranteed
            .into_iter()
            .filter_map(|el| {
                let held = clip_to_held(current, &el);
                lost += usize::from(held.is_none());
                held
            })
            .collect();
        target.extend(
            best_effort
                .into_iter()
                .filter(|el| current.iter().any(|c| c.less_equal(el))),
        );
        (target, lost)
    }
}

#[cfg(test)]
mod tests {
    use super::{legacy, OwedSet, RuleFloor};
    use crate::core::run::Run;
    use crate::progress::frontier_domain::elements_on;
    use crate::types::TDataTime::{self, TimePoint};
    use timely::dataflow::operators::CapabilitySet;

    /// Every list of at most `n` items, each grown by an item of `items`
    /// that `fits` the list so far.
    fn lists<T: Clone>(items: &[T], n: usize, fits: impl Fn(&[T], &T) -> bool) -> Vec<Vec<T>> {
        let mut out = vec![Vec::new()];
        let mut from = 0;
        for _ in 0..n {
            let to = out.len();
            for i in from..to {
                let list = out[i].clone();
                for item in items.iter().filter(|item| fits(&list, item)) {
                    let mut next = list.clone();
                    next.push(item.clone());
                    out.push(next);
                }
            }
            from = to;
        }
        out
    }

    /// Every list of at most `n` items, in every order, repeats included.
    fn any_lists<T: Clone>(items: &[T], n: usize) -> Vec<Vec<T>> {
        lists(items, n, |_, _| true)
    }

    /// Every set of at most `n` distinct items, each once, ascending.
    fn sets<T: Clone + Ord>(items: &[T], n: usize) -> Vec<Vec<T>> {
        lists(items, n, |set, item| set.last().map_or(true, |last| last < item))
    }

    /// The elements of `owed` become `guaranteed` and `best_effort`.
    fn fill(owed: &mut OwedSet, guaranteed: &[TDataTime], best_effort: &[TDataTime]) {
        owed.clear();
        guaranteed.iter().for_each(|el| owed.push_guaranteed(el.clone()));
        best_effort.iter().for_each(|el| owed.push_best_effort(el.clone()));
    }

    /// `set_complement` over every list of at most three runs on 0..=9
    /// ascending by `lo`, overlapping and touching ones included (41,086
    /// lists), at every ceiling (none and 0..=10), drained or not. Its
    /// elements are, in order, the LETPAST twins' (`letpast_complement`)
    /// and, without a ceiling, the rule floors' over the runs themselves
    /// (`rule_floor` with nothing freed before and the cut-off one past each
    /// run's top) and, fed the runs shifted as PREVIOUS shifts them, its own
    /// (`prev_complement`); drained, there are none. `end` lies one past the
    /// highest time point of the runs it was fed. One set is reused
    /// throughout.
    #[test]
    fn set_complement_is_each_frozen_complement() {
        fn end_of(runs: &[Run]) -> usize {
            runs.iter().map(|r| r.hi + 1).max().unwrap_or(0)
        }
        let runs: Vec<Run> = (0..=9).flat_map(|lo| (lo..=9).map(move |hi| Run::new(lo, hi))).collect();
        let run_lists = lists(&runs, 3, |list, run| list.last().map_or(true, |last| last.lo <= run.lo));
        assert_eq!(run_lists.len(), 41_086);
        let mut owed = OwedSet::default();
        for runs in &run_lists {
            let shifted: Vec<Run> =
                runs.iter().map(|r| Run::new(if r.lo == 0 { 0 } else { r.lo + 1 }, r.hi + 1)).collect();
            for drained in [false, true] {
                for ceiling in [None].into_iter().chain((0..=10).map(Some)) {
                    let at = format!("{runs:?}, ceiling {ceiling:?}, drained {drained}");
                    assert_eq!(owed.set_complement(runs.iter().copied(), ceiling, drained), end_of(runs), "{at}");
                    let want = if drained { Vec::new() } else { legacy::letpast_complement(runs, ceiling) };
                    assert_eq!(owed.guaranteed(), want, "{at}");
                    assert!(owed.best_effort.is_empty(), "{at}");
                }
                let at = format!("{runs:?}, drained {drained}");
                owed.set_complement(runs.iter().copied(), None, drained);
                let want = legacy::rule_floor(&mut Vec::new(), runs.iter().copied(), |hi| Some(hi + 1), drained);
                assert_eq!(owed.guaranteed(), want, "rule floor of {at}");
                assert_eq!(owed.set_complement(shifted.iter().copied(), None, drained), end_of(&shifted), "{at}");
                let want = legacy::prev_complement(runs.iter().copied(), drained);
                assert_eq!(owed.guaranteed(), want, "PREVIOUS of {at}");
            }
        }
    }

    /// The cut-off tables of the rule floor test, by the top of a stretch: a
    /// stretch freed whole, freed but its top, and freed whole at an even
    /// top and not at all at an odd one.
    const CUT_OFFS: [fn(usize) -> Option<usize>; 3] =
        [|hi| Some(hi + 1), |hi| Some(hi), |hi| (hi % 2 == 0).then_some(hi + 1)];

    /// A rule floor that absorbs each step's stretches and one released the
    /// stretches they free, each next to the frozen body it replaces and
    /// what that body has freed.
    #[derive(Clone, Default)]
    struct Floors {
        absorbing: RuleFloor,
        absorbed_acc: Vec<(usize, usize)>,
        taking: RuleFloor,
        taken_acc: Vec<(usize, usize)>,
    }

    /// The maximal stretches of the set bits of `bits`.
    fn stretches_of(bits: u32) -> Vec<Run> {
        let mut out: Vec<Run> = Vec::new();
        for tp in (0..32).filter(|tp| bits & (1 << tp) != 0) {
            match out.last_mut() {
                Some(last) if last.hi + 1 == tp => last.hi = tp,
                _ => out.push(Run::point(tp)),
            }
        }
        out
    }

    fn pairs(floor: &RuleFloor) -> Vec<(usize, usize)> {
        floor.released.as_slice().iter().map(|r| (r.lo, r.hi)).collect()
    }

    /// One activation of every floor with the last set of `path` settled (a
    /// bit per time point): each floor has freed what its frozen body has,
    /// and owes what that body owed, drained and not.
    fn step(path: &[u32], floors: &mut [Floors; 3]) {
        let stretches = stretches_of(*path.last().unwrap());
        for (table, (f, cut_off)) in floors.iter_mut().zip(CUT_OFFS).enumerate() {
            let at = || format!("settled {path:x?}, cut-off table {table}");
            f.absorbing.absorb(stretches.iter().copied(), cut_off);
            let want_drained = legacy::rule_floor(&mut f.absorbed_acc, stretches.iter().copied(), cut_off, true);
            let want_live = legacy::rule_floor(&mut f.absorbed_acc, std::iter::empty(), cut_off, false);
            assert_eq!(pairs(&f.absorbing), f.absorbed_acc, "{}", at());
            assert_eq!(f.absorbing.owed(true).guaranteed(), want_drained, "{}", at());
            assert_eq!(f.absorbing.owed(false).guaranteed(), want_live, "{}", at());

            let freed: Vec<Run> = stretches
                .iter()
                .filter_map(|r| cut_off(r.hi).filter(|a| *a > r.lo).map(|a| Run::new(r.lo, a - 1)))
                .collect();
            freed.iter().for_each(|run| f.taking.release(*run));
            let mut eroded: Vec<(usize, usize)> = freed.iter().map(|r| (r.lo, r.hi)).collect();
            let want_drained = legacy::rule_floor_taking(&mut f.taken_acc, &mut eroded, true);
            let want_live = legacy::rule_floor_taking(&mut f.taken_acc, &mut Vec::new(), false);
            assert_eq!(pairs(&f.taking), f.taken_acc, "{}", at());
            assert_eq!(f.taking.owed(true).guaranteed(), want_drained, "{}", at());
            assert_eq!(f.taking.owed(false).guaranteed(), want_live, "{}", at());
        }
    }

    /// Every chain of at most four settled sets on 0..=7, each containing
    /// the one before (462,978 steps, walked as a prefix-shared tree), under
    /// each cut-off table, each set fed as its maximal stretches: `absorb`
    /// and the until_finite floor (`rule_floor`), and `release` of the
    /// stretches those free and the until_agg floor (`rule_floor_taking`),
    /// free the same and owe the same elements in order after every step,
    /// drained never or at the last step only.
    #[test]
    fn a_rule_floor_is_the_frozen_rule_floor_at_every_step() {
        fn walk(path: &mut Vec<u32>, floors: &[Floors; 3], steps: &mut usize) {
            if path.len() == 4 {
                return;
            }
            let settled = path.last().copied().unwrap_or(0);
            let free = !settled & 0xff;
            // `settled` with each subset of the rest
            let mut more = free;
            loop {
                path.push(settled | more);
                let mut floors = floors.clone();
                step(path, &mut floors);
                *steps += 1;
                walk(path, &floors, steps);
                path.pop();
                if more == 0 {
                    break;
                }
                more = (more - 1) & free;
            }
        }
        let mut steps = 0;
        walk(&mut Vec::new(), &Default::default(), &mut steps);
        assert_eq!(steps, 256 + 6_561 + 65_536 + 390_625);
    }

    /// `ensure_covers` over every guaranteed list of at most two elements and
    /// best-effort list of at most one, bounded or open on 0..=6, at every
    /// parked position (none and 0..=7): its elements of either kind are the
    /// parked-state floor's (`parked_floor`), in order.
    #[test]
    fn ensure_covers_is_the_parked_state_floor() {
        let els = elements_on(6);
        let (guaranteed, best_effort) = (any_lists(&els, 2), any_lists(&els, 1));
        assert_eq!((guaranteed.len(), best_effort.len()), (1_261, 36));
        let mut owed = OwedSet::default();
        for g in &guaranteed {
            for b in &best_effort {
                for pending in [None].into_iter().chain((0..=7).map(Some)) {
                    fill(&mut owed, g, b);
                    owed.ensure_covers(pending);
                    let (want_g, want_b) = legacy::parked_floor((g.clone(), b.clone()), pending);
                    let at = || format!("guaranteed {g:?}, best effort {b:?}, pending {pending:?}");
                    assert_eq!(owed.guaranteed(), want_g, "{}", at());
                    assert_eq!(owed.best_effort, want_b, "{}", at());
                }
            }
        }
    }

    /// `target` against the frozen downgrade for capability times `caps` and
    /// the owed elements `g` and `b`; the set itself stays as it was.
    fn assert_target_is_frozen(owed: &mut OwedSet, caps: &[TDataTime], g: &[TDataTime], b: &[TDataTime]) {
        fill(owed, g, b);
        let (want, want_lost) = legacy::downgrade_target(caps, (g.to_vec(), b.to_vec()));
        let (target, lost) = owed.target(caps);
        let at = || format!("caps {caps:?}, guaranteed {g:?}, best effort {b:?}");
        assert_eq!(target, want, "{}", at());
        assert_eq!(lost, want_lost, "{}", at());
        assert_eq!((owed.guaranteed(), &owed.best_effort[..]), (g, b), "{}", at());
    }

    /// The capability times of the target tests: bounded, open and `Top` on
    /// 0..=6. A downgrade reads them as a set: neither their order nor a
    /// repeat changes a clip or a parent.
    fn capability_times() -> Vec<TDataTime> {
        let mut times = elements_on(6);
        times.push(TDataTime::Top);
        times
    }

    /// `target` keeps, clips, moves up or loses each guaranteed element and
    /// keeps or drops each best-effort element as the frozen downgrade did:
    /// every set of at most three capability times (7,807) with each bounded
    /// or open element on 0..=7 as the one guaranteed or the one best-effort
    /// element, the lost count included, so that the debug assertion reports
    /// exactly where the old one did.
    #[test]
    fn target_treats_each_element_as_the_frozen_downgrade() {
        let caps = sets(&capability_times(), 3);
        assert_eq!(caps.len(), 7_807);
        let els = elements_on(7);
        let mut owed = OwedSet::default();
        for c in &caps {
            assert_target_is_frozen(&mut owed, c, &[], &[]);
            for el in &els {
                assert_target_is_frozen(&mut owed, c, std::slice::from_ref(el), &[]);
                assert_target_is_frozen(&mut owed, c, &[], std::slice::from_ref(el));
            }
        }
    }

    /// `target` keeps the frozen downgrade's order and lost count over every
    /// guaranteed list of at most two elements and best-effort list of at
    /// most one, bounded or open on 0..=7, under every set of at most one
    /// capability time. Each element is treated on its own (the test above),
    /// so one capability gives every outcome: kept, clipped, moved up to the
    /// open element, lost; parented or dropped.
    #[test]
    fn target_keeps_the_frozen_order_and_count() {
        let caps = sets(&capability_times(), 1);
        let els = elements_on(7);
        let (guaranteed, best_effort) = (any_lists(&els, 2), any_lists(&els, 1));
        assert_eq!((caps.len(), guaranteed.len(), best_effort.len()), (37, 1_981, 45));
        let mut owed = OwedSet::default();
        for c in &caps {
            for g in &guaranteed {
                for b in &best_effort {
                    assert_target_is_frozen(&mut owed, c, g, b);
                }
            }
        }
    }

    /// On a real capability set the downgrade holds exactly its target, in
    /// order, and empties the owed set: from the root capability to a
    /// bounded and an open element and a best-effort claim they parent; then
    /// to a claim reaching below what is held (clipped), one wholly below it
    /// (moved up to the open element), an open one and a best-effort claim
    /// nothing parents (dropped); then to nothing.
    #[test]
    fn a_downgrade_holds_its_target_and_empties_the_set() {
        use timely::container::CapacityContainerBuilder;
        use timely::dataflow::operators::generic::operator::source;
        let steps = [
            (
                vec![TDataTime::covering(2, 4), TDataTime::open(7)],
                vec![TDataTime::open(9)],
                vec![TDataTime::covering(2, 4), TDataTime::open(7), TDataTime::open(9)],
            ),
            (
                vec![TDataTime::covering(0, 3), TDataTime::covering(0, 5), TDataTime::open(8)],
                vec![TimePoint(5)],
                vec![TDataTime::covering(2, 3), TimePoint(7), TDataTime::open(8)],
            ),
            (vec![], vec![], vec![]),
        ];
        timely::execute_directly(move |worker| {
            worker.dataflow::<TDataTime, _, _>(|scope| {
                source::<_, CapacityContainerBuilder<Vec<()>>, _, _>(scope, "Owed", |capability, _| {
                    let mut caps = CapabilitySet::from_elem(capability);
                    let mut owed = OwedSet::default();
                    for (guaranteed, best_effort, held) in steps {
                        fill(&mut owed, &guaranteed, &best_effort);
                        owed.downgrade(&mut caps);
                        let times: Vec<TDataTime> = caps.iter().map(|c| c.time().clone()).collect();
                        assert_eq!(times, held, "owed {guaranteed:?}, best effort {best_effort:?}");
                        assert!(owed.guaranteed().is_empty() && owed.best_effort.is_empty());
                    }
                    |_output| {}
                });
            });
        });
    }

    /// A guaranteed element that nothing held can host is a lost claim,
    /// which the downgrade refuses in debug and checks builds.
    #[test]
    #[cfg_attr(
        not(any(debug_assertions, feature = "checks")),
        ignore = "what it checks is the lost-claim check of debug and checks builds in OwedSet::downgrade"
    )]
    #[should_panic(
        expected = "owed element Interval(3, 18446744073709551615) has no covering parent in caps []: a lost claim"
    )]
    fn a_lost_claim_is_refused_in_debug_and_checks_builds() {
        let mut owed = OwedSet::default();
        owed.push_guaranteed(TDataTime::open(3));
        owed.downgrade(&mut CapabilitySet::new());
    }
}
