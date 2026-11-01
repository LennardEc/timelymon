//! What a selection of input frontiers settles, read once per activation.
//!
//! [`SettledView`] is the one reader that turns input frontiers into a
//! settled set; [`SettledCut`] answers the bounded queries against it for one
//! caller's end of stream. Nothing here knows about timestamps: whether a
//! time point already has its timestamp is no fact of the frontiers. A view
//! whose selection includes the time input (a [`TimedView`], or a union with
//! the time input's view) settles a time point only once its time message
//! has arrived, so by the timestamp contract (a time point gets its timestamp
//! before it is settled) a time point it settles has its timestamp. A view of
//! data inputs alone can settle a time point whose timestamp has not arrived
//! yet: its time message can trail the facts (at two or more workers it can
//! still be in flight on another worker when the facts' frontier passes it).
//!
//! The live set of an input is the union of its frontier elements' ranges
//! (reverse containment: nothing above `Interval(lo, hi)` reaches outside
//! `[lo, hi]`). An element whose `hi` is `usize::MAX` is OPEN, live from `lo`
//! on (`TimePoint(usize::MAX)` included, as every legacy reader reads it);
//! `Top` is live nowhere. The live set of several inputs is the union of
//! theirs, so their settled set is the intersection (formal `compl_set` of
//! Union/Join/AntiJoin, OOOMon/Spec.thy:91-93).
//!
//! The view keeps that live set as its live stretches (the bounded elements,
//! merged) below its tail (the lowest open element). A live stretch reaching
//! the tail is clipped below it, never merged into it: `[3, 4]` with tail 5
//! stays a stretch and the tail stays 5, because readers scan up to the tail
//! (`scan_end`) and stop there.

use crate::core::run::{GapsIn, Run, RunSet};
use crate::progress::frontiers::{Frontiers, InputSet};
use crate::progress::trace_domain::TraceDomain;
use crate::types::{Intervals, TDataTime};
use timely::progress::frontier::AntichainRef;

/// What a selection of input frontiers settles: the complement of the union
/// of their live sets, with no end of stream (the caller's `cut(eos)` adds
/// it). Reread once per activation; lent by reference.
#[derive(Clone, Debug, Default)]
pub struct SettledView {
    /// Every bounded frontier element read, sorted by `(lo, hi)`, duplicates
    /// kept; open elements have `hi == usize::MAX`.
    elements: Vec<Run>,
    /// The non-open elements merged, cut strictly below `tail`; an element
    /// starting at or above the tail adds nothing.
    live_stretches: RunSet,
    /// The lowest `lo` of an open element, if any input has one.
    tail: Option<usize>,
    /// Some input read was exactly `{Top}` (non-empty, no bounded element).
    any_top_only: bool,
}

impl SettledView {
    /// The view of no input: nothing live.
    pub fn new() -> SettledView {
        SettledView::default()
    }

    /// A view of `fs`, for tests and one-off readers.
    pub fn read(fs: &[AntichainRef<'_, TDataTime>]) -> SettledView {
        let mut view = SettledView::new();
        view.reread(fs.iter().copied());
        view
    }

    /// Reads `fs` afresh, reusing the buffers: no allocation once warm.
    pub fn reread<'f>(&mut self, fs: impl IntoIterator<Item = AntichainRef<'f, TDataTime>>) {
        self.elements.clear();
        self.any_top_only = false;
        for f in fs {
            let before = self.elements.len();
            self.elements.extend(f.iter().filter_map(TDataTime::bounds).map(|(lo, hi)| Run { lo, hi }));
            self.any_top_only |= !f.is_empty() && self.elements.len() == before;
        }
        self.settle();
        if crate::core::diag::diag().clamp_hit {
            if let (Some(lo), Some(tail)) = (self.clamp_hit(), self.tail) {
                eprintln!(
                    "[CLAMP-HIT] live stretch lo={lo} would have claimed up to {} but tail={tail} caps it at {}",
                    lo - 1,
                    tail - 1
                );
            }
        }
    }

    /// The view of the inputs of `views` together: what one reread of all
    /// their frontiers gives.
    pub fn union(views: &[&SettledView]) -> SettledView {
        let mut view = SettledView::new();
        for v in views {
            view.elements.extend_from_slice(&v.elements);
            view.any_top_only |= v.any_top_only;
        }
        view.settle();
        view
    }

    /// The live set of the elements read: sorted, the tail and the live
    /// stretches below it.
    fn settle(&mut self) {
        self.elements.sort_unstable();
        // sorted by `lo`, so the first open element is the lowest
        self.tail = self.elements.iter().find(|e| e.hi == usize::MAX).map(|e| e.lo);
        let below = self.tail.unwrap_or(usize::MAX);
        self.live_stretches.clear();
        self.live_stretches.extend_sorted(
            self.elements
                .iter()
                .filter(|e| e.hi != usize::MAX && e.lo < below)
                .map(|e| Run { lo: e.lo, hi: e.hi.min(below - 1) }),
        );
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check();
    }

    /// What the `TIMELYMON_CLAMPHIT` probe reports (stderr only, at reread):
    /// the `lo` of the first live stretch element starting at or above the
    /// tail, when it starts strictly above it with a gap below it, the gap a
    /// reader would have reported settled past the tail had it not stopped
    /// there. Read against the tail alone, so a stretch above a caller's eos
    /// is not reported.
    fn clamp_hit(&self) -> Option<usize> {
        let tail = self.tail.filter(|t| *t > 0)?;
        let mut covered_to = 0usize;
        for e in self.stretch_elements() {
            if e.lo >= tail {
                return (e.lo > covered_to && e.lo > tail).then_some(e.lo);
            }
            covered_to = covered_to.max(e.hi.saturating_add(1));
        }
        None
    }


    /// The lowest open element's `lo`: every time point from there on is live.
    pub fn tail(&self) -> Option<usize> {
        self.tail
    }

    pub fn has_tail(&self) -> bool {
        self.tail.is_some()
    }

    /// Every bounded element read, sorted, duplicates kept (open ones with
    /// `hi == usize::MAX`): the raw spelling, for readers whose rule is about
    /// elements and not about the live set.
    pub fn elements(&self) -> &[Run] {
        &self.elements
    }

    /// The non-open elements read, sorted, duplicates kept: the live
    /// stretches as the inputs spell them, unmerged and uncut, also where they
    /// lie above or across another input's tail.
    pub fn stretch_elements(&self) -> impl Iterator<Item = &Run> + '_ {
        self.elements.iter().filter(|e| e.hi != usize::MAX)
    }

    /// The live stretches below the tail, merged.
    pub fn live_stretches(&self) -> &RunSet {
        &self.live_stretches
    }

    /// The lowest live time point (formal `hull_of` of the settled set), `Top`
    /// ignored; `None` when nothing is live. The live stretches all lie below
    /// the tail, so it is the first stretch's start, else the tail.
    pub fn floor(&self) -> Option<usize> {
        self.live_stretches.as_slice().first().map(|r| r.lo).or(self.tail)
    }

    /// Every input read was EMPTY; an input at `{Top}` is not drained. (The
    /// strict-empty reading of end of input: relational_owed, the rule
    /// floors.)
    pub fn drained(&self) -> bool {
        self.elements.is_empty() && !self.any_top_only
    }

    /// Every input read was empty or `{Top}`: nothing is live (the all-at-Top
    /// reading of end of input). Everything is at or below `Top`, so an
    /// antichain holding `Top` holds nothing else.
    pub fn at_top(&self) -> bool {
        self.elements.is_empty()
    }

    /// The settled prefix `[0, floor)` under `rule`'s reading of `{Top}`.
    pub fn prefix(&self, rule: TopRule) -> Prefix {
        match (self.floor(), rule) {
            (_, TopRule::AsZero) if self.any_top_only => Prefix::Below(0),
            (Some(floor), _) => Prefix::Below(floor),
            (None, TopRule::Block) if !self.drained() => Prefix::Blocked,
            (None, _) => Prefix::Drained,
        }
    }

    /// The view against one caller's end of stream: `eos` is the bound once
    /// nothing at or above a query is live (each consumer passes its own).
    pub fn cut(&self, eos: usize) -> SettledCut<'_> {
        SettledCut { view: self, eos }
    }

    /// The settled set in the `Intervals` spelling of the anti-joins' settled
    /// sets, unbounded: the gaps below the tail, or, with no tail, the
    /// gaps between the live stretches and then everything from their end
    /// up. A single time point is a `Literal`; nothing live at all is
    /// `[Interval(0, usize::MAX)]`; stretches ending at `usize::MAX - 1` end
    /// it with `Literal(usize::MAX)`. For one input this is the legacy
    /// `settled_set_of` exactly.
    pub fn intervals_into(&self, out: &mut Vec<Intervals>) {
        fn piece(lo: usize, hi: usize) -> Intervals {
            if lo == hi {
                Intervals::Literal(lo)
            } else {
                Intervals::Interval(lo, hi)
            }
        }
        out.clear();
        // the stretches lie below `usize::MAX`, so `end()` is exact here
        let end = self.live_stretches.end();
        let (gaps_to, above) = match self.tail {
            Some(t) => (t, None),
            None => (end, Some(piece(end, usize::MAX))),
        };
        out.extend(self.live_stretches.gaps_in(0, gaps_to).map(|r| piece(r.lo, r.hi)));
        out.extend(above);
    }

    /// The invariant: the elements are sorted and well formed, the tail is
    /// the lowest open `lo`, and the live stretches are exactly the non-open
    /// elements merged and cut below the tail.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check(&self) {
        for e in &self.elements {
            assert!(e.lo <= e.hi, "frontier element [{}, {}] is empty", e.lo, e.hi);
        }
        assert!(self.elements.windows(2).all(|w| w[0] <= w[1]), "elements unsorted: {:?}", self.elements);
        let open_min = self.elements.iter().filter(|e| e.hi == usize::MAX).map(|e| e.lo).min();
        assert_eq!(self.tail, open_min, "tail of {:?}", self.elements);
        self.live_stretches.check();
        let mut expected = RunSet::new();
        for e in self.elements.iter().filter(|e| e.hi != usize::MAX) {
            match self.tail {
                Some(t) if e.lo >= t => {}
                Some(t) => expected.insert(Run::new(e.lo, e.hi.min(t - 1))),
                None => expected.insert(*e),
            }
        }
        assert_eq!(self.live_stretches, expected, "live stretches of {:?}", self.elements);
        assert_eq!(self.floor().is_none(), self.elements.is_empty(), "floor of {:?}", self.elements);
    }
}

impl SettledView {
    /// The view of the one input `{open(f)}`: `[0, f)` settled. Its
    /// `cut(f)` is the legacy `SettledCut::scalar(f)`.
    pub(crate) fn scalar(f: usize) -> SettledView {
        let mut view = SettledView::new();
        view.set_scalar(f);
        view
    }

    /// The view becomes `scalar(f)`, reusing its buffers.
    pub(crate) fn set_scalar(&mut self, f: usize) {
        self.elements.clear();
        self.elements.push(Run { lo: f, hi: usize::MAX });
        self.any_top_only = false;
        self.settle();
    }

    /// The live set narrows to what `view` keeps live or `live` holds (their
    /// union), kept to at most `max` live stretches below its tail.
    ///
    /// - What lies at or above `view`'s tail adds nothing, so it is not read.
    /// - Inside each live stretch the set had, each stretch of the union
    ///   there becomes a stretch of its own while the budget allows, keeping
    ///   one for every later stretch the set had that still holds something.
    ///   The rest becomes one stretch, from its lowest live time point to its
    ///   highest.
    /// - At or above the set's tail, the stretches of the union go apart
    ///   while the budget allows, and the first one left over (or the union's
    ///   own open stretch) starts the new tail.
    ///
    /// So the set only shrinks, each stretch stays inside one it had, apart
    /// from every other and from the tail, and the tail only rises. It
    /// expects the union inside the set already: what a frontier keeps live
    /// only shrinks, and `live` gains only time points `view` kept live.
    /// Test, debug and checks builds check that the new set holds the union
    /// and has at most `max` live stretches.
    pub(crate) fn narrow_to(&mut self, view: &SettledView, live: &RunSet, max: usize) {
        let union = Union { view, live };
        // a set that owes nothing stays so, also beside a view at `{Top}`
        let was_drained = self.drained();
        let held = std::mem::take(&mut self.live_stretches);
        let old_tail = self.tail;
        self.elements.clear();
        self.any_top_only = view.any_top_only && !was_drained;
        let mut budget = max;
        let holds_some = |h: &Run| union.first_from(h.lo).is_some_and(|s| s <= h.hi);
        let mut later = held.as_slice().iter().filter(|h| holds_some(h)).count();
        for h in held.as_slice() {
            let Some(mut s) = union.first_from(h.lo).filter(|s| *s <= h.hi) else {
                continue;
            };
            later -= 1;
            loop {
                let e = union.end_of(s).map_or(h.hi, |e| e.min(h.hi));
                let next = (e < h.hi).then(|| union.first_from(e + 1)).flatten().filter(|n| *n <= h.hi);
                // one stretch is kept for each later held stretch that holds
                // something; with one left for this one, the rest is its hull
                if next.is_some() && budget.saturating_sub(later) <= 1 {
                    self.elements.push(Run { lo: s, hi: union.last_to(h.hi) });
                    budget = budget.saturating_sub(1);
                    break;
                }
                self.elements.push(Run { lo: s, hi: e });
                budget = budget.saturating_sub(1);
                match next {
                    Some(n) => s = n,
                    None => break,
                }
            }
        }
        if let Some(tail) = old_tail {
            let mut from = tail;
            while let Some(s) = union.first_from(from) {
                match union.end_of(s).filter(|_| budget > 0) {
                    Some(e) => {
                        self.elements.push(Run { lo: s, hi: e });
                        budget -= 1;
                        from = e + 1;
                    }
                    None => {
                        self.elements.push(Run { lo: s, hi: usize::MAX });
                        break;
                    }
                }
            }
        }
        self.live_stretches = held;
        self.settle();
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check_narrowed(view, live, max, old_tail);
    }

    /// Test, debug and checks builds, after `narrow_to`: the set holds what
    /// `view` keeps live and every time point of `live` below `view`'s tail,
    /// its tail did not come down, and it has at most `max` live stretches,
    /// none touching another or the tail.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_narrowed(&self, view: &SettledView, live: &RunSet, max: usize, old_tail: Option<usize>) {
        // no stretch touches the tail, so a run the set holds lies inside one
        // stretch or inside the tail
        let holds = |run: Run| {
            self.tail.is_some_and(|t| t <= run.lo)
                || self.live_stretches.successor(run.lo).is_some_and(|r| r.lo <= run.lo && run.hi <= r.hi)
        };
        let below = view.tail.unwrap_or(usize::MAX);
        for run in view.live_stretches.as_slice().iter().chain(live.as_slice()).filter(|r| r.lo < below) {
            let run = Run { lo: run.lo, hi: run.hi.min(below - 1) };
            assert!(holds(run), "the owed set {self:?} lost the live run {run:?} (view {view:?}, live {live:?})");
        }
        if let Some(t) = view.tail {
            assert!(self.tail.is_some_and(|own| own <= t), "the owed set {self:?} lost the view's tail {t}");
        }
        if let (Some(old), Some(new)) = (old_tail, self.tail) {
            assert!(new >= old, "the owed set's tail came down from {old} to {new}");
        }
        let stretches = self.live_stretches.as_slice();
        assert!(stretches.len() <= max, "the owed set {self:?} has more than {max} live stretches");
        if let (Some(last), Some(t)) = (stretches.last(), self.tail) {
            assert!(last.hi + 1 < t, "the owed set's stretch {last:?} touches its tail {t}");
        }
    }
}

/// The union of a view's live set and a set of time points below its tail,
/// read through successor queries alone (`SettledView::narrow_to`).
struct Union<'a> {
    view: &'a SettledView,
    live: &'a RunSet,
}

impl Union<'_> {
    /// The lowest live time point at or above `x`.
    fn first_from(&self, x: usize) -> Option<usize> {
        let in_stretch = self.view.live_stretches.successor(x).map(|r| r.lo.max(x));
        let in_tail = self.view.tail.map(|t| t.max(x));
        let in_live = self.live.successor(x).map(|r| r.lo.max(x));
        [in_stretch, in_tail, in_live].into_iter().flatten().min()
    }

    /// The last time point of the stretch of the union that holds `s`, a live
    /// time point; `None` when it reaches the view's tail (or the top of the
    /// domain), so it is open.
    fn end_of(&self, s: usize) -> Option<usize> {
        let mut x = s;
        loop {
            if self.view.tail.is_some_and(|t| t <= x) || x == usize::MAX {
                return None;
            }
            let next = self.view.live_stretches.first_absent_from(x).max(self.live.first_absent_from(x));
            if next == x {
                return Some(x - 1);
            }
            x = next;
        }
    }

    /// The highest live time point at or below `hi`, for a stretch of the old
    /// set that holds one and lies below the view's tail.
    fn last_to(&self, hi: usize) -> usize {
        if self.view.tail.is_some_and(|t| t <= hi) {
            return hi;
        }
        let to = hi.saturating_add(1);
        [self.view.live_stretches.last_below(to), self.live.last_below(to)]
            .into_iter()
            .flatten()
            .max()
            .expect("a stretch of the old set that holds a live time point")
    }
}

/// A view's settled set as last read: its live stretches and its tail, which
/// is all any reader of the view looks at. A reading that matches it settles
/// the same time points, whatever frontier elements spelled it. Its buffer is
/// reused.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct SettledStamp {
    live: Vec<Run>,
    tail: Option<usize>,
}

impl SettledStamp {
    /// Whether `view` settles the set captured.
    pub fn matches(&self, view: &SettledView) -> bool {
        self.tail == view.tail() && self.live.as_slice() == view.live_stretches().as_slice()
    }

    pub fn capture(&mut self, view: &SettledView) {
        self.live.clear();
        self.live.extend_from_slice(view.live_stretches().as_slice());
        self.tail = view.tail();
    }
}

/// How a prefix reader reads an input at `{Top}`. The readers differ here and
/// each keeps its own reading; with something live, all three give the
/// floor, except `AsZero` when an input is at `{Top}`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TopRule {
    /// `{Top}` holds nothing back: nothing live is `Drained`
    /// (`settled_floor`, the cut, the all-at-Top reading).
    Ignore,
    /// Nothing live and some input at `{Top}`: no prefix yet, `Blocked`
    /// (`NotificatorWithMemory`, `RelationalStateCleaner`).
    Block,
    /// `{Top}` reads as time point 0 (`TDataTime::unwrap`): `Below(0)`
    /// (`TemporalStateCleanerSpecial`, `neg_until`, the merged registrations).
    AsZero,
}

/// The settled prefix a scalar reader may act on.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Prefix {
    /// Nothing live (under `Block` and `AsZero`: every input empty), so
    /// everything observed is final.
    Drained,
    /// Nothing to report yet.
    Blocked,
    /// `[0, floor)` is settled.
    Below(usize),
}

impl Prefix {
    /// The highest time point a prefix reader may act on: the one below the
    /// floor, or `when_drained` (the reader's highest registered time point)
    /// once nothing is live. Nothing while blocked or below time point 0,
    /// which has no settled predecessor.
    pub fn last_settled(self, when_drained: Option<usize>) -> Option<usize> {
        match self {
            Prefix::Drained => when_drained,
            Prefix::Blocked | Prefix::Below(0) => None,
            Prefix::Below(floor) => Some(floor - 1),
        }
    }
}

/// A [`SettledView`] whose selection always includes the TIME input: the
/// only view the due core accepts, so "data inputs without time" cannot be
/// expressed: clean-up may trust a stretch only once the time input has
/// settled it too.
#[derive(Clone, Debug, Default)]
pub struct TimedView(SettledView);

impl TimedView {
    pub fn new() -> TimedView {
        TimedView::default()
    }

    /// Reads the time input and the `data` inputs of `fr` afresh.
    pub fn reread(&mut self, fr: Frontiers<'_>, data: InputSet) {
        self.0.reread(fr.select(InputSet::TIME.union(data)));
    }

    /// The view with what `owed` keeps live live as well: it settles a time
    /// point only where it did and `owed` does too.
    pub fn with_live(&self, owed: &SettledView) -> TimedView {
        TimedView(SettledView::union(&[&self.0, owed]))
    }
}

#[cfg(test)]
impl TimedView {
    /// A view of `fs` for the tests: the first is the time input, the rest
    /// (at most two) the data ports.
    pub(crate) fn read(fs: &[AntichainRef<'_, TDataTime>]) -> TimedView {
        let (time, data) = fs.split_first().expect("a timed view reads the time input");
        let ports = match data.len() {
            0 => InputSet::TIME,
            1 => InputSet::ALPHA,
            2 => InputSet::DATA,
            n => panic!("{n} data inputs"),
        };
        let mut view = TimedView::new();
        view.reread(Frontiers { time: *time, data }, ports);
        view
    }
}

impl std::ops::Deref for TimedView {
    type Target = SettledView;

    fn deref(&self) -> &SettledView {
        &self.0
    }
}

/// What a reader has released of a settled set so far, and what a new
/// reading of it adds. The sink's SETTLED lines and, under `--tp-eq-ts`, the
/// aggregations' releases read their settled sets through it, so that each
/// time point is released once.
#[derive(Clone, Debug, Default)]
pub struct SettledDelta {
    released: RunSet,
}

impl SettledDelta {
    pub fn new() -> SettledDelta {
        SettledDelta::default()
    }

    /// What was released so far.
    pub fn released(&self) -> &RunSet {
        &self.released
    }

    /// The runs of `settled` not released before, in increasing order; from
    /// now on all of `settled` counts as released. Only the new runs join the
    /// released set: the rest of `settled` is in it already.
    pub fn take(&mut self, settled: &RunSet) -> RunSet {
        let mut new = RunSet::new();
        settled.subtract_into(&self.released, &mut new);
        for &run in new.as_slice() {
            self.released.insert(run);
        }
        new
    }

    /// The time points of the trace `trace` that `view` settles and that
    /// were not released before. Nothing at or above the view's tail is
    /// settled, and the trace ends at its highest named time point. A settled
    /// time point outside the trace never joins it: a time point joins the
    /// trace with a time message stamped at it, which keeps it live on the
    /// time input until it is read.
    pub fn take_in_trace(&mut self, view: &SettledView, trace: &TraceDomain) -> RunSet {
        let mut settled = RunSet::new();
        if let Some((lowest, highest)) = trace.bounds() {
            let end = view.tail().map_or(highest + 1, |tail| tail.min(highest + 1));
            if lowest < end {
                settled.extend_sorted(view.live_stretches().gaps_in(lowest, end));
            }
        }
        self.take(&settled)
    }
}

/// A [`SettledView`] against one caller's end of stream. `Copy`, borrows its
/// view, made at the query site and never stored.
///
/// Every query keeps the semantics of the cut it replaces, quirks included:
/// with no tail, `bound_from` may answer the start of a live stretch above
/// `eos`, and `settled_down_from` ignores `eos`.
#[derive(Clone, Copy, Debug)]
pub struct SettledCut<'v> {
    view: &'v SettledView,
    eos: usize,
}

impl<'v> SettledCut<'v> {
    pub fn eos(&self) -> usize {
        self.eos
    }

    /// The first live time point at or above `from` (formal `min_unc` of the
    /// settled set), so `[from, bound)` is settled; `eos` when nothing at or
    /// above `from` is live. Equals `from` when `from` is live.
    pub fn bound_from(&self, from: usize) -> usize {
        let in_stretch = self.view.live_stretches.successor(from).map(|r| r.lo.max(from));
        let in_tail = self.view.tail.map(|t| t.max(from));
        in_stretch.into_iter().chain(in_tail).min().unwrap_or(self.eos)
    }

    /// Whether `tp` is settled: `bound_from(tp) > tp` (formal `covered`).
    pub fn is_settled(&self, tp: usize) -> bool {
        self.bound_from(tp) > tp
    }

    /// The top of the settled stretch that starts at `x`, `None` when `x` is
    /// live.
    pub fn stretch_from(&self, x: usize) -> Option<usize> {
        self.bound_from(x).checked_sub(1).filter(|h| *h >= x)
    }

    /// Read downwards from `x`, exclusive: the lowest `low <= x` with every
    /// time point of `[low, x)` settled; `x` itself may be live. `x` when
    /// `x - 1` is live or the tail lies below `x`; `0` when nothing below `x`
    /// is live. Ignores `eos`.
    pub fn settled_down_from(&self, x: usize) -> usize {
        if self.view.tail.is_some_and(|t| t < x) {
            return x;
        }
        self.view.live_stretches.last_below(x).map_or(0, |h| h + 1)
    }

    /// Where an ascending scan may stop: the tail, else `eos`.
    pub fn scan_end(&self) -> usize {
        self.view.tail.unwrap_or(self.eos)
    }

    /// The lowest live time point, `eos` when nothing is live
    /// ([`SettledView::floor`]).
    pub fn floor(&self) -> usize {
        self.view.floor().unwrap_or(self.eos)
    }

    /// The settled stretches below `scan_end`, ascending: the gaps between
    /// the live stretches.
    pub fn settled_stretches(&self) -> SettledStretches<'v> {
        SettledStretches(self.view.live_stretches.gaps_in(0, self.scan_end()))
    }
}

/// The settled stretches of a [`SettledCut`], ascending and maximal.
pub struct SettledStretches<'v>(GapsIn<'v>);

impl Iterator for SettledStretches<'_> {
    type Item = Run;

    fn next(&mut self) -> Option<Run> {
        self.0.next()
    }
}

#[cfg(test)]
mod tests {
    use super::{Prefix, SettledView, TimedView, TopRule};
    use crate::core::run::Run;
    use crate::progress::frontier_domain::antichains;
    use crate::progress::frontiers::{Frontiers, InputSet};
    use crate::operators::relational::relational_operators::settled_set_of;
    use crate::types::{SettledCut as LegacyCut, TDataTime};
    use std::fmt;
    use timely::progress::frontier::AntichainRef;
    use timely::progress::Antichain;

    const MAX: usize = usize::MAX;
    const EOS: [usize; 4] = [0, 5, 11, MAX];

    /// The inputs of a failing case, for the assertion messages.
    struct Inputs<'a>(&'a [AntichainRef<'a, TDataTime>]);

    impl fmt::Debug for Inputs<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_list().entries(self.0.iter().map(|a| a.iter().collect::<Vec<_>>())).finish()
        }
    }

    /// Every query of `view.cut(eos)` equals the legacy cut's, for each `x`
    /// in `xs`; `view` must have read `fs`.
    fn assert_cut_is_legacy(view: &SettledView, fs: &[AntichainRef<'_, TDataTime>], eos: usize, xs: &[usize]) {
        let legacy = LegacyCut::from_frontiers(fs, eos);
        let cut = view.cut(eos);
        let at = Inputs(fs);
        assert_eq!(cut.eos(), eos);
        assert_eq!(cut.scan_end(), legacy.ceiling(), "scan_end of {at:?}, eos {eos}");
        assert_eq!(cut.floor(), legacy.floor(), "floor of {at:?}, eos {eos}");
        let stretches: Vec<(usize, usize)> = cut.settled_stretches().map(|r| (r.lo, r.hi)).collect();
        assert_eq!(stretches, legacy.settled_regions(), "settled stretches of {at:?}, eos {eos}");
        for &x in xs {
            let bound = legacy.bound_from(x);
            assert_eq!(cut.bound_from(x), bound, "bound_from({x}) of {at:?}, eos {eos}");
            assert_eq!(cut.is_settled(x), bound > x, "is_settled({x}) of {at:?}, eos {eos}");
            let stretch = bound.checked_sub(1).filter(|h| *h >= x);
            assert_eq!(cut.stretch_from(x), stretch, "stretch_from({x}) of {at:?}, eos {eos}");
            let down = legacy.settled_down_from(x);
            assert_eq!(cut.settled_down_from(x), down, "settled_down_from({x}) of {at:?}, eos {eos}");
        }
    }

    fn xs_to(limit: usize) -> Vec<usize> {
        (0..limit).collect()
    }

    /// (i) One input: every antichain of at most 3 elements on 0..=10, plus
    /// the empty one and `{Top}`, against the legacy cut at every eos for
    /// x in 0..12; and `intervals_into` equal to `settled_set_of`. One view
    /// is reread throughout, so its reset is checked too.
    #[test]
    fn one_input_answers_like_the_legacy_cut() {
        let all = antichains(10, 3);
        assert_eq!(all.len(), 16_249);
        let xs = xs_to(12);
        let mut view = SettledView::new();
        let mut intervals = Vec::new();
        for a in &all {
            let fs = [a.borrow()];
            view.reread(fs);
            for eos in EOS {
                assert_cut_is_legacy(&view, &fs, eos, &xs);
            }
            view.intervals_into(&mut intervals);
            assert_eq!(intervals, settled_set_of(a.borrow()), "intervals of {:?}", Inputs(&fs));
            assert_eq!(LegacyCut::from_frontier(a.borrow(), 7), LegacyCut::from_frontiers(&fs, 7));
        }
    }

    /// (ii) Two inputs: every pair of antichains of at most 2 elements on
    /// 0..=6 (345 x 345 = 119,025), at every eos, x in 0..9.
    #[test]
    fn two_inputs_answer_like_the_legacy_cut() {
        let all = antichains(6, 2);
        assert_eq!(all.len(), 345);
        let xs = xs_to(9);
        let mut view = SettledView::new();
        for a in &all {
            for b in &all {
                let fs = [a.borrow(), b.borrow()];
                view.reread(fs);
                for eos in [0, 5, 8, MAX] {
                    assert_cut_is_legacy(&view, &fs, eos, &xs);
                }
            }
        }
    }

    /// The union of two views is the view of both their inputs: every pair
    /// of antichains of at most 2 elements on 0..=6, `{Top}` and the empty
    /// one included.
    #[test]
    fn a_union_of_views_is_the_view_of_their_inputs() {
        let all = antichains(6, 2);
        let mut both = SettledView::new();
        for a in &all {
            let one = SettledView::read(&[a.borrow()]);
            for b in &all {
                let other = SettledView::read(&[b.borrow()]);
                let fs = [a.borrow(), b.borrow()];
                both.reread(fs);
                let union = SettledView::union(&[&one, &other]);
                let at = Inputs(&fs);
                assert_eq!(union.elements, both.elements, "elements of {at:?}");
                assert_eq!(union.tail, both.tail, "tail of {at:?}");
                assert_eq!(union.live_stretches, both.live_stretches, "live stretches of {at:?}");
                assert_eq!(union.any_top_only, both.any_top_only, "top of {at:?}");
            }
        }
    }

    /// (ii') Three inputs, as the SINCE, UNTIL and NOT forms read time, lhs
    /// and rhs: every triple of antichains of at most one element on 0..=6
    /// (37^3 = 50,653), at every eos, x in 0..9.
    #[test]
    fn three_inputs_answer_like_the_legacy_cut() {
        let all = antichains(6, 1);
        assert_eq!(all.len(), 37);
        let xs = xs_to(9);
        let mut view = SettledView::new();
        for a in &all {
            for b in &all {
                for c in &all {
                    let fs = [a.borrow(), b.borrow(), c.borrow()];
                    view.reread(fs);
                    for eos in [0, 5, 8, MAX] {
                        assert_cut_is_legacy(&view, &fs, eos, &xs);
                    }
                }
            }
        }
    }

    /// The settled stretches the region readers loop over (the erosions, the
    /// rule floors, `relational_owed`) are the legacy regions at every eos
    /// they pass, time-fed ones at and between the element bounds included:
    /// one input on 0..=10 at eos 0..=12, two and three inputs on 0..=6 at eos
    /// 0..=8, each also at `MAX - 1` and `MAX`.
    #[test]
    fn settled_stretches_are_the_legacy_regions_at_every_eos() {
        let mut view = SettledView::new();
        let mut check = |fs: &[AntichainRef<'_, TDataTime>], eos_to: usize| {
            view.reread(fs.iter().copied());
            for eos in (0..=eos_to).chain([MAX - 1, MAX]) {
                let legacy = LegacyCut::from_frontiers(fs, eos);
                let stretches: Vec<(usize, usize)> =
                    view.cut(eos).settled_stretches().map(|r| (r.lo, r.hi)).collect();
                assert_eq!(stretches, legacy.settled_regions(), "{:?}, eos {eos}", Inputs(fs));
            }
        };
        for a in &antichains(10, 3) {
            check(&[a.borrow()], 12);
        }
        let pairs = antichains(6, 2);
        for a in &pairs {
            for b in &pairs {
                check(&[a.borrow(), b.borrow()], 8);
            }
        }
        let ones = antichains(6, 1);
        for a in &ones {
            for b in &ones {
                for c in &ones {
                    check(&[a.borrow(), b.borrow(), c.borrow()], 8);
                }
            }
        }
    }

    /// (iii) 30,000 seeded cases: one to three inputs of up to four random
    /// elements on 0..40, some reaching the top of the domain (`MAX - 1`,
    /// `MAX`, `TimePoint(MAX)`), at random and edge eos values, with x up to
    /// `MAX`.
    #[test]
    fn seeded_inputs_answer_like_the_legacy_cut() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        let mut view = SettledView::new();
        let mut intervals = Vec::new();
        for _ in 0..30_000 {
            let inputs: Vec<Antichain<TDataTime>> = (0..1 + next(3))
                .map(|_| {
                    let mut a = Antichain::new();
                    for _ in 0..next(5) {
                        let lo = next(40);
                        a.insert(match next(9) {
                            0 => TDataTime::open(lo),
                            1 => TDataTime::Interval(lo, MAX - 1),
                            2 => TDataTime::TimePoint(MAX),
                            3 => TDataTime::TimePoint(MAX - 1),
                            4 => TDataTime::Top,
                            5 | 6 => TDataTime::TimePoint(lo),
                            _ => TDataTime::Interval(lo, lo + 1 + next(6)),
                        });
                    }
                    a
                })
                .collect();
            let fs: Vec<AntichainRef<'_, TDataTime>> = inputs.iter().map(|a| a.borrow()).collect();
            view.reread(fs.iter().copied());
            let eos = [0, 7, 41, MAX - 1, MAX, next(50)][next(6)];
            let xs = [next(45), next(45), next(45), 0, 39, 40, MAX - 2, MAX - 1, MAX];
            assert_cut_is_legacy(&view, &fs, eos, &xs);
            if let [one] = fs.as_slice() {
                view.intervals_into(&mut intervals);
                assert_eq!(intervals, settled_set_of(*one), "intervals of {:?}", Inputs(&fs));
            }
        }
    }

    /// The top of the domain: `TimePoint(MAX)` is an open element (a tail at
    /// `MAX`), a stretch ending at `MAX - 1` ends the `Intervals` spelling
    /// with `Literal(MAX)`, and an eos of `MAX` ends the settled stretches at
    /// `MAX - 1`.
    #[test]
    fn the_top_of_the_domain_reads_as_the_legacy_readers_do() {
        let cases: [&[TDataTime]; 7] = [
            &[TDataTime::TimePoint(MAX)],
            &[TDataTime::TimePoint(MAX - 1)],
            &[TDataTime::Interval(3, MAX - 1)],
            &[TDataTime::TimePoint(2), TDataTime::TimePoint(MAX)],
            &[TDataTime::TimePoint(2), TDataTime::Interval(5, MAX - 1)],
            &[TDataTime::Interval(MAX - 1, MAX)],
            &[TDataTime::TimePoint(0), TDataTime::TimePoint(MAX - 2)],
        ];
        let xs = [0, 1, 2, 3, 4, 5, 6, MAX - 3, MAX - 2, MAX - 1, MAX];
        let mut intervals = Vec::new();
        for elements in cases {
            let a = Antichain::from(elements.to_vec());
            let fs = [a.borrow()];
            let view = SettledView::read(&fs);
            for eos in [0, 4, MAX - 1, MAX] {
                assert_cut_is_legacy(&view, &fs, eos, &xs);
            }
            view.intervals_into(&mut intervals);
            assert_eq!(intervals, settled_set_of(a.borrow()), "intervals of {elements:?}");
        }
        let view = SettledView::read(&[Antichain::from_elem(TDataTime::TimePoint(MAX)).borrow()]);
        assert_eq!(view.tail(), Some(MAX));
        assert!(view.live_stretches().is_empty());
        let view = SettledView::read(&[Antichain::from_elem(TDataTime::Interval(3, MAX - 1)).borrow()]);
        view.intervals_into(&mut intervals);
        assert_eq!(intervals, [crate::types::Intervals::Interval(0, 2), crate::types::Intervals::Literal(MAX)]);
    }

    /// A stretch reaching the tail is cut below it and stays separate: the
    /// scan still ends at the tail, not at the stretch.
    #[test]
    fn a_stretch_touching_the_tail_stays_a_stretch() {
        let rhs = Antichain::from(vec![TDataTime::Interval(3, 4), TDataTime::open(5)]);
        let other = Antichain::from(vec![TDataTime::Interval(2, 9), TDataTime::open(30)]);
        let view = SettledView::read(&[rhs.borrow(), other.borrow()]);
        assert_eq!(view.tail(), Some(5));
        assert_eq!(view.live_stretches().as_slice(), [Run::new(2, 4)]);
        assert_eq!(view.floor(), Some(2));
        assert_eq!(view.cut(100).scan_end(), 5);
        assert_eq!(view.cut(100).settled_stretches().collect::<Vec<_>>(), [Run::new(0, 1)]);
        assert_eq!(view.elements().len(), 4);
    }

    /// `scalar(f)` is the legacy scalar cut at its own eos.
    #[test]
    fn scalar_views_are_the_legacy_scalar_cut() {
        for f in 0..12 {
            let view = SettledView::scalar(f);
            let (cut, legacy) = (view.cut(f), LegacyCut::scalar(f));
            assert_eq!(cut.scan_end(), legacy.ceiling());
            assert_eq!(cut.floor(), legacy.floor());
            let stretches: Vec<(usize, usize)> = cut.settled_stretches().map(|r| (r.lo, r.hi)).collect();
            assert_eq!(stretches, legacy.settled_regions());
            for x in 0..14 {
                assert_eq!(cut.bound_from(x), legacy.bound_from(x));
                assert_eq!(cut.settled_down_from(x), legacy.settled_down_from(x));
            }
        }
    }

    /// A `TimedView` reads the time input with every data selection, and
    /// reads exactly what a `SettledView` of the same frontiers reads: over
    /// every time frontier of at most one element on 0..=4 and every pair of
    /// data frontiers of at most two.
    #[test]
    fn a_timed_view_always_reads_the_time_input() {
        let small = antichains(4, 2);
        let times = antichains(4, 1);
        let mut timed = TimedView::new();
        for t in &times {
            for a in small.iter().step_by(3) {
                for b in small.iter().step_by(5) {
                    let data = [a.borrow(), b.borrow()];
                    let fr = Frontiers { time: t.borrow(), data: &data };
                    for (selection, read) in [
                        (InputSet::DATA, vec![t.borrow(), a.borrow(), b.borrow()]),
                        (InputSet::ALPHA, vec![t.borrow(), a.borrow()]),
                        (InputSet::BETA, vec![t.borrow(), b.borrow()]),
                        (InputSet::TIME, vec![t.borrow()]),
                    ] {
                        timed.reread(fr, selection);
                        let plain = SettledView::read(&read);
                        assert_eq!(timed.elements(), plain.elements());
                        assert_eq!(timed.tail(), plain.tail());
                        assert_eq!(timed.live_stretches(), plain.live_stretches());
                    }
                }
            }
        }
    }

    /// The readings of end of input and of the prefix, against the frozen
    /// readers they replace, over the one-, two- and three-input domains:
    /// `at_top` is the all-at-Top predicate the operators spelled inline,
    /// `drained` every input empty, `floor` and `prefix(Ignore)` are
    /// `settled_floor`; read through `last_settled`, `prefix(Block)` is the
    /// frozen `NotificatorWithMemory::highest_tp` (asked from a fresh state
    /// with time point 1000 registered, so `Drained` shows as 1000) and
    /// `prefix(AsZero)` the special cleaners' frozen fold, both of which read
    /// the frontiers' scalars.
    #[test]
    fn top_readings_are_the_legacy_readers() {
        use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::{
            legacy::highest_tp, NotificatorWithMemory,
        };
        use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::legacy::get_new_highest_special;
        use crate::types::legacy::settled_floor;
        use crate::types::FrontierScalar;

        let top_chain = Antichain::from_elem(TDataTime::Top);
        let all_at_top = |fs: &[AntichainRef<'_, TDataTime>]| {
            fs.iter().all(|f| !f.less_equal(&TDataTime::Top) || *f == top_chain.borrow())
        };
        let mut view = SettledView::new();
        let mut check = |fs: &[AntichainRef<'_, TDataTime>]| {
            view.reread(fs.iter().copied());
            let at = Inputs(fs);
            assert_eq!(view.at_top(), all_at_top(fs), "at_top of {at:?}");
            assert_eq!(view.drained(), fs.iter().all(|f| f.is_empty()), "drained of {at:?}");
            let floor = settled_floor(fs.iter().copied());
            assert_eq!(view.floor(), floor, "floor of {at:?}");
            assert_eq!(view.prefix(TopRule::Ignore), floor.map_or(Prefix::Drained, Prefix::Below), "{at:?}");
            let scalars: Vec<Option<TDataTime>> = fs.iter().map(|f| f.scalar()).collect();
            let mut notificator = NotificatorWithMemory::init();
            notificator.register_time_point(1000);
            let block = highest_tp(&mut notificator, scalars.clone());
            assert_eq!(view.prefix(TopRule::Block).last_settled(Some(1000)), block, "Block of {at:?}");
            for drained in [None, Some(0), Some(3), Some(1000)] {
                let as_zero = get_new_highest_special(scalars.clone(), drained);
                assert_eq!(view.prefix(TopRule::AsZero).last_settled(drained), as_zero, "AsZero of {at:?}");
            }
            assert_ne!(view.prefix(TopRule::AsZero), Prefix::Blocked);
        };
        for a in &antichains(8, 3) {
            check(&[a.borrow()]);
        }
        let pairs = antichains(5, 2);
        for a in &pairs {
            for b in &pairs {
                check(&[a.borrow(), b.borrow()]);
            }
        }
        let ones = antichains(5, 1);
        for a in &ones {
            for b in &ones {
                for c in &ones {
                    check(&[a.borrow(), b.borrow(), c.borrow()]);
                }
            }
        }
        // the cases the fold tells apart: a Top input beside a live one
        let (top, live) = (Antichain::from_elem(TDataTime::Top), Antichain::from_elem(TDataTime::open(4)));
        let view = SettledView::read(&[top.borrow(), live.borrow()]);
        assert_eq!(view.prefix(TopRule::Ignore), Prefix::Below(4));
        assert_eq!(view.prefix(TopRule::Block), Prefix::Below(4));
        assert_eq!(view.prefix(TopRule::AsZero), Prefix::Below(0));
        let view = SettledView::read(&[top.borrow(), Antichain::new().borrow()]);
        assert!(view.at_top() && !view.drained());
        assert_eq!(view.prefix(TopRule::Ignore), Prefix::Drained);
        assert_eq!(view.prefix(TopRule::Block), Prefix::Blocked);
        assert_eq!(view.prefix(TopRule::AsZero), Prefix::Below(0));
    }

    fn view_of(elements: Vec<TDataTime>) -> SettledView {
        SettledView::read(&[Antichain::from(elements).borrow()])
    }

    fn stretches(cut: super::SettledCut<'_>) -> Vec<(usize, usize)> {
        cut.settled_stretches().map(|r| (r.lo, r.hi)).collect()
    }

    /// A settled stretch never reaches past the tail: a live stretch of one
    /// input can lie above another input's tail, and the gap below it is
    /// settled only up to that tail.
    #[test]
    fn a_settled_stretch_never_reaches_past_the_tail() {
        let a = Antichain::from(vec![TDataTime::covering(150, 150), TDataTime::open(300)]);
        let b = Antichain::from_elem(TDataTime::open(100));
        let view = SettledView::read(&[a.borrow(), b.borrow()]);
        for (lo, hi) in stretches(view.cut(1000)) {
            assert!(hi < 100, "settled stretch ({lo},{hi}) reaches the tail 100");
        }
    }

    /// With no live stretch the cut answers the single frontier value for
    /// every query: a reader threading it through is the scalar reader. An
    /// open tail alone is that cut, whatever the eos.
    #[test]
    fn an_open_tail_answers_its_lo_everywhere_below_it() {
        let scalar = SettledView::scalar(9);
        let open = view_of(vec![TDataTime::open(9)]);
        for (cut, eos) in [(scalar.cut(9), 9), (open.cut(100), 100)] {
            for from in 0..=9 {
                assert_eq!(cut.bound_from(from), 9, "bound_from({from}), eos {eos}");
            }
            assert_eq!(cut.scan_end(), 9);
            assert_eq!(cut.floor(), 9);
        }
    }

    /// A straggler blocks only the records whose window starts inside it,
    /// not everything above it.
    #[test]
    fn a_straggler_blocks_only_itself() {
        let view = view_of(vec![TDataTime::TimePoint(0), TDataTime::open(96)]);
        let cut = view.cut(300);
        assert_eq!(cut.bound_from(0), 0, "tp 0 is live, so a window opening there is empty");
        for from in 1..=96 {
            assert_eq!(cut.bound_from(from), 96.max(from), "from={from}");
        }
        assert_eq!(cut.floor(), 0);
        assert_eq!(cut.scan_end(), 96);
    }

    /// Several live stretches: each query lands on the next live time point.
    #[test]
    fn live_stretches_cut_at_the_next_live_point() {
        let view = view_of(vec![TDataTime::TimePoint(5), TDataTime::Interval(20, 22), TDataTime::open(40)]);
        let cut = view.cut(300);
        for (from, bound) in [(0, 5), (5, 5), (6, 20), (21, 21), (23, 40), (50, 50)] {
            assert_eq!(cut.bound_from(from), bound, "bound_from({from})");
        }
        assert_eq!(cut.floor(), 5);
        assert_eq!(cut.scan_end(), 40);
    }

    /// A drained input settles everything observed; `{Top}` carries no
    /// bounds and reads the same.
    #[test]
    fn drained_and_top_fall_through_to_eos() {
        for view in [view_of(vec![]), view_of(vec![TDataTime::Top])] {
            let cut = view.cut(42);
            assert_eq!((cut.bound_from(0), cut.scan_end(), cut.floor()), (42, 42, 42));
        }
    }

    /// Several inputs are settled only where all are: the lowest tail binds,
    /// and a drained input constrains nothing.
    #[test]
    fn several_inputs_union_their_live_sets() {
        let a = Antichain::from(vec![TDataTime::TimePoint(2), TDataTime::open(50)]);
        let b = Antichain::from(vec![TDataTime::TimePoint(7), TDataTime::open(40)]);
        let view = SettledView::read(&[a.borrow(), b.borrow()]);
        assert_eq!(view.cut(999).scan_end(), 40, "the lowest tail binds");
        assert_eq!(stretches(view.cut(999)), [(0, 1), (3, 6), (8, 39)]);
        let view = SettledView::read(&[a.borrow(), Antichain::new().borrow()]);
        assert_eq!(stretches(view.cut(999)), [(0, 1), (3, 49)]);
    }

    /// Without a tail everything outside the live stretches is settled up to
    /// `eos`: a straggler must not hold back what lies above it.
    #[test]
    fn a_drained_input_is_settled_up_to_eos() {
        assert_eq!(stretches(view_of(vec![]).cut(42)), [(0, 41)], "everything observed is settled");
        let straggler = view_of(vec![TDataTime::TimePoint(0)]);
        assert_eq!(stretches(straggler.cut(300)), [(1, 299)], "everything above the straggler is settled");
        let abutting = view_of(vec![TDataTime::TimePoint(0), TDataTime::open(1)]);
        assert!(stretches(abutting.cut(9)).is_empty(), "a live stretch abutting the tail leaves nothing");
    }

    /// Downward reads: `[settled_down_from(x), x)` is settled, `x` itself may
    /// be live, and a live stretch below `x` stops the read just above it.
    #[test]
    fn settled_down_from_reads_below_the_record() {
        let view = view_of(vec![TDataTime::TimePoint(2), TDataTime::TimePoint(7), TDataTime::open(40)]);
        let cut = view.cut(999);
        assert_eq!(cut.settled_down_from(2), 0, "[0, 2) settled although 2 is live");
        assert_eq!(cut.settled_down_from(3), 3, "2 live: nothing below 3 can be read");
        assert_eq!(cut.settled_down_from(7), 3, "[3, 7) settled, 7 itself live");
        assert_eq!(cut.settled_down_from(20), 8);
        assert_eq!(cut.settled_down_from(40), 8, "the tail's first time point is the record");
        assert_eq!(cut.settled_down_from(41), 41, "40 live: nothing below 41");
        let prefix = view_of(vec![TDataTime::open(10)]);
        assert_eq!(prefix.cut(999).settled_down_from(10), 0);
        assert_eq!(prefix.cut(999).settled_down_from(11), 11);
        assert_eq!(view_of(vec![]).cut(42).settled_down_from(42), 0);
    }

    /// A permanent skip cursor may only use the floor: a live stretch above
    /// it settles later.
    #[test]
    fn the_floor_never_passes_the_first_live_stretch() {
        let view = view_of(vec![TDataTime::TimePoint(3), TDataTime::open(80)]);
        assert_eq!(view.cut(300).floor(), 3);
        assert!(view.cut(300).floor() <= view.cut(300).scan_end());
    }

    /// The clamp probe reports a live stretch strictly above the tail with a
    /// gap below it, and nothing else.
    #[test]
    fn the_clamp_probe_reports_a_stretch_above_the_tail() {
        let hit = |inputs: &[Vec<TDataTime>]| {
            let chains: Vec<Antichain<TDataTime>> = inputs.iter().map(|e| Antichain::from(e.clone())).collect();
            let fs: Vec<AntichainRef<'_, TDataTime>> = chains.iter().map(|a| a.borrow()).collect();
            SettledView::read(&fs).clamp_hit()
        };
        let p = TDataTime::TimePoint;
        let open = TDataTime::open;
        assert_eq!(hit(&[vec![p(150), open(300)], vec![open(100)]]), Some(150));
        assert_eq!(hit(&[vec![TDataTime::Interval(3, 4), open(5)]]), None, "reaches the tail, not above it");
        assert_eq!(hit(&[vec![p(5)], vec![open(5)]]), None, "starts at the tail");
        let wide = vec![TDataTime::Interval(2, 9), open(30)];
        assert_eq!(hit(&[wide.clone(), vec![p(6)], vec![open(5)]]), None, "no gap below 6");
        assert_eq!(hit(&[wide, vec![p(11)], vec![open(5)]]), Some(11));
        assert_eq!(hit(&[vec![p(4)], vec![open(0)]]), None, "a tail at 0 settles nothing to clip");
        assert_eq!(hit(&[vec![p(4), p(9)]]), None, "no tail");
    }

    /// A view whose live set is the set bits of `bits` below `tail` and
    /// everything from `tail` on (no tail: the bits alone), spelled as one
    /// input's frontier: a bounded element per run of bits, which may touch
    /// the tail.
    fn bits_view(bits: u32, tail: Option<usize>) -> SettledView {
        let below = tail.unwrap_or(32);
        let mut elements: Vec<TDataTime> = runs_of(bits).into_iter().filter(|r| r.lo < below).map(|r| TDataTime::covering(r.lo, r.hi.min(below - 1))).collect();
        elements.extend(tail.map(TDataTime::open));
        SettledView::read(&[Antichain::from(elements).borrow()])
    }

    /// The maximal runs of the set bits of `bits`.
    fn runs_of(bits: u32) -> Vec<Run> {
        let mut out: Vec<Run> = Vec::new();
        for tp in (0..32).filter(|tp| bits & (1 << tp) != 0) {
            match out.last_mut() {
                Some(r) if r.hi + 1 == tp => r.hi = tp,
                _ => out.push(Run::point(tp)),
            }
        }
        out
    }

    fn run_set(bits: u32) -> crate::core::run::RunSet {
        let mut set = crate::core::run::RunSet::new();
        set.extend_sorted(runs_of(bits));
        set
    }

    /// Whether `view` keeps `tp` live.
    fn live_at(view: &SettledView, tp: usize) -> bool {
        !view.cut(usize::MAX).is_settled(tp)
    }

    /// `narrow_to` keeps the union of a view and a set of time points in a
    /// set of at most `max` stretches inside the old one. Exhaustive on the
    /// time points 0..6, for `max` from 0 to 3: every old set of at most
    /// `max` stretches apart from each other and from its tail, with and
    /// without a tail, and every view (its stretches may touch its tail) and
    /// set of time points whose union lies inside the old set. The new set
    /// holds the union, each of its stretches lies inside one the old set had
    /// or at or above its tail, the tail did not come down, and with `max`
    /// at 0 it is the open tail from the union's lowest time point.
    #[test]
    fn narrow_to_keeps_the_union_in_a_bounded_set_inside_the_old_one() {
        const N: usize = 6;
        let tails: Vec<Option<usize>> = std::iter::once(None).chain((0..=N).map(Some)).collect();
        let mut cases = 0usize;
        for max in 0..=3 {
            for &old_tail in &tails {
                for old_bits in 0u32..(1 << N) {
                    let runs = runs_of(old_bits);
                    let touches = old_tail.is_some_and(|t| runs.iter().any(|r| r.hi + 1 >= t));
                    if runs.len() > max || touches {
                        continue;
                    }
                    let old = bits_view(old_bits, old_tail);
                    let old_live = |tp: usize| live_at(&old, tp);
                    for &view_tail in tails.iter().filter(|t| t.is_none() || old_tail.is_some_and(|o| t.unwrap() >= o)) {
                        for view_bits in 0u32..(1 << N) {
                            let view = bits_view(view_bits, view_tail);
                            if !(0..N + 2).all(|tp| !live_at(&view, tp) || old_live(tp)) {
                                continue;
                            }
                            for live_bits in (0u32..(1 << N)).filter(|b| (0..N).all(|tp| b & (1 << tp) == 0 || old_live(tp))) {
                                let live = run_set(live_bits);
                                let mut new = old.clone();
                                new.narrow_to(&view, &live, max);
                                cases += 1;
                                let union = |tp: usize| live_at(&view, tp) || (tp < N && live_bits & (1 << tp) != 0);
                                let at = || format!("max {max}, old {old_bits:b} tail {old_tail:?}, view {view_bits:b} tail {view_tail:?}, live {live_bits:b}: {new:?}");
                                for tp in 0..N + 3 {
                                    assert!(!union(tp) || live_at(&new, tp), "loses {tp}: {}", at());
                                    assert!(!live_at(&new, tp) || old_live(tp), "owes {tp} anew: {}", at());
                                }
                                let stretches = new.live_stretches().as_slice();
                                assert!(stretches.len() <= max, "too many stretches: {}", at());
                                for r in stretches {
                                    let inside_old = old.live_stretches().as_slice().iter().any(|h| h.lo <= r.lo && r.hi <= h.hi);
                                    let above_tail = old_tail.is_some_and(|t| r.lo >= t);
                                    assert!(inside_old || above_tail, "{r:?} lies across the old set: {}", at());
                                }
                                match (old_tail, new.tail()) {
                                    (Some(o), Some(n)) => assert!(n >= o, "the tail came down: {}", at()),
                                    (None, Some(_)) => panic!("a tail out of none: {}", at()),
                                    _ => {}
                                }
                                if max == 0 {
                                    let lowest = (0..N + 3).find(|tp| union(*tp));
                                    assert_eq!(new.tail(), lowest, "max 0: {}", at());
                                    assert!(stretches.is_empty(), "max 0: {}", at());
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(cases > 100_000, "{cases} cases");
    }

    /// `narrow_to` is exact while the union has few stretches: random
    /// shrinking views and sets of time points (a time point joins the set
    /// only where the view kept it live), from the open tail at 0. While
    /// every union so far had at most `max` stretches below its open one, the
    /// set is the union; with `max` unbounded it always is.
    #[test]
    fn narrow_to_is_exact_while_the_union_has_few_stretches() {
        let mut state = 0x51_7cc1_b727_220au64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        const N: usize = 20;
        for max in [1, 2, 3, 8, usize::MAX] {
            for _ in 0..400 {
                let mut set = SettledView::scalar(0);
                let mut prev_view = SettledView::scalar(0);
                let mut view_live = vec![true; N];
                let mut view_tail = Some(N);
                let mut points = std::collections::BTreeSet::new();
                let mut exact = true;
                for _ in 0..12 {
                    // new points where the view is live, then the view and
                    // the points shrink
                    for _ in 0..next(3) {
                        let tp = next(N + 4);
                        if live_at(&prev_view, tp) {
                            points.insert(tp);
                        }
                    }
                    for _ in 0..next(4) {
                        view_live[next(N)] = false;
                    }
                    for _ in 0..next(3) {
                        if let Some(&tp) = points.iter().nth(next(points.len().max(1))) {
                            points.remove(&tp);
                        }
                    }
                    if next(4) == 0 {
                        view_tail = match view_tail {
                            Some(_) if next(3) == 0 => None,
                            Some(t) => Some(t + next(3)),
                            None => None,
                        };
                    }
                    let below = view_tail.unwrap_or(usize::MAX);
                    let mut elements: Vec<TDataTime> = Vec::new();
                    let mut bits = 0u32;
                    for tp in (0..N).filter(|tp| view_live[*tp] && *tp < below) {
                        bits |= 1 << tp;
                    }
                    for r in runs_of(bits) {
                        elements.push(TDataTime::covering(r.lo, r.hi));
                    }
                    elements.extend(view_tail.map(TDataTime::open));
                    let view = SettledView::read(&[Antichain::from(elements).borrow()]);
                    let mut live = crate::core::run::RunSet::new();
                    for &tp in &points {
                        live.insert(Run::point(tp));
                    }
                    set.narrow_to(&view, &live, max);
                    // the union's stretches below its open one
                    let union = |tp: usize| live_at(&view, tp) || points.contains(&tp);
                    let top = N + 8;
                    let open = view_tail.map(|t| (0..=t).rev().take_while(|tp| *tp == t || union(*tp)).last().unwrap());
                    let mut stretches = 0;
                    for tp in 0..open.unwrap_or(top) {
                        if union(tp) && (tp == 0 || !union(tp - 1)) {
                            stretches += 1;
                        }
                    }
                    exact &= stretches <= max;
                    if exact {
                        for tp in 0..top {
                            assert_eq!(live_at(&set, tp), union(tp), "max {max}, tp {tp}: {set:?}, view {view:?}, points {points:?}");
                        }
                        assert_eq!(set.tail(), open, "max {max}: {set:?}, view {view:?}, points {points:?}");
                    }
                    assert!(max != usize::MAX || exact);
                    prev_view = view;
                }
            }
        }
    }

    /// A view with a live set added settles exactly what both settle: every
    /// pair of antichains of at most two elements on 0..=6, as a timed view
    /// of one time input and as the set added.
    #[test]
    fn with_live_settles_what_both_settle() {
        let all = antichains(6, 2);
        for a in &all {
            let timed = TimedView::read(&[a.borrow()]);
            for b in &all {
                let owed = SettledView::read(&[b.borrow()]);
                let capped = timed.with_live(&owed);
                let (c, t, o) = (capped.cut(MAX), timed.cut(MAX), owed.cut(MAX));
                for x in 0..9 {
                    assert_eq!(c.is_settled(x), t.is_settled(x) && o.is_settled(x), "{x}: {a:?} with {b:?}");
                }
                assert_eq!(capped.tail(), [timed.tail(), owed.tail()].into_iter().flatten().min());
                assert_eq!(capped.drained(), timed.drained() && owed.drained());
            }
        }
    }

    /// No input, or only empty and `{Top}` inputs: nothing is live.
    #[test]
    fn nothing_live_settles_everything_up_to_eos() {
        let (empty, top) = (Antichain::new(), Antichain::from_elem(TDataTime::Top));
        for view in [SettledView::new(), SettledView::read(&[empty.borrow(), top.borrow()])] {
            assert_eq!(view.floor(), None);
            assert!(!view.has_tail() && view.elements().is_empty());
            let cut = view.cut(6);
            assert_eq!(cut.bound_from(2), 6);
            assert_eq!(cut.settled_stretches().collect::<Vec<_>>(), [Run::new(0, 5)]);
            let mut intervals = Vec::new();
            view.intervals_into(&mut intervals);
            assert_eq!(intervals, [crate::types::Intervals::Interval(0, MAX)]);
        }
    }
}
