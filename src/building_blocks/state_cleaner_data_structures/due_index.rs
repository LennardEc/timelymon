//! Due windows for clean-up.
//!
//! Every key an operator holds is filed under a due WINDOW `[start, finish]` of
//! time points: the stretch that holds every time point that can still read or
//! change the state a visit would remove. The key is due when the settled set
//! covers its window from start to finish: an interval check on the
//! complement of the operator's input frontiers (`SettledCut`), and nothing
//! else decides it. A live island inside the window holds the key until it
//! settles; one below the window's start or above its finish holds nothing
//! back. That needs the window to be the state's whole window. For
//! per-time-point state (the projection's dedup records) it is the time point
//! itself. A temporal record that has emitted outputs keeps them as its dedup
//! memory, and a late input in an island below the record can derive them
//! again: its window starts two hops down, below its lowest output by the
//! temporal window's length, so such an island lies inside it (see `DueSeq`
//! in operators/due_clean.rs).
//!
//! A key waits under its BLOCKER, a time point of its window that was live when
//! the key was last looked at: first its finish, later the latest time point
//! of the window still live. A change of the settled set looks only at the
//! keys whose blocker it settled; each is due, or waits under the latest live
//! time point left in its window, which settles no earlier than any other.
//! Under a settled prefix a key is looked at once, when its window settles.
//! No pass walks all keys.
//!
//! A window whose finish is not known yet (say, no time point dated past the
//! window's timestamp bound has arrived) is not due. Its key waits under a
//! wake value in the operator's own domain (`Finish::Unknown`) and is filed
//! under its blocker once the operator knows the finish.
//!
//! A key is paced by its last wait: after a visit that removed nothing, its
//! window reaches at least as far past the visit as the key has gone
//! unchanged, so a key whose state keeps living costs a logarithmic number of
//! visits, and a short-lived key is visited once, when its window settles.
//!
//! The window only decides when a key is looked at. What a visit removes is
//! decided by the operator's clean-up rule, which computes each item's window
//! again from its current state: a key's state grows (a merge lowers an
//! item's start or raises its finish), and the window it was filed under is
//! then too narrow for it. The operator refiles a key whose state grew
//! (`lower`, `reset`), and a visit trusts no filed window. Under that rule a
//! window that ends late keeps dead state longer and one that ends early costs
//! a visit that files the key again; neither changes a verdict.

use crate::core::counted::CountedSet;
use crate::core::high_water::{HighWater, RegisteredStamps};
use crate::core::run::{Run, RunSet};
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::{SettledCut, SettledView};
use crate::types::TDataTime;
use std::collections::BTreeSet;
use std::rc::Rc;

/// Where a due window ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finish {
    /// At this time point.
    At(usize),
    /// Not known yet. The end can become known once the operator's own domain
    /// (a timestamp, for a bounded window) reaches `wake`; the operator then
    /// files the key again (`DueIndex::wake`).
    Unknown { wake: usize },
}

impl Finish {
    /// The later of two ends; known only when both are.
    pub fn later(self, other: Finish) -> Finish {
        match (self, other) {
            (Finish::At(a), Finish::At(b)) => Finish::At(a.max(b)),
            (Finish::Unknown { wake: a }, Finish::Unknown { wake: b }) => {
                Finish::Unknown { wake: a.max(b) }
            }
            (u @ Finish::Unknown { .. }, Finish::At(_))
            | (Finish::At(_), u @ Finish::Unknown { .. }) => u,
        }
    }

    /// The earlier of two ends; a known end comes before an unknown one.
    pub fn earlier(self, other: Finish) -> Finish {
        match (self, other) {
            (Finish::At(a), Finish::At(b)) => Finish::At(a.min(b)),
            (Finish::Unknown { wake: a }, Finish::Unknown { wake: b }) => {
                Finish::Unknown { wake: a.min(b) }
            }
            (a @ Finish::At(_), Finish::Unknown { .. })
            | (Finish::Unknown { .. }, a @ Finish::At(_)) => a,
        }
    }
}

/// The time points `[start, finish]` that can still read or change the state a
/// visit would remove.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DueWindow {
    pub start: usize,
    pub finish: Finish,
}

impl DueWindow {
    pub fn new(start: usize, finish: usize) -> Self {
        Self { start, finish: Finish::At(finish) }
    }

    /// A window whose end is not known before the operator's domain reaches
    /// `wake`.
    pub fn unfinished(start: usize, wake: usize) -> Self {
        Self { start, finish: Finish::Unknown { wake } }
    }

    /// The window of the state a visit removes first when the key holds the
    /// state of both: it starts at the earlier start and ends at the earlier
    /// end, so it covers whichever of the two ends first. It only schedules
    /// the visit: the rule checks every item against that item's own window.
    pub fn lowered(self, other: DueWindow) -> Self {
        Self { start: self.start.min(other.start), finish: self.finish.earlier(other.finish) }
    }

    /// The window, reaching at least to `floor`.
    pub fn reaching(self, floor: Finish) -> Self {
        Self { start: self.start, finish: self.finish.later(floor) }
    }

    /// Whether the settled set covers the window from start to finish.
    pub fn settled_in(&self, cut: &SettledCut) -> bool {
        match self.finish {
            Finish::At(f) => cut.bound_from(self.start) > f,
            Finish::Unknown { .. } => false,
        }
    }
}

/// `filed[id]` for a key that is not filed: taken out for a visit (or for a
/// wake), or free.
const OUT: usize = usize::MAX;
/// `filed[id]` for a key due at the next pass: it holds nothing a window
/// protects.
const READY: usize = usize::MAX - 1;

/// The latest time point of `window` that is live under `cut`, or `None` when
/// the settled set covers the window from start to finish (the window's
/// finish must be known). Agrees with `DueWindow::settled_in`: past the
/// highest registered time point nothing counts as settled.
fn latest_live(cut: &SettledCut, start: usize, finish: usize) -> Option<usize> {
    if finish >= cut.scan_end() {
        return Some(finish);
    }
    // below the scan end only the live stretches are live
    let low = cut.settled_down_from(finish + 1);
    (low > start).then(|| low - 1)
}

/// The settled set a pass ran under, as its cut reads it: the live
/// stretches merged and cut below the tail, the tail and the eos. Every query
/// of a `SettledCut` reads only these, so two readings that agree on them
/// answer every query alike, and a pass under the same set again, with no key
/// filed since, finds nothing. The inputs can spell one set in many ways (an
/// element split in two, a duplicate, a stretch above another input's tail);
/// none of them is a pass. Its buffer is reused.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct CutSnapshot {
    live: Vec<Run>,
    tail: Option<usize>,
    eos: usize,
}

impl CutSnapshot {
    /// Whether `view`, read against `eos`, is the settled set captured.
    fn matches(&self, view: &SettledView, eos: usize) -> bool {
        self.eos == eos && self.tail == view.tail() && self.live.as_slice() == view.live_stretches().as_slice()
    }

    fn capture(&mut self, view: &SettledView, eos: usize) {
        self.live.clear();
        self.live.extend_from_slice(view.live_stretches().as_slice());
        self.tail = view.tail();
        self.eos = eos;
    }
}

pub struct DueIndex {
    /// (blocker, key id): keys with a known finish, by the latest time point
    /// of their window that was live when they were last looked at. Under
    /// the settled prefix that is the window's finish, so a key is looked at
    /// once, when its window settles; an island that stays live inside the
    /// window becomes the blocker once everything after it has settled.
    blocked: BTreeSet<(usize, u32)>,
    /// (wake, key id): keys whose window finish is not known yet.
    awaiting: BTreeSet<(usize, u32)>,
    /// Keys due at the next pass.
    ready: Vec<u32>,
    /// Keys filed under a blocker since the last pass, which may be settled
    /// already.
    fresh: Vec<u32>,
    /// Key id -> key, shared with the operator's map from key to id; `None`
    /// marks a free id.
    keys: Vec<Option<Rc<Vec<Constant>>>>,
    /// Key id -> its window; `None` when it holds nothing a window protects.
    window: Vec<Option<DueWindow>>,
    /// Key id -> its blocker (`blocked`), its wake (`awaiting`), `READY` or `OUT`.
    filed: Vec<usize>,
    free: Vec<u32>,
    live: usize,
    /// Key id -> time point a visit last removed something from it at (or the
    /// one its pacing counts from when it was filed).
    changed: Vec<usize>,
    /// Highest time point registered, the upper bound of every stamp folded
    /// in: with no input tail left, every time point up to it is settled
    /// outside the remaining live stretches.
    highest: HighWater<RegisteredStamps>,
    /// The settled set the last pass ran under, as its cut reads it.
    last_cut: Option<CutSnapshot>,
    /// The highest scan end a pass has seen: once no tail is left, everything
    /// below it stays settled outside the live stretches, even past
    /// `highest`.
    highest_scan_end: usize,
    /// The settled stretches of the last pass.
    last_settled: RunSet,
    /// A pass's own settled stretches; it becomes `last_settled` at the end
    /// of the pass, which hands the old one back for the next.
    settled_now: RunSet,
    /// The stretches a pass settled since the last one.
    newly_settled: RunSet,
    /// The window start of every key held, counted, kept when the operator
    /// asks for `lowest_start`.
    starts: Option<CountedSet>,
    /// Blocked entries the passes have looked at, for the tests.
    checked: u64,
}

impl DueIndex {
    pub fn new() -> Self {
        Self {
            blocked: BTreeSet::new(),
            awaiting: BTreeSet::new(),
            ready: Vec::new(),
            fresh: Vec::new(),
            keys: Vec::new(),
            window: Vec::new(),
            filed: Vec::new(),
            free: Vec::new(),
            live: 0,
            changed: Vec::new(),
            highest: HighWater::default(),
            last_cut: None,
            highest_scan_end: 0,
            last_settled: RunSet::new(),
            settled_now: RunSet::new(),
            newly_settled: RunSet::new(),
            starts: None,
            checked: 0,
        }
    }

    /// Also keep the lowest window start of the keys held (`lowest_start`).
    pub fn tracking_starts(mut self) -> Self {
        self.starts = Some(CountedSet::default());
        self
    }

    /// Set key `id`'s window, keeping the start counts.
    fn set_window(&mut self, id: u32, window: Option<DueWindow>) {
        let i = id as usize;
        if let Some(starts) = self.starts.as_mut() {
            if let Some(old) = self.window[i] {
                starts.remove(old.start);
            }
            if let Some(new) = window {
                starts.add(new.start);
            }
        }
        self.window[i] = window;
    }

    /// By bounds, not by variant: a covering stamp `Interval(lo, hi)` bounds
    /// its payload, so `hi` is the highest time point it can carry. Register
    /// the time points of every input `settled` reads, the time input's too.
    pub fn register_time(&mut self, time: &TDataTime) {
        if let Some((_, hi)) = time.bounds() {
            self.highest.observe(hi);
        }
    }

    /// The settled set `view` reads, when a key can have become due since the
    /// last pass: the set changed, or a key was filed since. With no input
    /// tail left, every registered time point outside the live stretches is
    /// settled. A cut returned is a pass: the caller hands it to `take_due`.
    ///
    /// `view` reads every input the state depends on, and the TIME input
    /// whenever a window or the clean-up rule reads a timestamp or the
    /// operator still answers time points the time input delivers (every
    /// temporal operator: `DueClean` takes a `TimedView`): a time point the
    /// data inputs have settled can still be dated, or still owe its verdict,
    /// and state a window protects can be read then. Only state whose window
    /// is its own time point and reads no timestamp needs no time input: the
    /// projection's dedup records (`RelDue`), whose operator has none.
    pub fn settled<'v>(&mut self, view: &'v SettledView) -> Option<SettledCut<'v>> {
        let eos = self.eos(view);
        let unchanged = self.last_cut.as_ref().is_some_and(|last| last.matches(view, eos));
        if unchanged && self.fresh.is_empty() && self.ready.is_empty() {
            return None;
        }
        self.last_cut.get_or_insert_with(CutSnapshot::default).capture(view, eos);
        Some(view.cut(eos))
    }

    /// The pass's end of stream (the due index's own rule):
    /// 0 while a tail is left, so that equal settled sets stay equal; with
    /// none, past the highest time point registered, and never below the
    /// highest scan end a pass has seen.
    fn eos(&self, view: &SettledView) -> usize {
        if view.has_tail() {
            0
        } else {
            self.highest.eos().max(self.highest_scan_end)
        }
    }

    /// File a new key under `window`. `since` is the time point its pacing
    /// counts from.
    pub fn file_new(&mut self, key: impl Into<Rc<Vec<Constant>>>, window: Option<DueWindow>, since: usize) -> u32 {
        let key = key.into();
        let id = match self.free.pop() {
            Some(id) => {
                self.keys[id as usize] = Some(key);
                id
            }
            None => {
                self.keys.push(Some(key));
                self.window.push(None);
                self.filed.push(OUT);
                self.changed.push(0);
                (self.keys.len() - 1) as u32
            }
        };
        self.live += 1;
        self.changed[id as usize] = since;
        self.set_window(id, window);
        self.place(id);
        id
    }

    /// File a key that is out (visited or woken) under `window`. A visited key
    /// is filed under a window that reaches past the visit (its pacing),
    /// otherwise the next pass visits it again.
    pub fn refile(&mut self, id: u32, window: Option<DueWindow>) {
        debug_assert_eq!(self.filed[id as usize], OUT, "due index: refile of a filed key");
        self.set_window(id, window);
        self.place(id);
    }

    /// The key's state now includes state whose window is `window` (it
    /// arrived out of order, moved ahead of the key's earliest, or an item's
    /// start moved down in a merge): its window becomes the lowered one. The
    /// end never moves later here (`reset` lets it). A key that is not filed
    /// at the moment (out for a visit) or holds nothing protected keeps its
    /// place.
    pub fn lower(&mut self, id: u32, window: DueWindow) {
        let Some(old) = self.window[id as usize] else {
            return;
        };
        self.move_to(id, old, old.lowered(window));
    }

    /// The key's window is now `window`, computed again from its state after
    /// an item grew: a merge lowered its start, or a merge or an extension
    /// raised its finish. Unlike `lower` the end may move later, and the start
    /// too when another item now ends first. A key that is not filed at the
    /// moment (out for a visit) or holds nothing protected keeps its place;
    /// its visit computes the window again.
    pub fn reset(&mut self, id: u32, window: DueWindow) {
        let Some(old) = self.window[id as usize] else {
            return;
        };
        self.move_to(id, old, window);
    }

    /// File key `id`, filed under the window `old`, under `new` instead.
    fn move_to(&mut self, id: u32, old: DueWindow, new: DueWindow) {
        let filed = self.filed[id as usize];
        if filed == OUT || filed == READY || new == old {
            return;
        }
        match old.finish {
            Finish::At(_) => self.blocked.remove(&(filed, id)),
            Finish::Unknown { wake } => self.awaiting.remove(&(wake, id)),
        };
        self.set_window(id, Some(new));
        self.place(id);
    }

    /// File key `id` (its window set) under its finish, its wake, or as ready.
    fn place(&mut self, id: u32) {
        let i = id as usize;
        match self.window[i] {
            Some(DueWindow { finish: Finish::Unknown { wake }, .. }) => {
                self.awaiting.insert((wake, id));
                self.filed[i] = wake;
            }
            Some(DueWindow { finish: Finish::At(f), .. }) => {
                self.blocked.insert((f, id));
                self.filed[i] = f;
                self.fresh.push(id);
            }
            None => {
                self.ready.push(id);
                self.filed[i] = READY;
            }
        }
    }

    /// Move every key whose window finish can have become known by the
    /// operator's domain reaching `upto` into `out`, taken out: the operator
    /// computes their windows again and files them with `refile`.
    pub fn wake(&mut self, upto: usize, out: &mut Vec<u32>) {
        while let Some(&(wake, id)) = self.awaiting.first() {
            if wake > upto {
                break;
            }
            self.awaiting.pop_first();
            self.filed[id as usize] = OUT;
            out.push(id);
        }
    }

    /// Move every key due under the settled set `cut` into `out`, taken out:
    /// the keys found ready, and those whose window `cut` covers from start to
    /// finish. Only keys whose blocker `cut` settled since the last pass, or
    /// that were filed since, are looked at; one whose window is not covered
    /// yet waits under the latest time point of its window that is still live.
    pub fn take_due(&mut self, cut: &SettledCut, out: &mut Vec<u32>) {
        for id in self.ready.drain(..) {
            self.filed[id as usize] = OUT;
            out.push(id);
        }
        self.settled_now.clear();
        self.settled_now.extend_sorted(cut.settled_stretches());
        self.settled_now.subtract_into(&self.last_settled, &mut self.newly_settled);
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        self.check_against_legacy(cut);
        let mut look = Vec::new();
        for run in self.newly_settled.as_slice() {
            look.extend(self.blocked.range((run.lo, 0)..=(run.hi, u32::MAX)).copied());
        }
        for id in self.fresh.drain(..) {
            let blocker = self.filed[id as usize];
            if blocker != OUT && blocker != READY && cut.bound_from(blocker) > blocker {
                look.push((blocker, id));
            }
        }
        self.highest_scan_end = self.highest_scan_end.max(cut.scan_end());
        std::mem::swap(&mut self.last_settled, &mut self.settled_now);
        for (blocker, id) in look {
            // a fresh key can also lie in a newly settled range
            if !self.blocked.remove(&(blocker, id)) {
                continue;
            }
            self.checked += 1;
            let Some(DueWindow { start, finish: Finish::At(finish) }) = self.window[id as usize] else {
                unreachable!("due index: blocked key without a known finish");
            };
            match latest_live(cut, start, finish) {
                None => {
                    self.filed[id as usize] = OUT;
                    out.push(id);
                }
                Some(live) => {
                    self.blocked.insert((live, id));
                    self.filed[id as usize] = live;
                }
            }
        }
    }

    /// The pass's settled stretches arrive normalised (a live stretch
    /// separates any two of them, and none reaches `usize::MAX`, where the
    /// frozen subtraction would repeat its last point), so they are the run
    /// list of `settled_now` unchanged, and `newly_settled` is what the
    /// frozen range subtraction gives for them.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_against_legacy(&self, cut: &SettledCut) {
        let regions: Vec<(usize, usize)> = cut.settled_stretches().map(|r| (r.lo, r.hi)).collect();
        let regions = regions.as_slice();
        let tuples = |set: &RunSet| -> Vec<(usize, usize)> { set.as_slice().iter().map(|r| (r.lo, r.hi)).collect() };
        assert_eq!(tuples(&self.settled_now), regions, "due index: settled regions are not normalised");
        assert!(
            regions.last().is_none_or(|&(_, hi)| hi < usize::MAX),
            "due index: a settled region reaches usize::MAX: {regions:?}"
        );
        assert_eq!(
            tuples(&self.newly_settled),
            crate::core::legacy::subtract_ranges(regions, &tuples(&self.last_settled)),
            "due index: newly settled stretches differ from the frozen subtraction"
        );
    }

    /// The window key `id` is filed under.
    pub fn window(&self, id: u32) -> Option<DueWindow> {
        self.window[id as usize]
    }

    /// How long a key has gone without a visit removing anything, measured to
    /// `now`. Pacing a fruitless visit by this age doubles the key's interval.
    pub fn age(&self, id: u32, now: usize) -> usize {
        now.saturating_sub(self.changed[id as usize])
    }

    /// A visit at `now` removed something from the key.
    pub fn renew(&mut self, id: u32, now: usize) {
        self.changed[id as usize] = now;
    }

    pub fn key(&self, id: u32) -> &Vec<Constant> {
        self.keys[id as usize].as_ref().expect("due index: stale key id")
    }

    /// The key filed under `id`, or `None` when the id is free.
    pub fn try_key(&self, id: u32) -> Option<&Vec<Constant>> {
        self.keys.get(id as usize).and_then(|k| k.as_deref())
    }

    /// Drop a key that is out (the operator removed it), handing back the key.
    pub fn release(&mut self, id: u32) -> Rc<Vec<Constant>> {
        debug_assert_eq!(self.filed[id as usize], OUT, "due index: release of a filed key");
        let key = self.keys[id as usize].take().expect("due index: stale key id");
        self.set_window(id, None);
        self.free.push(id);
        self.live -= 1;
        key
    }

    /// Number of keys held; equals the operator's key count between visits.
    pub fn len(&self) -> usize {
        self.live
    }

    /// Filed entries; equals `len()` between visits.
    pub fn filed(&self) -> usize {
        self.blocked.len() + self.awaiting.len() + self.ready.len()
    }

    /// Blocked entries the passes have looked at so far.
    pub fn checked(&self) -> u64 {
        self.checked
    }

    /// The lowest window start of the keys held (filed or out), when the index
    /// keeps them (`tracking_starts`): no key's state reads a time point below
    /// it.
    pub fn lowest_start(&self) -> Option<usize> {
        self.starts.as_ref()?.min()
    }
}

#[cfg(test)]
mod due_index_tests {
    use super::{CutSnapshot, DueIndex, DueWindow, Finish};
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open, view_of};
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::frontier_domain::antichains;
    use crate::progress::settled::SettledView;
    use crate::types::TDataTime;
    use std::collections::{HashMap, HashSet};
    use timely::progress::Antichain;

    fn pass(d: &mut DueIndex, live: &[(usize, usize)]) -> Vec<u32> {
        let view = view_of(live);
        let mut out = Vec::new();
        if let Some(cut) = d.settled(&view) {
            d.take_due(&cut, &mut out);
        }
        out.sort();
        out
    }

    /// A live island below a window holds nothing back: the window is due as
    /// soon as it is settled itself.
    #[test]
    fn a_window_above_a_live_island_is_due_once_settled() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(10, 12)), 10);
        assert!(pass(&mut d, &[(0, 0), open(11)]).is_empty());
        // 0 stays live all along
        assert_eq!(pass(&mut d, &[(0, 0), open(13)]), vec![a]);
        // the scalar prefix would still be at 0
        let view = view_of(&[(0, 0), open(13)]);
        let cut = view.cut(0);
        assert_eq!(cut.floor(), 0);
        assert!(DueWindow::new(10, 12).settled_in(&cut));
    }

    /// An island inside the window holds the key until it settles; the parts
    /// around it settling first do not make it due.
    #[test]
    fn a_window_crossing_a_live_island_is_not_due() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(10, 20)), 10);
        assert!(pass(&mut d, &[(14, 15), open(30)]).is_empty());
        assert!(pass(&mut d, &[(15, 15), open(40)]).is_empty());
        assert_eq!(pass(&mut d, &[open(40)]), vec![a]);
    }

    /// A window whose finish is unknown is not due, however much is settled;
    /// once the operator learns the finish, the key is filed and falls due.
    #[test]
    fn a_window_with_an_unknown_finish_is_not_due() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::unfinished(5, 100)), 5);
        assert!(pass(&mut d, &[open(50)]).is_empty());
        assert!(pass(&mut d, &[]).is_empty());
        let mut woken = Vec::new();
        d.wake(99, &mut woken);
        assert!(woken.is_empty());
        d.wake(100, &mut woken);
        assert_eq!(woken, vec![a]);
        assert_eq!(d.filed(), 0);
        d.refile(a, Some(DueWindow::new(5, 30)));
        assert_eq!(pass(&mut d, &[open(50)]), vec![a]);
    }

    /// A change of the settled set looks only at the keys whose blocker it
    /// settled, not at every key.
    #[test]
    fn a_change_looks_only_at_keys_whose_blocker_settled() {
        let mut d = DueIndex::new();
        // 1000 keys far above, 10 keys low
        for k in 0..1000 {
            d.file_new(vec![Int(k)], Some(DueWindow::new(1000 + k as usize, 1000 + k as usize)), 0);
        }
        let low: Vec<u32> = (0..10)
            .map(|k| d.file_new(vec![Int(5000 + k)], Some(DueWindow::new(k as usize, k as usize + 3)), 0))
            .collect();
        assert!(pass(&mut d, &[open(0)]).is_empty());
        assert_eq!(d.checked(), 0);
        // settling 0..=4 looks at the keys blocked at 0..=4 only
        // (a key waits under its window's finish: 3..=12 for the low ones)
        assert_eq!(pass(&mut d, &[open(5)]), low[..2].to_vec());
        assert_eq!(d.checked(), 2);
        // an unchanged settled set is no pass at all
        assert!(pass(&mut d, &[open(5)]).is_empty());
        assert_eq!(d.checked(), 2);
        // settling 5..=12 looks at the other 8 only
        assert_eq!(pass(&mut d, &[open(13)]), low[2..].to_vec());
        assert_eq!(d.checked(), 10);
        assert_eq!(d.filed(), 1000);
    }

    /// Lowering takes the earlier start and the earlier end; a key out for a
    /// visit keeps its place.
    #[test]
    fn lowering_covers_the_state_that_ends_first() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(10, 30)), 10);
        d.lower(a, DueWindow::new(12, 40));
        assert_eq!(d.window(a), Some(DueWindow::new(10, 30)));
        // an older item arrived: earlier start, earlier end
        d.lower(a, DueWindow::new(4, 6));
        assert_eq!(d.window(a), Some(DueWindow::new(4, 6)));
        // the item's start went back, its end did not
        d.lower(a, DueWindow::new(2, 9));
        assert_eq!(d.window(a), Some(DueWindow::new(2, 6)));
        // a known end lowers an unknown one
        let b = d.file_new(vec![Int(2)], Some(DueWindow::unfinished(3, 50)), 3);
        d.lower(b, DueWindow::new(3, 8));
        assert_eq!(d.window(b), Some(DueWindow::new(3, 8)));
        // 7 is live inside b's window, outside a's
        assert_eq!(pass(&mut d, &[(7, 7), open(9)]), vec![a]);
        assert_eq!(pass(&mut d, &[open(9)]), vec![b]);
        d.lower(a, DueWindow::new(0, 0));
        assert_eq!(d.window(a), Some(DueWindow::new(2, 6)));
        assert_eq!(d.filed(), 0);
    }

    /// An item that grew (a merge lowered its start and a bridging merge
    /// raised its finish) moves its key to the later end, which `lower` never
    /// does; an unknown end waits again. A key out for a visit or a wake keeps
    /// its place.
    #[test]
    fn a_reset_window_may_end_later() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(10, 20)), 10);
        d.lower(a, DueWindow::new(12, 30));
        assert_eq!(d.window(a), Some(DueWindow::new(10, 20)));
        d.reset(a, DueWindow::new(6, 30));
        assert_eq!(d.window(a), Some(DueWindow::new(6, 30)));
        // its old end settles: not due
        assert!(pass(&mut d, &[open(21)]).is_empty());
        assert_eq!(pass(&mut d, &[open(31)]), vec![a]);
        d.refile(a, Some(DueWindow::new(6, 40)));
        d.reset(a, DueWindow::unfinished(6, 77));
        assert!(pass(&mut d, &[]).is_empty());
        let mut woken = Vec::new();
        d.wake(77, &mut woken);
        assert_eq!(woken, vec![a]);
        d.reset(a, DueWindow::new(0, 0));
        assert_eq!(d.window(a), Some(DueWindow::unfinished(6, 77)));
        assert_eq!(d.filed(), 0);
    }

    /// A key whose window ends at or below its blocker (the end moved down
    /// into the settled stretch) is due at the next pass.
    #[test]
    fn a_window_known_settled_is_due_at_the_next_pass() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(0, 20)), 0);
        let _ = pass(&mut d, &[open(10)]);
        // blocked at 10 now; its end moves to 8
        d.lower(a, DueWindow::new(0, 8));
        assert_eq!(pass(&mut d, &[open(10)]), vec![a]);
        // nothing protected: due at the next pass as well
        let b = d.file_new(vec![Int(2)], None, 0);
        assert_eq!(pass(&mut d, &[open(10)]), vec![b]);
    }

    /// With no input tail left, everything registered outside the islands is
    /// settled; nothing registered is not.
    #[test]
    fn closed_inputs_settle_up_to_the_highest_registered_time_point() {
        let mut d = DueIndex::new();
        d.register_time(&TDataTime::covering(8, 13));
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(9, 13)), 9);
        let b = d.file_new(vec![Int(2)], Some(DueWindow::new(9, 14)), 9);
        let c = d.file_new(vec![Int(3)], Some(DueWindow::new(2, 5)), 2);
        assert_eq!(pass(&mut d, &[(3, 3)]), vec![a]);
        assert_eq!(pass(&mut d, &[]), vec![c]);
        let _ = b;
        assert_eq!(d.filed(), 1);
    }

    /// A frontier at `Top` holds no time point: it settles as much as a
    /// closed input, and another input's tail still binds.
    #[test]
    fn a_frontier_at_top_holds_nothing() {
        let mut d = DueIndex::new();
        d.register_time(&TDataTime::TimePoint(9));
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(2, 3)), 2);
        let b = d.file_new(vec![Int(2)], Some(DueWindow::new(6, 7)), 6);
        let top = Antichain::from_elem(TDataTime::Top);
        let tail = frontier(&[open(5)]);
        let mut out = Vec::new();
        let view = SettledView::read(&[top.borrow(), tail.borrow()]);
        let cut = d.settled(&view).unwrap();
        d.take_due(&cut, &mut out);
        assert_eq!(out, vec![a]);
        let view = SettledView::read(&[top.borrow()]);
        let cut = d.settled(&view).unwrap();
        d.take_due(&cut, &mut out);
        assert_eq!(out, vec![a, b]);
    }

    #[test]
    fn released_ids_are_reused_and_counted() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(0, 5)), 0);
        assert_eq!(pass(&mut d, &[open(6)]), vec![a]);
        assert_eq!(*d.release(a), vec![Int(1)]);
        assert_eq!(d.len(), 0);
        let b = d.file_new(vec![Int(7)], Some(DueWindow::new(8, 8)), 8);
        assert_eq!(a, b);
        assert_eq!(d.key(b), &vec![Int(7)]);
        assert_eq!(d.len(), 1);
        assert_eq!(d.try_key(b + 1), None);
    }

    #[test]
    fn age_counts_from_the_last_change() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(4, 5)), 4);
        // fruitless visits leave the age growing, so the intervals double
        assert_eq!(d.age(a, 5), 1);
        assert_eq!(d.age(a, 6), 2);
        assert_eq!(d.age(a, 8), 4);
        d.renew(a, 8);
        assert_eq!(d.age(a, 9), 1);
        assert_eq!(pass(&mut d, &[open(9)]), vec![a]);
        let _ = d.release(a);
        // a reused id counts from its own window start, not the old key's change
        let b = d.file_new(vec![Int(2)], Some(DueWindow::new(9, 12)), 9);
        assert_eq!(d.age(b, 12), 3);
    }

    #[test]
    fn the_lowest_start_follows_the_windows() {
        let mut d = DueIndex::new().tracking_starts();
        assert_eq!(d.lowest_start(), None);
        let a = d.file_new(vec![Int(1)], Some(DueWindow::new(10, 20)), 10);
        let b = d.file_new(vec![Int(2)], Some(DueWindow::new(10, 30)), 10);
        let c = d.file_new(vec![Int(3)], None, 0);
        assert_eq!(d.lowest_start(), Some(10));
        d.lower(b, DueWindow::new(4, 8));
        assert_eq!(d.lowest_start(), Some(4));
        assert_eq!(pass(&mut d, &[open(9)]), vec![b, c]);
        // out for a visit, the key still counts
        assert_eq!(d.lowest_start(), Some(4));
        d.refile(b, Some(DueWindow::new(12, 30)));
        let _ = d.release(c);
        assert_eq!(d.lowest_start(), Some(10));
        assert_eq!(pass(&mut d, &[open(21)]), vec![a]);
        let _ = d.release(a);
        assert_eq!(d.lowest_start(), Some(12));
    }

    /// Every answer a cut gives over 0..=13, the queries a pass and the
    /// operators' clean-up rules make.
    fn answers(view: &SettledView, eos: usize) -> Vec<usize> {
        let cut = view.cut(eos);
        let mut out = vec![cut.scan_end(), cut.floor(), cut.eos()];
        for x in 0..=13 {
            out.extend([cut.bound_from(x), cut.settled_down_from(x)]);
        }
        out.extend(cut.settled_stretches().flat_map(|r| [r.lo, r.hi]));
        out
    }

    /// The pass decision skips only passes that would find nothing: over
    /// every pair of inputs of at most two elements on 0..=6 (the two-input
    /// domain, 119,025 pairs) at eos 0, 5, 11 and MAX, a reading matches its
    /// own snapshot, two readings with the same snapshot answer every query of
    /// their cuts alike, and a snapshot matches a reading exactly when it is
    /// that reading's. The raw spellings of the frozen decision split the same
    /// sets into more classes: the passes this one skips.
    #[test]
    fn a_pass_is_skipped_only_when_its_cut_answers_alike() {
        let all = antichains(6, 2);
        assert_eq!(all.len(), 345);
        let mut class: HashMap<CutSnapshot, Vec<usize>> = HashMap::new();
        let mut raw_classes: HashSet<(Vec<(usize, usize)>, Option<usize>, usize)> = HashSet::new();
        let mut view = SettledView::new();
        let mut before: Option<CutSnapshot> = None;
        let mut snap = CutSnapshot::default();
        for a in &all {
            for b in &all {
                let fs = [a.borrow(), b.borrow()];
                view.reread(fs);
                for eos in [0, 5, 11, usize::MAX] {
                    snap.capture(&view, eos);
                    assert!(snap.matches(&view, eos));
                    if let Some(prev) = &before {
                        assert_eq!(prev.matches(&view, eos), *prev == snap, "{fs:?} at {eos}");
                    }
                    let got = answers(&view, eos);
                    assert_eq!(class.entry(snap.clone()).or_insert_with(|| got.clone()), &got, "{fs:?} at {eos}");
                    let raw: Vec<(usize, usize)> = view.stretch_elements().map(|r| (r.lo, r.hi)).collect();
                    raw_classes.insert((raw, view.tail(), eos));
                    before = Some(snap.clone());
                }
            }
        }
        assert!(class.len() < raw_classes.len(), "{} snapshots, {} raw classes", class.len(), raw_classes.len());
    }

    #[test]
    fn finishes_combine_known_before_unknown() {
        let (a, b) = (Finish::At(3), Finish::At(7));
        let (u, v) = (Finish::Unknown { wake: 4 }, Finish::Unknown { wake: 9 });
        assert_eq!(a.later(b), b);
        assert_eq!(a.earlier(b), a);
        assert_eq!(a.later(u), u);
        assert_eq!(u.earlier(b), b);
        assert_eq!(u.later(v), v);
        assert_eq!(u.earlier(v), u);
        assert_eq!(DueWindow::new(2, 5).reaching(Finish::At(9)), DueWindow::new(2, 9));
        assert_eq!(DueWindow::new(2, 5).reaching(Finish::At(1)), DueWindow::new(2, 5));
    }
}
