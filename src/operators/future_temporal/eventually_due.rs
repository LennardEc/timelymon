//! Due windows of bounded EVENTUALLY and its aggregations (see `DueClean`).
//!
//! A key is filed under the window of the run the clean-up rule cuts first:
//! every time point that can still read or change the run.
//! - Below, one hop: a time point that can still carry a timestamp at least
//!   ts(i) - b, i the run's earliest beta, extends the run down once dated,
//!   and a late beta there merges into it. The window starts after the last
//!   time point dated before that (`start_by_ts`), or at 0. It also reaches
//!   every time point that can carry a beta re-deriving a position the run
//!   emitted: that beta's timestamp is at least the position's, so the window
//!   starts no later than the first time point that can carry the timestamp
//!   of the run's lowest position. A run as it grows by inserts and updates
//!   has every position within its earliest beta's reach, so this adds
//!   nothing; a run the [a,b] rule cut back to its last beta keeps the
//!   positions its earlier betas emitted, below that beta's reach, and a late
//!   beta covering one of them would emit it again were the run gone.
//! - Above, two hops: a beta that can carry a timestamp at most ts(d) + b, d
//!   the run's death (`next_death_tp`), re-derives positions of the run up to
//!   its highest one, and a removed run would emit them again. For [0,b] d is
//!   the run's last beta, which is also its highest position, so this is the
//!   reach of the run's highest position. The window ends before the first
//!   time point dated past that (`finish_by_ts`); an undated death counts with
//!   the next date above it, and with none the end is not known yet. For
//!   [a,b], a > 0, the rule first cuts a run back to its last beta, so d is its
//!   earliest beta; it drops a run only once its last beta's reach is
//!   settled, which covers the reach of the run's highest position (that lies
//!   below the last beta).
//!
//! Both ends are closed by DATED time points beyond the run's reach, and the
//! key is due once every time point in between is settled on the data and the
//! time input, so every timestamp in the window is final.
//!
//! The filed window only schedules a visit. A run grows: a late beta merging
//! from below lowers its start, a bridging one raises its death. The core
//! (`DueClean::clean`) computes the key's window again before a visit and
//! files a key whose current window is not settled under it without a visit.
//! A visit measures the settled stretch again from the start of the first
//! run it finds now, never from the filed one, and applies the clean-up rule
//! at the first time point that can carry a timestamp at least b below every
//! time point above that stretch: a run whose death lies below it has its
//! whole window, both ends' dated time points included, inside the stretch
//! (runs are disjoint and ascending, so a later run starts no earlier). A key
//! holding only parked betas has nothing the rule removes; it waits until an
//! update places one, which lowers its window.
//!
//! A parked beta at an undated time point holds back the runs of its key that
//! can hold positions it derives (`clean_up_at`): a run is the dedup memory of
//! the positions it emitted until the beta is placed. A date updates the betas
//! whose window reaches it and those at the undated time points next to it,
//! whose timestamps it bounds (`with_undated_neighbours`), and so places such
//! a beta once its window is known; a watermark can settle the beta's time
//! point, and the windows of the runs it reaches, before that date arrives.
//!
//! The timestamp history is a prefix structure: it is pruned below what input
//! still to come reads, b back from the end of the settled stretch from time
//! point 0 (`HistoryCut::bound_open`). A window start inside that stretch
//! holds nothing back, so a run that never breaks does not keep the history
//! from its earliest beta on:
//! - A due decision reads a window's start only through the settled stretch
//!   it lies in (`SettledCut::bound_from`), the same for every start inside
//!   the stretch, and no beta or date arrives there any more. Below the kept
//!   history the sequence answers with its first kept segment, a dated time
//!   point: a run there reads a timestamp no less than its own, so its window
//!   starts at 0, inside the stretch, and ends no earlier (`run_window`), and
//!   the visit comes no earlier.
//! - An update derives nothing from a run there: [0,b] reads the positions
//!   below its earliest beta from a timestamp no less, which start no lower
//!   than the ones it emitted; [a,b] (a > 0) finds no kept position a below
//!   the first kept timestamp.
//! - A parked beta at an undated time point has emitted nothing, and an
//!   update can still place it once dates around it narrow its timestamp,
//!   reading its own bounds and the dates of its window: the history stays
//!   from where its window can reach (`ParkedReads`). A dated parked beta is
//!   placed only by a date inside its window, at a live time point, whose
//!   reads the bound keeps.
//!
//! A live island at the bottom keeps the history above it (the keys above it
//! are still cleaned).

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, ObservationSequence};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::OverlapFreeSequencesFuture;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_clean::{finish_by_ts, start_by_ts, waiting, DueClean, DueSeq, UNDATED};
use crate::parser::formula_syntax_tree::Constant;
use crate::types::SettledCut;
use std::collections::BTreeMap;

/// The least timestamp `tp` can carry: its own when dated, otherwise that of
/// the last time point dated below it, as timestamps never decrease. Below
/// the kept history: the first kept timestamp, no less.
pub(crate) fn ts_floor(obs_seq: &ObservationSequence, tp: usize) -> usize {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(_, ts) => ts,
        InfinityIntervals::Interval(_, _, low, _) => low,
        InfinityIntervals::InfInterval(_, low) => low,
    }
}

/// The start of the window of a run whose earliest beta is `first`: the first
/// time point that can carry a timestamp at least ts(first) - b, counted from
/// the least timestamp `first` can carry.
fn run_start(first: usize, b: usize, obs_seq: &mut ObservationSequence) -> usize {
    start_by_ts(obs_seq, ts_floor(obs_seq, first).saturating_sub(b))
}

/// Lower `start`, the window start of `seq`'s first run by its earliest
/// beta, to the first time point that can carry the timestamp of the run's
/// lowest position: a beta that re-derives a position the run emitted has a
/// timestamp at least that position's, so it lies at or above it. Only a run
/// cut back to its last beta has positions below that beta's reach.
fn reach_positions(seq: &dyn OverlapFreeSequencesFuture, start: usize, obs_seq: &mut ObservationSequence) -> usize {
    match seq.first_run_lowest() {
        Some(lowest) => start.min(start_by_ts(obs_seq, ts_floor(obs_seq, lowest))),
        None => start,
    }
}

/// The greatest timestamp `tp` can carry: its own when dated, otherwise that
/// of the next time point dated above it; `None` with none above it. Below
/// the kept history: the first kept timestamp, no less.
fn ts_ceiling(obs_seq: &ObservationSequence, tp: usize) -> Option<usize> {
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(_, ts) => Some(ts),
        InfinityIntervals::Interval(_, _, _, up) => Some(up),
        InfinityIntervals::InfInterval(..) => None,
    }
}

/// The window of a run whose earliest beta is `first` and whose death is
/// `death`. An undated death counts with the greatest timestamp it can carry,
/// the next date above it; with none above it the end is not known before a
/// timestamp past its least possible one plus b is dated. A death below the
/// kept history counts with the first kept timestamp: a later end, known.
pub(crate) fn run_window(first: usize, death: usize, b: usize, obs_seq: &mut ObservationSequence) -> DueWindow {
    let start = run_start(first, b, obs_seq);
    let finish = match ts_ceiling(obs_seq, death) {
        Some(ts) => finish_by_ts(obs_seq, ts + b),
        None => Finish::Unknown { wake: ts_floor(obs_seq, death) + b + 1 },
    };
    DueWindow { start, finish }
}

/// The window a key is filed under: its first run's. A key holding only
/// parked betas has nothing the rule removes and no window until an update
/// places one: it waits under an unknown window starting nowhere (the history
/// its undated parked betas read is kept by `ParkedReads`). `None` when the
/// key holds nothing. An unbounded sequence is never due.
pub(crate) fn key_window(
    seq: &dyn OverlapFreeSequencesFuture,
    obs_seq: &mut ObservationSequence,
) -> Option<DueWindow> {
    let Some(b) = seq.window_end() else {
        return Some(DueWindow::unfinished(0, UNDATED));
    };
    match (seq.first_run_beta(), seq.next_death_tp()) {
        (Some(first), Some(death)) => {
            let mut window = run_window(first, death, b, obs_seq);
            window.start = reach_positions(seq, window.start, obs_seq);
            Some(window)
        }
        _ => seq.first_parked().map(|_| waiting()),
    }
}

/// What can lower a key's window: the earliest beta of its first run. It
/// moves only when a beta arrives or is placed ahead of it. A later beta
/// joining the first run moves the death up, which the filed window, ending
/// earlier, already covers (the pass that finds it due files the key again
/// under its current window, see `DueClean::clean`); a parked beta
/// changes nothing a visit removes. The run's lowest position moves below
/// its earliest beta's reach only when a visit cuts the run back, and the
/// visit files the key again.
pub(crate) fn window_marks(seq: &dyn OverlapFreeSequencesFuture) -> Option<usize> {
    seq.first_run_beta()
}

/// File a key whose state just changed: a new key under its window, an
/// existing one lowered to it (an older beta arrived, or an update placed a
/// parked beta ahead of the first run).
pub(crate) fn file_or_lower(
    due: &mut DueClean,
    key: &Vec<Constant>,
    is_new: bool,
    seq: &dyn OverlapFreeSequencesFuture,
    obs_seq: &mut ObservationSequence,
) {
    let window = key_window(seq, obs_seq);
    if is_new {
        due.file(key.clone(), window);
    } else if let Some(window) = window {
        due.lower(key, window);
    }
}

/// The time points whose dates the parked betas at undated time points still
/// read, by key: each key's earliest such beta reads from the first time
/// point that can carry a timestamp b below its own least one (`run_start`),
/// the others from no lower. The history stays from the dated time point
/// before the lowest of them (`HistoryCut::bound_open`): a watermark can
/// settle such a beta's time point undated, and an update that places it
/// later (its timestamp is narrowed by the dates around it) still reads them.
/// A key holding one is never dropped (the rule keeps parked betas).
#[derive(Default)]
pub(crate) struct ParkedReads {
    by_key: HashMap<Vec<Constant>, usize>,
    /// Read start -> number of keys reading from it.
    starts: BTreeMap<usize, u32>,
}

impl ParkedReads {
    /// `key`'s state `seq` changed (an insert or an update): note where its
    /// earliest undated parked beta reads from now.
    pub(crate) fn note(
        &mut self,
        key: &Vec<Constant>,
        seq: &dyn OverlapFreeSequencesFuture,
        obs_seq: &mut ObservationSequence,
    ) {
        if self.by_key.is_empty() && seq.first_parked().is_none() {
            return;
        }
        let reads = match (seq.window_end(), seq.first_parked_undated(obs_seq)) {
            (Some(b), Some(tp)) => Some(run_start(tp, b, obs_seq)),
            _ => None,
        };
        let old = match reads {
            Some(start) => self.by_key.insert(key.clone(), start),
            None => self.by_key.remove(key),
        };
        if old == reads {
            return;
        }
        if let Some(old) = old {
            if let Some(n) = self.starts.get_mut(&old) {
                *n -= 1;
                if *n == 0 {
                    self.starts.remove(&old);
                }
            }
        }
        if let Some(start) = reads {
            *self.starts.entry(start).or_insert(0) += 1;
        }
    }

    /// The lowest time point a parked beta at an undated time point reads.
    pub(crate) fn lowest(&self) -> Option<usize> {
        self.starts.keys().next().copied()
    }
}

/// The time point the rule cuts at after the settled stretch up to `high`:
/// the first one that can carry a timestamp at least b below every time point
/// above `high`. A run whose death lies below it has every reader settled.
/// `None` when no timestamp lies that far below.
pub(crate) fn rule_cut(high: usize, b: usize, obs_seq: &mut ObservationSequence) -> Option<usize> {
    let reach = ts_floor(obs_seq, high + 1).checked_sub(b).filter(|r| *r > 0)?;
    Some(start_by_ts(obs_seq, reach))
}

impl DueSeq for dyn OverlapFreeSequencesFuture {
    /// The filed window only scheduled the visit: the first run can have grown
    /// down since it was filed, so the settled stretch is measured from the
    /// start of the first run found now, not from `from`, and the rule cuts
    /// after that stretch. Every run the rule drops lies inside it, and so
    /// does the earliest beta the [a,b] rule cuts back (it reads only time
    /// points from its own window start up to itself). A run cut back before
    /// is measured from below its lowest position (`reach_positions`). Called
    /// by the core, `from` already is that start (it computes the window
    /// again before the visit); the rule measures again for any other caller.
    ///
    /// The rule never cuts past where a parked beta at an undated time point
    /// can place positions (`run_start` of it; see the module doc): a run
    /// holding positions it can still derive stays their dedup memory. Every
    /// such position carries a timestamp at least b below the beta's least
    /// one, and a run whose betas all lie below that holds none of them.
    fn clean_up_at(
        &mut self,
        _from: usize,
        _high: usize,
        cut: &SettledCut,
        obs_seq: &mut ObservationSequence,
    ) -> CleanUp {
        let (Some(b), Some(first)) = (self.window_end(), self.first_run_beta()) else {
            return CleanUp::Keep;
        };
        let start = reach_positions(self, run_start(first, b, obs_seq), obs_seq);
        let Some(high) = cut.bound_from(start).checked_sub(1).filter(|high| *high >= start) else {
            return CleanUp::Keep;
        };
        let Some(mut cut) = rule_cut(high, b, obs_seq) else {
            return CleanUp::Keep;
        };
        if let Some(parked) = self.first_parked_undated(obs_seq) {
            cut = cut.min(run_start(parked, b, obs_seq));
        }
        self.clean_below(cut)
    }
    fn due_window(&mut self, obs_seq: &mut ObservationSequence) -> Option<DueWindow> {
        key_window(self, obs_seq)
    }
    /// Only unbounded windows pace by the oldest beta; EVENTUALLY cleans
    /// bounded windows only.
    fn oldest(&mut self) -> Option<usize> {
        None
    }
    fn index_slot(&mut self) -> Option<usize> {
        Some(self.agenda_edge())
    }
}

#[cfg(test)]
mod eventually_due_tests {
    use super::{key_window, rule_cut, run_window, ParkedReads};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::{DueWindow, Finish};
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
        init_overlap_free_future_eventually, OverlapFreeSequencesFuture,
    };
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::due_clean::{DueClean, DueSeq, HistoryCut};
    use crate::operators::future_temporal::future_shared_functionalities::eventually_relevant_range_a_b;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::{SettledCut, TDataTime};
    use std::ops::Range;
    use timely::progress::Antichain;

    type Store = HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>>;

    /// An input frontier from its live bounds: `(lo, usize::MAX)` is the open
    /// tail at `lo`, `(t, t)` the single live time point `t`.
    fn frontier(live: &[(usize, usize)]) -> Antichain<TDataTime> {
        let mut a = Antichain::new();
        for &(lo, hi) in live {
            a.insert(TDataTime::covering(lo, hi));
        }
        a
    }

    fn open(tp: usize) -> (usize, usize) {
        (tp, usize::MAX)
    }

    fn positions(ranges: Vec<Range<usize>>) -> Vec<usize> {
        ranges.into_iter().flatten().collect()
    }

    /// Windows of [0,b] runs on a dated sequence: closed below after the last
    /// time point dated before ts(first) - b, above before the first one dated
    /// past ts(death) + b, unknown until that is dated.
    #[test]
    fn run_windows_are_closed_by_dated_time_points() {
        let mut obs = ObservationSequence::init();
        // tp: 0  1  2  3  4  5  6  7
        // ts: 10 12 12 15 20 21 30 40
        for (tp, ts) in [(0, 10), (1, 12), (2, 12), (3, 15), (4, 20), (5, 21), (6, 30), (7, 40)] {
            obs.insert(tp, ts);
        }
        // ts(4) - 5 = 15: the last tp dated before 15 is 2; 21 + 5 = 26: the
        // first tp dated past it is 6
        assert_eq!(run_window(4, 5, 5, &mut obs), DueWindow::new(3, 5));
        // nothing dated past 40 + 5 yet
        assert_eq!(run_window(7, 7, 5, &mut obs).finish, Finish::Unknown { wake: 46 });
        // an undated death above every date: known no earlier than its least
        // timestamp allows
        assert_eq!(run_window(7, 8, 5, &mut obs).finish, Finish::Unknown { wake: 46 });
        // with a date above it, it counts with that date, 50 + 5, two hops up
        obs.insert(9, 50);
        assert_eq!(run_window(7, 8, 5, &mut obs).finish, Finish::Unknown { wake: 56 });
        obs.insert(10, 60);
        assert_eq!(run_window(7, 8, 5, &mut obs), DueWindow::new(7, 9));
        // the run's earliest beta reaches below every date: from 0
        assert_eq!(run_window(1, 1, 5, &mut obs).start, 0);
    }

    /// The filed window only schedules a visit. EVENTUALLY [0,10], tp = ts: a
    /// run from a beta at 30 is filed under [20, 40]. A late beta at 25 merges
    /// into it from below, and the key is not lowered here: the run's window
    /// starts at 15 now. Time point 18 stays live while [20, 40] settles. The
    /// visit must measure the run it finds and keep it, or the late beta at 18
    /// emits 15..18 a second time.
    #[test]
    fn a_visit_measures_the_run_it_finds() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=120 {
            obs.insert(tp, tp);
        }
        let k = vec![Int(1)];
        let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
        assert_eq!(positions(seq.insert_beta(30, &mut obs)), (20..=30).collect::<Vec<_>>());
        super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        assert_eq!(key_window(seq.as_ref(), &mut obs), Some(DueWindow::new(20, 40)));
        assert_eq!(positions(seq.insert_beta(25, &mut obs)), (15..20).collect::<Vec<_>>());
        assert_eq!(key_window(seq.as_ref(), &mut obs), Some(DueWindow::new(15, 40)));
        let f = frontier(&[(18, 18), open(61)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        let seq = store.get_mut(&k).expect("the run is read from 18");
        assert_eq!(positions(seq.insert_beta(18, &mut obs)), (8..15).collect::<Vec<_>>());
        // 18 settles: the run goes once its window, from 8 now, is settled
        let f = frontier(&[open(100)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.is_empty());
    }

    /// A live island below a run but within its reach holds the run, however
    /// much above it settles; one below its reach holds nothing back.
    /// EVENTUALLY [0,10], tp = ts, betas at 30 (window [20, 40]) and at 60
    /// (window [50, 70]) under two keys, 25 live.
    #[test]
    fn an_island_within_reach_below_holds_the_run() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=200 {
            obs.insert(tp, tp);
        }
        for (key, tp) in [(1, 30), (2, 60)] {
            let k = vec![Int(key)];
            let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
            let _ = seq.insert_beta(tp, &mut obs);
            super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        }
        let f = frontier(&[(25, 25), open(200)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.contains_key(&vec![Int(1)]), "25 can still carry a beta that merges into the run at 30");
        assert!(!store.contains_key(&vec![Int(2)]), "25 cannot reach the run at 60");
        // a late beta at 25 emits only what the kept run did not
        let seq = store.get_mut(&vec![Int(1)]).unwrap();
        assert_eq!(positions(seq.insert_beta(25, &mut obs)), (15..20).collect::<Vec<_>>());
    }

    /// A run cut back to its last beta keeps every position it emitted, and a
    /// late beta that covers one of them is read against it. EVENTUALLY
    /// [2,6], tp = ts: betas at 20, 24, .., 40 emit 14..=38 as one run. With
    /// 30 live the visit cuts the run back to its beta at 40, whose own reach
    /// starts at 34; then 30 settles and 33 is live: a beta there covers
    /// 27..=31. The run must stay until 33 is settled (its window starts at
    /// 14, the first time point that can carry the timestamp of position 14),
    /// or the late beta emits 27..=31 a second time. A visit measures from
    /// there too, whatever window the key was filed under.
    #[test]
    fn a_cut_back_run_is_read_from_its_lowest_position() {
        let interval = TimeInterval::new(2, TS::new(6));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=120 {
            obs.insert(tp, tp);
        }
        let k = vec![Int(1)];
        let mut emitted: Vec<usize> = Vec::new();
        let mut beta = |tp: usize, due: &mut DueClean, store: &mut Store, obs: &mut ObservationSequence| {
            let is_new = !store.contains_key(&k);
            let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
            let marks = super::window_marks(seq.as_ref());
            emitted.extend(positions(seq.insert_beta(tp, obs)));
            if is_new || super::window_marks(seq.as_ref()) != marks {
                super::file_or_lower(due, &k, is_new, seq.as_ref(), obs);
            }
        };
        for tp in (20..=40).step_by(4) {
            beta(tp, &mut due, &mut store, &mut obs);
        }
        let f = frontier(&[(30, 30), open(121)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert_eq!(store[&k].first_run_beta(), Some(40), "the run is cut back to its last beta");
        assert_eq!(key_window(store[&k].as_ref(), &mut obs).map(|w| w.start), Some(14));
        let settled = SettledCut::from_frontiers(&[frontier(&[(33, 33), open(121)]).borrow()], 0);
        let seq = store.get_mut(&k).unwrap();
        assert_eq!(DueSeq::clean_up_at(seq.as_mut(), 34, 120, &settled, &mut obs), CleanUp::Keep);
        assert_eq!(seq.first_run_beta(), Some(40));
        let f = frontier(&[(33, 33), open(121)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.contains_key(&k), "33 can still carry a beta that re-derives positions of the run");
        beta(33, &mut due, &mut store, &mut obs);
        let f = frontier(&[open(121)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.is_empty());
        drop(beta);
        emitted.sort();
        assert_eq!(emitted, (14..=38).collect::<Vec<_>>(), "every position once");
    }

    /// The rule's cut after a settled stretch: the first time point that can
    /// carry a timestamp b below the least one above the stretch, dated or not.
    #[test]
    fn the_rule_cut_reaches_b_below_what_lies_above() {
        let mut obs = ObservationSequence::init();
        for (tp, ts) in [(0, 10), (1, 12), (2, 12), (3, 15), (4, 20), (5, 21), (6, 30)] {
            obs.insert(tp, ts);
        }
        // above 4 lies ts 21 or more: runs dead below ts 16 are read by none
        assert_eq!(rule_cut(4, 5, &mut obs), Some(4));
        // above 6 nothing is dated: 7 can carry ts 30 again
        assert_eq!(rule_cut(6, 5, &mut obs), Some(6));
        assert_eq!(rule_cut(0, 20, &mut obs), None);
        let mut id = ObservationSequence::init_identity();
        assert_eq!(rule_cut(40, 10, &mut id), Some(31));
    }

    /// Run `seq`'s betas one per time point (tp = ts), cleaning at due
    /// windows, against a store that never cleans: equal verdicts, and the
    /// store stays bounded although time point 0 stays live in an island.
    fn island_run(interval: TimeInterval, b: usize) {
        let mut due = DueClean::new(interval);
        let mut history = HistoryCut::new(interval).expect("a bounded window");
        let mut store: Store = HashMap::default();
        let mut never: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        let mut obs_never = ObservationSequence::init();
        let mut most = 0;
        let mut got: Vec<(usize, i64)> = Vec::new();
        let mut want: Vec<(usize, i64)> = Vec::new();
        // time point 0 is dated but its data stays live; a key per time point,
        // a hot key that comes back every 3 of them, and one that comes back b
        // after its last beta, five times: its run is read from above until the
        // next beta (dropping it sooner emits the shared position twice)
        obs.insert(0, 0);
        obs_never.insert(0, 0);
        for tp in 1..3_000usize {
            obs.insert(tp, tp);
            obs_never.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
            due.dated(tp, &mut store, &mut obs);
            let mut keys = vec![tp as i64, -((tp / 3) as i64)];
            if tp % b == 0 {
                keys.push(-100_000 - (tp / (5 * b)) as i64);
            }
            for key in keys {
                let k = vec![Int(key)];
                let is_new = !store.contains_key(&k);
                let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
                for p in positions(seq.insert_beta(tp, &mut obs)) {
                    got.push((p, key));
                }
                super::file_or_lower(&mut due, &k, is_new, seq.as_ref(), &mut obs);
                let seq_never = never.entry(k).or_insert_with(|| init_overlap_free_future_eventually(interval));
                for p in positions(seq_never.insert_beta(tp, &mut obs_never)) {
                    want.push((p, key));
                }
            }
            let f = frontier(&[(0, 0), open(tp + 1)]);
            if let Some(cut) = due.clean(&[f.borrow()], &mut store, None, &mut obs) {
                assert!(history.bound_open(None, &cut, &mut obs).is_none(), "the island keeps the history");
            }
            assert_eq!(due.len(), store.len());
            most = most.max(store.len());
        }
        // a key lives while b + 1 time points can read it from below and above,
        // plus a pace
        assert!(most <= 3 * (2 * b + 2 + b / 2 + 2), "store reached {most} keys");
        // the island's own beta arrives, among the history above it
        for key in [7_000i64, -1] {
            let k = vec![Int(key)];
            let is_new = !store.contains_key(&k);
            let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
            for p in positions(seq.insert_beta(0, &mut obs)) {
                got.push((p, key));
            }
            super::file_or_lower(&mut due, &k, is_new, seq.as_ref(), &mut obs);
            let seq_never = never.entry(k).or_insert_with(|| init_overlap_free_future_eventually(interval));
            for p in positions(seq_never.insert_beta(0, &mut obs_never)) {
                want.push((p, key));
            }
        }
        // the same verdicts, each once
        got.sort();
        want.sort();
        assert_eq!(got, want);
        // the island settles: the history goes as far as no window reads it
        let f = frontier(&[open(3_000)]);
        let cut = due.clean(&[f.borrow()], &mut store, None, &mut obs).unwrap();
        let bound = history.bound_open(None, &cut, &mut obs).expect("the history moves");
        assert!(bound > 2_000, "pruned to {bound} only");
        // with no input left, what stays waits for a date past the last one:
        // its window's, or that of its pace (half a window) after a visit
        let f = frontier(&[]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.values().all(|s| s.next_death_tp().map_or(true, |d| d + b + (b + 1) / 2 + 1 >= 2_999)));
        assert!(store.len() <= 2 * (b + 2), "{} keys stay", store.len());
    }

    /// A live island at the bottom holds nothing back above it: the keys whose
    /// windows lie above it are cleaned as those settle, with the verdicts of
    /// a store that never cleans.
    #[test]
    fn keys_above_a_live_island_are_cleaned_0_b() {
        island_run(TimeInterval::new(0, TS::new(10)), 10);
    }

    #[test]
    fn keys_above_a_live_island_are_cleaned_a_b() {
        island_run(TimeInterval::new(2, TS::new(10)), 10);
    }

    /// A run of [a,b] is cut back to its last beta once its earliest is dead,
    /// and goes once that one is; a key holding only a parked beta waits
    /// however much is settled, and falls due once an update places it.
    #[test]
    fn parked_betas_wait_for_their_place() {
        let interval = TimeInterval::new(2, TS::new(4));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=10 {
            obs.insert(tp, tp);
        }
        let k = vec![Int(1)];
        // the beta at 12 cannot be placed: 11 and 12 are undated
        let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
        assert!(seq.insert_beta(12, &mut obs).is_empty());
        assert_eq!(seq.first_parked(), Some(12));
        super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        assert_eq!(key_window(seq.as_ref(), &mut obs), Some(DueWindow::unfinished(usize::MAX, super::UNDATED)));
        let f = frontier(&[open(11)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        let f = frontier(&[]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert_eq!(store.len(), 1, "a parked beta is never due");
        // 11 and 12 are dated: the update places the beta and lowers the key
        obs.insert(11, 11);
        due.dated(11, &mut store, &mut obs);
        obs.insert(12, 12);
        due.dated(12, &mut store, &mut obs);
        let range = eventually_relevant_range_a_b(14, 16, &mut obs, 12).unwrap();
        let seq = store.get_mut(&k).unwrap();
        let placed = positions(seq.update(&mut obs, range));
        assert_eq!(placed, vec![8, 9, 10]);
        super::file_or_lower(&mut due, &k, false, seq.as_ref(), &mut obs);
        for tp in 13..=17 {
            obs.insert(tp, tp);
            due.dated(tp, &mut store, &mut obs);
        }
        // read up to ts 16
        let f = frontier(&[open(16)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert_eq!(store.len(), 1);
        let f = frontier(&[open(17)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.is_empty());
    }

    /// The history goes b back from the end of the settled stretch from time
    /// point 0, once that moved by half a window, whatever window starts inside
    /// the stretch: a due decision reads the start only through the stretch it
    /// lies in. A run whose history went reads the first kept timestamp: its
    /// window starts at 0 and ends no earlier, and its visit removes it.
    #[test]
    fn the_history_goes_b_back_from_the_settled_stretch() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut due = DueClean::new(interval);
        let mut history = HistoryCut::new(interval).expect("a bounded window");
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for tp in 0..=200 {
            obs.insert(tp, 1_000 + 2 * tp);
        }
        let k = vec![Int(1)];
        let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
        let _ = seq.insert_beta(100, &mut obs);
        super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        // ts(100) - 10 = 1190 is ts(95); 1200 + 10 = 1210 lies before ts(106)
        assert_eq!(key_window(seq.as_ref(), &mut obs), Some(DueWindow::new(95, 105)));
        // 0..=60 settled: input above 60 reads back to ts 1110, tp 55
        let cut = SettledCut::from_frontiers(&[frontier(&[open(61)]).borrow()], 0);
        assert_eq!(history.bound_open(None, &cut, &mut obs), Some(54));
        obs.clean_up_tp(54);
        // half a window later in timestamps, not before
        let cut = SettledCut::from_frontiers(&[frontier(&[open(63)]).borrow()], 0);
        assert_eq!(history.bound_open(None, &cut, &mut obs), None);
        let cut = SettledCut::from_frontiers(&[frontier(&[open(64)]).borrow()], 0);
        assert_eq!(history.bound_open(None, &cut, &mut obs), Some(57));
        // the stretch ends at 97: 98 reads back to 92
        let cut = SettledCut::from_frontiers(&[frontier(&[(98, 98), open(190)]).borrow()], 0);
        assert_eq!(history.bound_open(None, &cut, &mut obs), Some(91));
        // 0..=189 settled: past the stored window's start at 95
        let cut = SettledCut::from_frontiers(&[frontier(&[open(190)]).borrow()], 0);
        assert_eq!(history.bound_open(None, &cut, &mut obs), Some(183));
        obs.clean_up_tp(183);
        // the run reads ts(183) = 1366: its window starts at 0 and ends before
        // 189, the first time point dated past 1366 + 10
        assert_eq!(key_window(store[&k].as_ref(), &mut obs), Some(DueWindow::new(0, 188)));
        let f = frontier(&[open(190)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.is_empty());
    }

    /// A run that never breaks (a key with a beta at every time point) keeps
    /// its earliest beta, and so its window start, for good. It holds no
    /// history back: the sequence stays within about a window and a half of
    /// the settled end, and the verdicts are those of a store that never
    /// cleans or prunes. Keys that live once are cleaned beside it.
    fn unbroken_run(interval: TimeInterval) {
        let b = interval.get_raw_end();
        let mut due = DueClean::new(interval);
        let mut history = HistoryCut::new(interval).expect("a bounded window");
        let mut parked = ParkedReads::default();
        let mut store: Store = HashMap::default();
        let mut never: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        let mut obs_never = ObservationSequence::init();
        let mut got: Vec<(usize, i64)> = Vec::new();
        let mut want: Vec<(usize, i64)> = Vec::new();
        let mut longest = 0;
        for tp in 0..2_000usize {
            obs.insert(tp, tp);
            obs_never.insert(tp, tp);
            due.register_time(&TDataTime::TimePoint(tp));
            due.dated(tp, &mut store, &mut obs);
            for key in [0, 1 + tp as i64] {
                let k = vec![Int(key)];
                let is_new = !store.contains_key(&k);
                let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
                let marks = super::window_marks(seq.as_ref());
                for p in positions(seq.insert_beta(tp, &mut obs)) {
                    got.push((p, key));
                }
                if is_new || super::window_marks(seq.as_ref()) != marks {
                    super::file_or_lower(&mut due, &k, is_new, seq.as_ref(), &mut obs);
                }
                parked.note(&k, seq.as_ref(), &mut obs);
                let seq_never = never.entry(k).or_insert_with(|| init_overlap_free_future_eventually(interval));
                for p in positions(seq_never.insert_beta(tp, &mut obs_never)) {
                    want.push((p, key));
                }
            }
            let f = frontier(&[open(tp + 1)]);
            if let Some(cut) = due.clean(&[f.borrow()], &mut store, None, &mut obs) {
                if let Some(bound) = history.bound_open(parked.lowest(), &cut, &mut obs) {
                    obs.clean_up_tp(bound);
                }
            }
            longest = longest.max(obs.to_flat().len());
        }
        got.sort();
        want.sort();
        assert_eq!(got, want);
        assert!(store.contains_key(&vec![Int(0)]), "the run lives");
        // [a,b]: the betas at 0 and 1 park for good (no position a below them)
        assert_eq!(parked.lowest(), None);
        assert!(store.len() <= 2 * b + 4, "{} keys stay", store.len());
        assert!(longest <= 2 * b + 4, "the history reached {longest} segments");
    }

    #[test]
    fn an_unbroken_run_holds_no_history_0_b() {
        unbroken_run(TimeInterval::new(0, TS::new(10)));
    }

    #[test]
    fn an_unbroken_run_holds_no_history_a_b() {
        unbroken_run(TimeInterval::new(2, TS::new(10)));
    }

    /// EVENTUALLY [2,5]: a beta at 61 arrives before 61 and 62 are dated and
    /// parks. 62's date bounds 61 to [105, 108], which puts position 57 (ts
    /// 103) in its window; here no update runs with that date (the operator's
    /// sweep of it places the beta, `with_undated_neighbours`). A watermark
    /// settles 61 undated. An update can still place the beta (here a later
    /// one), and it reads 61's bounds and 57's date: the history stays from
    /// where the parked beta reads, not from where input still to come reads
    /// (62).
    #[test]
    fn an_undated_parked_beta_keeps_what_it_reads() {
        let interval = TimeInterval::new(2, TS::new(5));
        let mut due = DueClean::new(interval);
        let mut parked = ParkedReads::default();
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        obs.insert(57, 103);
        obs.insert(60, 105);
        let k = vec![Int(1)];
        let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
        assert!(seq.insert_beta(61, &mut obs).is_empty());
        super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        parked.note(&k, seq.as_ref(), &mut obs);
        // ts 105 - 5 = 100: nothing is dated before it
        assert_eq!(parked.lowest(), Some(0));
        obs.insert(62, 108);
        obs.insert(63, 115);
        let f = frontier(&[open(67)]);
        let cut = due.clean(&[f.borrow()], &mut store, None, &mut obs).expect("a pass");
        assert_eq!(store.len(), 1, "a parked beta is never due");
        // input from 67 on reads back to ts 110, the parked beta to ts 100
        assert_eq!(HistoryCut::new(interval).unwrap().bound_open(None, &cut, &mut obs), Some(62));
        let mut history = HistoryCut::new(interval).unwrap();
        assert_eq!(history.bound_open(parked.lowest(), &cut, &mut obs), None);
        let seq = store.get_mut(&k).unwrap();
        assert_eq!(positions(seq.update(&mut obs, 61..62)), vec![57]);
        parked.note(&k, seq.as_ref(), &mut obs);
        assert_eq!(parked.lowest(), None);
        assert_eq!(history.bound_open(parked.lowest(), &cut, &mut obs), Some(62));
    }

    /// EVENTUALLY [2,5] (from the combined evaluation's fixture M_rep_s744): a
    /// beta at 11 parks before 11 and 12 are dated, a beta at 10 (ts 30) emits
    /// 8 and 9 (ts 25 and 28). 0..=16 settle with 11 undated, and the run's
    /// window with them. 12's date bounds 11 to [30, 31], which puts 9 in its
    /// window too, but no update looks at it then. The run stays while the
    /// parked beta can still derive its positions: the update that places the
    /// beta later emits nothing again.
    #[test]
    fn an_undated_parked_beta_holds_back_the_runs_it_reaches() {
        let interval = TimeInterval::new(2, TS::new(5));
        let mut due = DueClean::new(interval);
        let mut store: Store = HashMap::default();
        let mut obs = ObservationSequence::init();
        for (tp, ts) in [(4, 15), (5, 18), (6, 18), (7, 18), (8, 25), (9, 28), (10, 30)] {
            obs.insert(tp, ts);
        }
        let k = vec![Int(1)];
        let seq = store.entry(k.clone()).or_insert_with(|| init_overlap_free_future_eventually(interval));
        assert!(seq.insert_beta(11, &mut obs).is_empty());
        super::file_or_lower(&mut due, &k, true, seq.as_ref(), &mut obs);
        let seq = store.get_mut(&k).unwrap();
        assert_eq!(positions(seq.insert_beta(10, &mut obs)), vec![8, 9]);
        super::file_or_lower(&mut due, &k, false, seq.as_ref(), &mut obs);
        for (tp, ts) in [(12, 31), (15, 34), (17, 37)] {
            obs.insert(tp, ts);
            due.dated(ts, &mut store, &mut obs);
        }
        // the run's window: from 8 (ts 30 - 5 = 25, and 7 is dated before it)
        // to 16 (17 is the first time point dated past 30 + 5)
        assert_eq!(key_window(store[&k].as_ref(), &mut obs), Some(DueWindow::new(8, 16)));
        let f = frontier(&[open(17)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        let seq = store.get_mut(&k).expect("the parked beta keeps the key");
        assert_eq!(seq.first_run_beta(), Some(10), "and the run it reaches");
        assert!(seq.update(&mut obs, 11..12).is_empty(), "9 was emitted once");
        assert_eq!(seq.first_parked(), None);
        // placed, the beta joins the run, which goes once its window settles
        for (tp, ts) in [(18, 38), (19, 40)] {
            obs.insert(tp, ts);
            due.dated(ts, &mut store, &mut obs);
        }
        let f = frontier(&[open(20)]);
        let _ = due.clean(&[f.borrow()], &mut store, None, &mut obs);
        assert!(store.is_empty());
    }
}
