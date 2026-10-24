//! What every family's clean-up through due windows shares: the agenda of the
//! keys' due windows (`DueClean`) and the policy that prunes the timestamp
//! history after each pass (`HistoryPolicy`), in one `DueWindows`; and the
//! reach of an item through a window ending at b (`reach`).
//!
//! A pass visits the keys whose window the settled set of the inputs covers
//! (`DueClean::clean`), then the policy drops the history below what any
//! window or live time point still reads. The families differ in how they
//! compute and file a key's window, which stays with them, and in the
//! policy:
//! - the past families prune by timestamp (`PastHistoryCut`);
//! - UNTIL and NOT UNTIL prune by time point (`HistoryCut`), and keep their
//!   history for an [a,*) window with a > 0 (`None`);
//! - EVENTUALLY prunes by time point without the stored window starts, below
//!   what its parked betas at time points without a timestamp read
//!   (`OpenHistory`).

use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::due_clean::{DueClean, DueSeq, DueStates, HistoryCut, PastHistoryCut};
use crate::operators::future_temporal::eventually_due::ParkedReads;
use crate::parser::formula_syntax_tree::Constant;
use crate::progress::settled::{SettledCut, TimedView};
use crate::types::TDataTime;

/// How a family drops its timestamp history after a pass.
pub(crate) trait HistoryPolicy {
    /// After a pass with the settled set `cut`: drop the history below what
    /// any of `due`'s windows or a live time point still reads.
    fn prune(&mut self, due: &DueClean, cut: &SettledCut, obs_seq: &mut ObservationSequence);
}

impl HistoryPolicy for PastHistoryCut {
    fn prune(&mut self, due: &DueClean, cut: &SettledCut, obs_seq: &mut ObservationSequence) {
        if let Some(bound) = self.bound(due, cut, obs_seq) {
            obs_seq.clean_up_ts(bound);
        }
    }
}

/// `None` for an [a,*) window with a > 0, which keeps its history.
impl HistoryPolicy for Option<HistoryCut> {
    fn prune(&mut self, due: &DueClean, cut: &SettledCut, obs_seq: &mut ObservationSequence) {
        if let Some(bound) = self.as_mut().and_then(|h| h.bound(due, cut, obs_seq)) {
            obs_seq.clean_up_tp(bound);
        }
    }
}

/// EVENTUALLY's history: by time point, without the stored window starts
/// (`HistoryCut::bound_open`), and never below what a parked beta at a time
/// point without a timestamp reads (`ParkedReads`, noted at every change of
/// a key's state, whatever its window does).
pub(crate) struct OpenHistory {
    cut: Option<HistoryCut>,
    pub(crate) parked: ParkedReads,
}

impl OpenHistory {
    pub(crate) fn new(cut: Option<HistoryCut>) -> Self {
        Self { cut, parked: ParkedReads::default() }
    }
}

impl HistoryPolicy for OpenHistory {
    fn prune(&mut self, _due: &DueClean, cut: &SettledCut, obs_seq: &mut ObservationSequence) {
        if let Some(bound) = self.cut.as_mut().and_then(|h| h.bound_open(self.parked.lowest(), cut, obs_seq)) {
            obs_seq.clean_up_tp(bound);
        }
    }
}

/// A family's due windows and its history policy (module doc).
pub(crate) struct DueWindows<H> {
    due: DueClean,
    history: H,
}

impl<H: HistoryPolicy> DueWindows<H> {
    pub(crate) fn new(due: DueClean, history: H) -> Self {
        Self { due, history }
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.due.register_time(time);
    }

    /// The window a key is filed under (`DueClean::filed`).
    pub(crate) fn filed(&self, window: DueWindow, first_read: Option<usize>) -> DueWindow {
        self.due.filed(window, first_read)
    }

    /// A new key, whose state a visit would remove first has the due window
    /// `window` (`None`: it holds none yet).
    pub(crate) fn file(&mut self, key: Vec<Constant>, window: Option<DueWindow>) {
        self.due.file(key, window);
    }

    /// The key now holds state whose due window is `window` (`DueClean::lower`).
    pub(crate) fn lower(&mut self, key: &Vec<Constant>, window: DueWindow) {
        self.due.lower(key, window);
    }

    /// A time point was dated with `ts`: file the keys whose window end can
    /// have become known.
    pub(crate) fn dated<S: DueSeq + ?Sized>(
        &mut self,
        ts: usize,
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.due.dated(ts, states, obs_seq);
    }

    /// Visit the keys whose window the settled set of the inputs covers
    /// (`view`, the time input's included), then prune the history. Call it
    /// after the operator's own resolution and release in the activation.
    /// Returns the settled set when a pass ran.
    pub(crate) fn clean<'v, S: DueSeq + ?Sized>(
        &mut self,
        view: &'v TimedView,
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) -> Option<SettledCut<'v>> {
        let cut = self.due.clean(view, states, obs_seq)?;
        self.history.prune(&self.due, &cut, obs_seq);
        Some(cut)
    }

    /// `clean` under the frontiers `fs`, the time input's first, for the
    /// tests, which drive the passes from raw frontiers.
    #[cfg(test)]
    pub(crate) fn clean_frontiers<S: DueSeq + ?Sized>(
        &mut self,
        fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
        states: &mut impl DueStates<S>,
        obs_seq: &mut ObservationSequence,
    ) {
        self.clean(&TimedView::read(fs), states, obs_seq);
    }

    /// The agenda, for a family's own filing rules (UNTIL's
    /// `file_or_lower_alpha` and `file_or_lower_beta`, EVENTUALLY's
    /// `file_or_lower`).
    pub(crate) fn agenda(&mut self) -> &mut DueClean {
        &mut self.due
    }

    pub(crate) fn history(&self) -> &H {
        &self.history
    }

    pub(crate) fn history_mut(&mut self) -> &mut H {
        &mut self.history
    }

    /// Number of keys held; equals the operator's key count between passes.
    pub(crate) fn len(&self) -> usize {
        self.due.len()
    }
}

/// The reach of an item at a time point through a window ending at b, for
/// the families that read it at the item's own time point (SINCE, UNTIL and
/// NOT UNTIL), and when a key's window can have moved down.
pub(crate) mod reach {
    use crate::building_blocks::state_cleaner_data_structures::due_index::Finish;
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::operators::due_clean::{finish_by_ts, start_by_ts, ts_bounds};

    /// The first time point that can carry a timestamp at least ts(tp) - b,
    /// `tp` read at its least timestamp: an item at `tp` reaches no position
    /// below it, and the one before it is dated (or it is 0).
    pub(crate) fn down(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> usize {
        let (low, _) = ts_bounds(obs_seq, tp);
        start_by_ts(obs_seq, low.saturating_sub(b))
    }

    /// The last time point that can carry a timestamp at most ts(tp) + b,
    /// `tp` read at its greatest timestamp: the one after it is dated past
    /// that bound. Unknown while none is, or `tp` has no upper bound yet;
    /// it can become known once a time point is dated ts(tp) + b + 1 or
    /// later, `tp` read at its least timestamp.
    pub(crate) fn up(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> Finish {
        match ts_bounds(obs_seq, tp) {
            (_, Some(up)) => finish_by_ts(obs_seq, up + b),
            (low, None) => Finish::Unknown { wake: low + b + 1 },
        }
    }

    /// Whether a key's first item moved from `before` down to `after`, or
    /// the key got its first one: its window can start or end lower.
    pub(crate) fn moved_down(before: Option<usize>, after: Option<usize>) -> bool {
        match (before, after) {
            (Some(b), Some(a)) => a < b,
            (None, Some(_)) => true,
            _ => false,
        }
    }
}

/// The copies `reach` replaces, as they were, for the tests.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::building_blocks::state_cleaner_data_structures::due_index::Finish;
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::operators::due_clean::{finish_by_ts, start_by_ts, ts_bounds};

    /// since_due's `reach_down`.
    pub(crate) fn since_reach_down(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> usize {
        let lo = ts_bounds(obs_seq, tp).0;
        start_by_ts(obs_seq, lo.saturating_sub(b))
    }

    /// since_due's `reach_up`.
    pub(crate) fn since_reach_up(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> Finish {
        match ts_bounds(obs_seq, tp) {
            (_, Some(hi)) => finish_by_ts(obs_seq, hi + b),
            (lo, None) => Finish::Unknown { wake: lo + b + 1 },
        }
    }

    /// until_due's `reach_start`.
    pub(crate) fn until_reach_start(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> usize {
        let (low, _) = ts_bounds(obs_seq, tp);
        start_by_ts(obs_seq, low.saturating_sub(b))
    }

    /// until_due's `reach_finish`.
    pub(crate) fn until_reach_finish(obs_seq: &mut ObservationSequence, tp: usize, b: usize) -> Finish {
        match ts_bounds(obs_seq, tp) {
            (_, Some(up)) => finish_by_ts(obs_seq, up + b),
            (low, None) => Finish::Unknown { wake: low + b + 1 },
        }
    }

    /// since_due's `moved_down`.
    pub(crate) fn since_moved_down(before: Option<usize>, after: Option<usize>) -> bool {
        match (before, after) {
            (Some(b), Some(a)) => a < b,
            (None, Some(_)) => true,
            _ => false,
        }
    }

    /// relational_operators' `ends_sooner`.
    pub(crate) fn ends_sooner(before: Option<usize>, after: Option<usize>) -> bool {
        match (before, after) {
            (Some(b), Some(a)) => a < b,
            (None, Some(_)) => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod due_windows_tests {
    use super::{legacy, reach};
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::test_infrastructure::test_seeds;

    /// An observation sequence over time points 0..n, each dated with
    /// probability 1/2 at a timestamp rising by 0 to 2, and with its history
    /// pruned below a random timestamp half of the time: stretches without
    /// a timestamp at the bottom, in the middle and at the top.
    fn sequence(rng: &mut impl FnMut(usize) -> usize, n: usize) -> ObservationSequence {
        let mut obs_seq = ObservationSequence::init();
        let mut ts = 0;
        for tp in 0..n {
            ts += rng(3);
            if rng(2) == 0 {
                obs_seq.insert(tp, ts);
            }
        }
        if rng(2) == 0 {
            obs_seq.clean_up_ts(rng(ts + 1));
        }
        obs_seq
    }

    /// `reach::down` and `reach::up` are SINCE's and UNTIL's frozen pairs on
    /// every time point of random sequences, for windows ending at 0 to 4.
    #[test]
    fn the_reach_is_the_frozen_pairs() {
        let seeds = test_seeds!();
        let mut x = seeds.base() | 1;
        let mut rng = |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        };
        for _ in 0..300 {
            let n = 1 + rng(16);
            let mut obs_seq = sequence(&mut rng, n);
            for tp in 0..n + 2 {
                for b in 0..5 {
                    let down = reach::down(&mut obs_seq, tp, b);
                    assert_eq!(down, legacy::since_reach_down(&mut obs_seq, tp, b), "tp {tp}, b {b}");
                    assert_eq!(down, legacy::until_reach_start(&mut obs_seq, tp, b), "tp {tp}, b {b}");
                    let up = reach::up(&mut obs_seq, tp, b);
                    assert_eq!(up, legacy::since_reach_up(&mut obs_seq, tp, b), "tp {tp}, b {b}");
                    assert_eq!(up, legacy::until_reach_finish(&mut obs_seq, tp, b), "tp {tp}, b {b}");
                }
            }
        }
    }

    /// `reach::moved_down` is SINCE's `moved_down` and the projection's
    /// `ends_sooner` on every pair of None and 0 to 5.
    #[test]
    fn moved_down_is_the_frozen_comparisons() {
        let marks: Vec<Option<usize>> = std::iter::once(None).chain((0..6).map(Some)).collect();
        for &before in &marks {
            for &after in &marks {
                let moved = reach::moved_down(before, after);
                assert_eq!(moved, legacy::since_moved_down(before, after), "{before:?} -> {after:?}");
                assert_eq!(moved, legacy::ends_sooner(before, after), "{before:?} -> {after:?}");
            }
        }
    }
}
