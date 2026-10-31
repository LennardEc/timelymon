//! `FinalRule`: when a pending output at a time point is final. Two sinks hold
//! outputs until then: an aggregation's release (`Aggregate`) and an asked
//! join's answer (`HoldingProbe`). Both read the same rule off the inputs'
//! settled set.
//!
//! A past window's output at t reads the operand at t and below. It is final
//! once nothing still to come can change it:
//! - the prefix: every time point up to t is settled on the time input and on
//!   the operand, so every fact and every timestamp it reads is in;
//! - the erosion, above a live time point (a bounded window ending at b,
//!   over an operand whose stamps cover their payloads): in a settled stretch
//!   `[lo, hi]` whose time point below is live, from the first time point
//!   whose timestamp lies more than b above that live time point's. Every
//!   time point below the stretch has a timestamp at most that one, so nothing
//!   still to come there reaches it.
//!
//! An output that reads its own time point's timestamp (`own_timestamp`)
//! stops the prefix after the last time point that has its timestamp: a time
//! point beyond it lies in no window with an end yet, and once its time point
//! has elapsed none can confirm its timestamp later.
//!
//! A future window's output at t reads the operand at t and above: final once
//! its whole window is settled (the erosion of each settled stretch below its
//! release cut-off, and the prefix strictly below `safe_cut_off`).

use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::framework::Clocks;
use crate::operators::future_temporal::future_shared_functionalities::{release_cut_off, safe_cut_off};
use crate::progress::settled::{TimedView, TopRule};

/// The timestamp a past erosion measures a settled stretch's final part
/// from, given the stretch's first time point: the time point below it
/// (`erosion_anchor_ts`), or the stretch's own first time point in the
/// LETPAST twins (`resolved_ts`).
pub(crate) type Anchor = fn(&mut ObservationSequence, usize) -> Option<usize>;

/// Which time points of a settled stretch an erosion finds final.
#[derive(Clone, Copy)]
pub(crate) enum Erosion {
    /// A past window ending at `b`: those whose timestamp lies more than `b`
    /// above the stretch's anchor, to the stretch's end. No beta still to come
    /// below the stretch reaches them.
    Past { b: usize, anchor: Anchor },
    /// A future window ending at `b`: those from the stretch's start below its
    /// release cut-off (`release_cut_off`), whose whole window lies in the
    /// stretch.
    Future { b: usize },
}

impl Erosion {
    /// The part of the settled stretch `stretch` the erosion finds final, if
    /// any. It reads exact timestamps only: the anchor's, and the first time
    /// point whose timestamp is known to exceed it by more than `b`.
    pub(crate) fn final_part(self, stretch: Run, obs: &mut ObservationSequence) -> Option<Run> {
        let Run { lo, hi } = stretch;
        match self {
            Erosion::Past { b, anchor } => {
                let ts_lo = anchor(obs, lo)?;
                let bound = ts_lo.saturating_add(b).saturating_add(1);
                let InfinityIntervalsReturn::Literal(first) = obs.associated_lower_bound_ts(bound) else {
                    return None;
                };
                let first = first.max(lo);
                (first <= hi).then(|| Run::new(first, hi))
            }
            Erosion::Future { b } => {
                let a = release_cut_off(hi, b, obs)?;
                (a > lo).then(|| Run::new(lo, a - 1))
            }
        }
    }
}

/// Where a pending output's window lies, which decides when it is final.
#[derive(Clone, Copy)]
pub(crate) enum PendingWindow {
    /// A past window: final once its positions are settled, by the prefix,
    /// and above a live time point by `erosion` (a bounded window over an
    /// operand whose stamps cover their payloads). With `own_timestamp` the
    /// output reads its own time point's timestamp, so the prefix ends after
    /// the last time point that has one. The erosion's cut ends at the time
    /// input's end of stream.
    Past { erosion: Option<Erosion>, own_timestamp: bool },
    /// A bounded future window ending at `b`: final once the whole window is
    /// settled. The erosion's cut ends at the time input's end of stream, and
    /// the prefix releases strictly below `safe_cut_off(tp, b)` (a later beta
    /// with a tied timestamp still reaches its window's edge).
    Future { b: usize },
    /// A future window without an end: a beta at any later time point can
    /// still reach any position, so nothing is final before the end of the
    /// stream.
    Unbounded,
    /// A past window on the LETPAST cycle: the progress decides what is final
    /// (`LetPastProgress`), and the sink finds nothing final of its own.
    Cycle,
}

/// When a pending output at a time point is final (module doc). A step reads
/// the inputs' settled set: the erosion's part of each settled stretch, then
/// the prefix up to the highest time point the time input named.
pub(crate) struct FinalRule {
    window: PendingWindow,
    /// The last time point the prefix reached so far: below the floor, or the
    /// highest time point the time input named once nothing is live; for an
    /// output that reads its own timestamp, cut after the last time point
    /// that has one.
    prefix: Option<usize>,
}

impl FinalRule {
    pub(crate) fn new(window: PendingWindow) -> Self {
        FinalRule { window, prefix: None }
    }

    pub(crate) fn window(&self) -> PendingWindow {
        self.window
    }

    /// One step. `eroded` gets each run the erosion finds final, ascending.
    /// Returns, when the prefix rose since the last step, the last time point
    /// final by the prefix: a past window's prefix end, or for a future
    /// window the last one below `safe_cut_off(tp, b)` (none when that is 0).
    /// Nothing for `Unbounded` and `Cycle`.
    pub(crate) fn step(
        &mut self,
        obs: &mut ObservationSequence,
        view: &TimedView,
        clocks: &Clocks,
        mut eroded: impl FnMut(Run),
    ) -> Option<usize> {
        let (erosion, own_timestamp) = match self.window {
            PendingWindow::Unbounded | PendingWindow::Cycle => return None,
            PendingWindow::Past { erosion, own_timestamp } => (erosion, own_timestamp),
            PendingWindow::Future { b } => (Some(Erosion::Future { b }), false),
        };
        if let Some(erosion) = erosion {
            for stretch in view.cut(clocks.time.eos()).settled_stretches() {
                if let Some(run) = erosion.final_part(stretch, obs) {
                    eroded(run);
                }
            }
        }
        let settled = view.prefix(TopRule::Block).last_settled(Some(clocks.time.highest().unwrap_or(0)))?;
        let end = if own_timestamp {
            let below = settled.saturating_add(1);
            obs.undated_run_below(below).min(below).checked_sub(1)?
        } else {
            settled
        };
        if self.prefix.is_some_and(|reached| end <= reached) {
            return None;
        }
        self.prefix = Some(end);
        match self.window {
            PendingWindow::Future { b } => safe_cut_off(end, b, obs).filter(|a| *a > 0).map(|a| a - 1),
            _ => Some(end),
        }
    }

    /// A past window: every time point up to it is final by the prefix.
    pub(crate) fn prefix_end(&self) -> Option<usize> {
        match self.window {
            PendingWindow::Past { .. } => self.prefix,
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FinalRule, PendingWindow};
    use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::framework::Clocks;
    use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::progress::settled::{TimedView, TopRule};
    use crate::types::TDataTime;
    use timely::progress::Antichain;

    fn rng_of(seed: u64) -> impl FnMut(usize) -> usize {
        let mut x = seed | 1;
        move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        }
    }

    /// A random antichain of an input: nothing, `{Top}`, an open tail, or
    /// live stretches below one, rising with `floor`.
    fn frontier(rng: &mut impl FnMut(usize) -> usize, floor: usize) -> Antichain<TDataTime> {
        match rng(8) {
            0 => Antichain::new(),
            1 => Antichain::from_elem(TDataTime::Top),
            _ => {
                let mut f = Antichain::new();
                let mut at = floor;
                for _ in 0..rng(3) {
                    let hi = at + rng(3);
                    f.insert(TDataTime::covering(at, hi));
                    at = hi + 2 + rng(3);
                }
                f.insert(TDataTime::open(at));
                f
            }
        }
    }

    /// The prefix pass the aggregations had: `NotificatorWithMemory` fed the
    /// highest time point the time input named, its `highest_tp` of the
    /// view's prefix under `TopRule::Block`, and for a future window the
    /// last time point below `safe_cut_off`. `FinalRule` returns the same at
    /// every step, over random views that rise and random timestamps.
    #[test]
    fn the_prefix_pass_is_the_aggregations() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base());
        for _ in 0..300 {
            let b = rng(4);
            let window = if rng(2) == 0 { PendingWindow::Past { erosion: None, own_timestamp: false } } else { PendingWindow::Future { b } };
            let mut rule = FinalRule::new(window);
            let mut legacy = NotificatorWithMemory::init();
            let mut obs = ObservationSequence::init();
            let mut clocks = Clocks::default();
            let (mut ts, mut floor) = (0, 0);
            for tp in 0..30 {
                if rng(3) != 0 {
                    ts += rng(3);
                    obs.insert(tp, ts);
                }
                clocks.time.name(tp);
                floor += rng(2);
                let (time, data) = (frontier(&mut rng, floor), frontier(&mut rng, floor));
                let view = TimedView::read(&[time.borrow(), data.borrow()]);
                let got = rule.step(&mut obs, &view, &clocks, |_| {});
                legacy.register_time_point(clocks.time.highest().unwrap());
                let expected = legacy.highest_tp(view.prefix(TopRule::Block)).and_then(|tp| match window {
                    PendingWindow::Future { b } => safe_cut_off(tp, b, &mut obs).filter(|a| *a > 0).map(|a| a - 1),
                    _ => Some(tp),
                });
                assert_eq!(got, expected, "step at {tp}");
            }
        }
    }

    /// With `own_timestamp` the prefix ends after the last time point below
    /// the floor that has its timestamp, `min(e, undated_run_below(e))`, and
    /// never comes down, also when a timestamp arrives late below it.
    #[test]
    fn the_own_timestamp_end_is_the_probes() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base() ^ 0x5bd1);
        for _ in 0..300 {
            let mut rule = FinalRule::new(PendingWindow::Past { erosion: None, own_timestamp: true });
            let mut obs = ObservationSequence::init();
            let mut clocks = Clocks::default();
            let mut floor = 0;
            let mut held_back = Vec::new();
            let mut last = None;
            for tp in 0..30 {
                // about one in four timestamps comes some steps late
                if rng(4) == 0 {
                    held_back.push(tp);
                } else {
                    obs.insert(tp, tp);
                }
                if rng(3) == 0 {
                    if let Some(late) = held_back.pop() {
                        obs.insert(late, late);
                    }
                }
                clocks.time.name(tp);
                floor = (floor + rng(2)).min(tp + 1);
                let time = Antichain::from_elem(TDataTime::open(floor));
                let view = TimedView::read(&[time.borrow()]);
                let got = rule.step(&mut obs, &view, &clocks, |_| {});
                let expected = obs.undated_run_below(floor).min(floor).checked_sub(1);
                if let Some(end) = got {
                    assert_eq!(Some(end), expected, "the end at step {tp}");
                    assert!(last.map_or(true, |l| end > l), "the end rose");
                    last = Some(end);
                }
                assert_eq!(rule.prefix_end(), last);
                assert!(expected <= last || expected.is_none(), "the end keeps up: {expected:?} vs {last:?}");
            }
        }
    }
}
