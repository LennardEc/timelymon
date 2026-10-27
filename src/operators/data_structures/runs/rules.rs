//! Each family's rules for [`super::fold`]: how a run takes in the
//! witnesses of a run it swallows, the cursor and order of its pending
//! extensions, and how the run of a new beta goes in.
//!
//! The families differ in:
//! - a merged run's witness: a past run takes the last witness of the run
//!   it swallows (ONCE's `[0, b]` updates keep the latest of all); a
//!   future run keeps the earlier first witness in the updates of EVENTUALLY
//!   `[0, b]`, UNTIL and NOT UNTIL, and takes the swallowed run's in the
//!   updates of EVENTUALLY `[a, b]` and in every insert;
//! - SINCE keeps the farther end of the two alpha stretches and UNTIL the
//!   swallowed run's start; NOT SINCE and NOT UNTIL keep none;
//! - the side a family does not fold: a two-ended SINCE run that lowers
//!   swallows the runs below it that it reaches, and a two-ended UNTIL or
//!   EVENTUALLY run that rises swallows those above it (whatever lies between
//!   is that run's, so only the gap is emitted); every other run extends
//!   alone;
//! - the cursor: ONCE, SINCE and two-ended UNTIL and EVENTUALLY apply the
//!   extensions of the runs a run swallows to the merged run; NOT SINCE skips
//!   them, reports it, and its caller computes the merged run's extension
//!   anew; the other future families take every extension in turn;
//! - in an insert, the run below the new one: whether it emits up to the
//!   new run's end even when that adds nothing, and when it lowers to the
//!   new run's start (a future run that lowers there swallows every run
//!   further down that this reaches).

use std::cmp::{max, min};
use std::ops::Range;

use super::fold::{Absorb, Alone, Cursor, Emit, FoldRules, GroupKey, GroupRules, InsertRules, Lowering, Order, Pending, Swallows};
use crate::operators::data_structures::overlap_free_partial_sequences::types as ofps;
use crate::operators::data_structures::overlap_free_sequences::types as ofs;

/// The run takes the last witness of the run above it that it swallows.
pub struct TakeLast;

impl Absorb<ofs::PastSat0> for TakeLast {
    fn absorb(into: &mut ofs::PastSat0, swallowed: &ofs::PastSat0) {
        into.tp = swallowed.tp;
    }
}
impl Absorb<ofs::PastSatA> for TakeLast {
    fn absorb(into: &mut ofs::PastSatA, swallowed: &ofs::PastSatA) {
        into.highest_tp = swallowed.highest_tp;
    }
}
impl Absorb<ofs::FutureSatA> for TakeLast {
    fn absorb(into: &mut ofs::FutureSatA, swallowed: &ofs::FutureSatA) {
        into.highest_tp = swallowed.highest_tp;
    }
}
impl Absorb<ofps::PastSat0> for TakeLast {
    fn absorb(into: &mut ofps::PastSat0, swallowed: &ofps::PastSat0) {
        into.tp = swallowed.tp;
    }
}
impl Absorb<ofps::PastSatA> for TakeLast {
    fn absorb(into: &mut ofps::PastSatA, swallowed: &ofps::PastSatA) {
        into.current_tp = swallowed.current_tp;
    }
}
impl Absorb<ofps::FutureSatA> for TakeLast {
    fn absorb(into: &mut ofps::FutureSatA, swallowed: &ofps::FutureSatA) {
        into.current_tp = swallowed.current_tp;
    }
}

/// The run keeps the later of the two last witnesses. A past `[0, b]` run
/// keeps one witness, the one its reach is recomputed from, and the reach
/// runs forwards: the merged run must keep the latest.
pub struct LatestLast;

impl Absorb<ofs::PastSat0> for LatestLast {
    fn absorb(into: &mut ofs::PastSat0, swallowed: &ofs::PastSat0) {
        into.tp = into.tp.max(swallowed.tp);
    }
}

/// The run keeps the earlier of the two first witnesses. A future `[0, b]`
/// run's reach runs backwards from its first witness: the merged run must
/// keep the earliest.
pub struct EarliestFirst;

impl Absorb<ofs::FutureSat0> for EarliestFirst {
    fn absorb(into: &mut ofs::FutureSat0, swallowed: &ofs::FutureSat0) {
        into.tp = min(swallowed.tp, into.tp);
    }
}
impl Absorb<ofps::FutureSat0> for EarliestFirst {
    fn absorb(into: &mut ofps::FutureSat0, swallowed: &ofps::FutureSat0) {
        into.tp = min(swallowed.tp, into.tp);
    }
}
impl Absorb<ofps::FutureSatA> for EarliestFirst {
    fn absorb(into: &mut ofps::FutureSatA, swallowed: &ofps::FutureSatA) {
        into.prev_tp = min(swallowed.prev_tp, into.prev_tp);
    }
}

/// The run takes the first witness of the run below it that it swallows.
pub struct TakeFirst;

impl Absorb<ofs::FutureSat0> for TakeFirst {
    fn absorb(into: &mut ofs::FutureSat0, swallowed: &ofs::FutureSat0) {
        into.tp = swallowed.tp;
    }
}
impl Absorb<ofs::FutureSatA> for TakeFirst {
    fn absorb(into: &mut ofs::FutureSatA, swallowed: &ofs::FutureSatA) {
        into.lowest_tp = swallowed.lowest_tp;
    }
}
impl Absorb<ofs::PastSatA> for TakeFirst {
    fn absorb(into: &mut ofs::PastSatA, swallowed: &ofs::PastSatA) {
        into.lowest_tp = swallowed.lowest_tp;
    }
}

/// SINCE: the run takes the last witness of the run above it that it
/// swallows, and keeps the farther end of the two alpha stretches (a merged
/// run whose stretch ended below its last witness would miss the next
/// alpha).
pub struct TakeLastFarthestStretch;

impl Absorb<ofps::PastSat0> for TakeLastFarthestStretch {
    fn absorb(into: &mut ofps::PastSat0, swallowed: &ofps::PastSat0) {
        into.tp = swallowed.tp;
        into.seq = max(into.seq, swallowed.seq);
    }
}
impl Absorb<ofps::PastSatA> for TakeLastFarthestStretch {
    fn absorb(into: &mut ofps::PastSatA, swallowed: &ofps::PastSatA) {
        into.current_tp = swallowed.current_tp;
        into.seq = max(into.seq, swallowed.seq);
    }
}

/// SINCE, a run whose lowering swallows the run below it: the run takes that
/// run's first witness and keeps the farther end of the two alpha stretches.
pub struct TakeFirstFarthestStretch;

impl Absorb<ofps::PastSatA> for TakeFirstFarthestStretch {
    fn absorb(into: &mut ofps::PastSatA, swallowed: &ofps::PastSatA) {
        into.prev_tp = swallowed.prev_tp;
        into.seq = max(into.seq, swallowed.seq);
    }
}

/// UNTIL updates: the run keeps the earlier first witness and takes the
/// alpha stretch start of the run below it that it swallows.
pub struct EarliestFirstTakeStretch;

impl Absorb<ofps::FutureSat0> for EarliestFirstTakeStretch {
    fn absorb(into: &mut ofps::FutureSat0, swallowed: &ofps::FutureSat0) {
        into.tp = min(swallowed.tp, into.tp);
        into.seq = swallowed.seq;
    }
}
impl Absorb<ofps::FutureSatA> for EarliestFirstTakeStretch {
    fn absorb(into: &mut ofps::FutureSatA, swallowed: &ofps::FutureSatA) {
        into.prev_tp = min(swallowed.prev_tp, into.prev_tp);
        into.seq = swallowed.seq;
    }
}

/// UNTIL inserts: the run takes the first witness and the alpha stretch
/// start of the run below it that it swallows.
pub struct TakeFirstTakeStretch;

impl Absorb<ofps::FutureSat0> for TakeFirstTakeStretch {
    fn absorb(into: &mut ofps::FutureSat0, swallowed: &ofps::FutureSat0) {
        into.tp = swallowed.tp;
        into.seq = swallowed.seq;
    }
}
impl Absorb<ofps::FutureSatA> for TakeFirstTakeStretch {
    fn absorb(into: &mut ofps::FutureSatA, swallowed: &ofps::FutureSatA) {
        into.prev_tp = swallowed.prev_tp;
        into.seq = swallowed.seq;
    }
}

/// ONCE, both bounded shapes.
pub struct Once;
/// EVENTUALLY, both bounded shapes.
pub struct Eventually;
/// SINCE, and the inserts of NOT SINCE.
pub struct Since;
/// SINCE with a lower bound above 0, time updates: they lower a run after
/// its fold.
pub struct SinceTime;
/// NOT SINCE's updates.
pub struct NotSince;
/// UNTIL, and the inserts of NOT UNTIL.
pub struct Until;
/// NOT UNTIL's updates.
pub struct NotUntil;

macro_rules! fold_rules {
    ($family:ty, $record:ty, $absorb:ty, $cursor:expr, $order:expr) => {
        impl FoldRules<$record> for $family {
            type Absorb = $absorb;
            type Other = Alone;
            const CURSOR: Cursor = $cursor;
            const ORDER: Order = $order;
        }
    };
}

// ONCE keeps the extensions of the runs a run swallows: they apply to the
// merged run in turn, whether or not every swallowed run has one. A `[0, b]`
// run keeps the latest last witness, as its grouping does.
fold_rules!(Once, ofs::PastSat0, LatestLast, Cursor::Keep, Order::OtherFirst);
fold_rules!(Eventually, ofs::FutureSat0, EarliestFirst, Cursor::Step, Order::OtherFirst);
fold_rules!(NotSince, ofps::PastSat0, TakeLast, Cursor::ByIndex, Order::OtherFirst);
fold_rules!(NotSince, ofps::PastSatA, TakeLast, Cursor::ByIndex, Order::OtherFirst);
fold_rules!(Until, ofps::FutureSat0, EarliestFirstTakeStretch, Cursor::Step, Order::OtherFirst);
fold_rules!(NotUntil, ofps::FutureSat0, EarliestFirst, Cursor::Step, Order::OtherFirst);
fold_rules!(NotUntil, ofps::FutureSatA, EarliestFirst, Cursor::Step, Order::OtherFirst);

/// A SINCE extension that raises a run stays inside the run's alpha stretch:
/// every caller caps it there.
fn within_stretch(seq: usize, highest_out: usize, pending: &Pending) {
    if let Some(h) = pending.highest {
        assert!(h <= highest_out || h <= seq, "SINCE extension {pending:?} leaves the alpha stretch ending at {seq}");
    }
}

impl FoldRules<ofps::PastSat0> for Since {
    type Absorb = TakeLastFarthestStretch;
    type Other = Alone;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherFirst;
    fn check_pending(run: &ofps::PastSat0, pending: &Pending) {
        within_stretch(run.seq, run.highest_out, pending);
    }
}
impl FoldRules<ofps::PastSatA> for Since {
    type Absorb = TakeLastFarthestStretch;
    type Other = Swallows<TakeFirstFarthestStretch>;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherFirst;
    fn check_pending(run: &ofps::PastSatA, pending: &Pending) {
        within_stretch(run.seq, run.highest_out, pending);
    }
}
impl FoldRules<ofps::PastSatA> for SinceTime {
    type Absorb = TakeLastFarthestStretch;
    type Other = Swallows<TakeFirstFarthestStretch>;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherAfterFold;
    fn check_pending(run: &ofps::PastSatA, pending: &Pending) {
        within_stretch(run.seq, run.highest_out, pending);
    }
}

/// UNTIL with a window from a above 0, in its alpha and time updates: a run
/// whose extension raises it swallows the runs above it that the raise
/// reaches, so that no two runs are left whose outputs overlap or touch (a
/// late timestamp can put a position between two runs into the window of the
/// lower run's betas alone). The merged run keeps its first witness and the
/// start of its alpha stretch and takes the last witness of the run it
/// swallows, as a grouping of the extensions does, and the extensions of the
/// runs it swallowed then apply to it in turn.
impl FoldRules<ofps::FutureSatA> for Until {
    type Absorb = EarliestFirstTakeStretch;
    type Other = Swallows<TakeLast>;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherFirst;
}

/// ONCE with a window from a above 0, in its time updates, the mirror: a late
/// timestamp can lower a run's first output into the run below it. The run
/// swallows the runs below it that the lowering reaches and takes the first
/// witness of the run it swallows; the extensions of the runs it swallows
/// above it apply to it in turn.
impl FoldRules<ofs::PastSatA> for Once {
    type Absorb = TakeLast;
    type Other = Swallows<TakeFirst>;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherFirst;
}

/// EVENTUALLY with a window from a above 0, in its time updates, likewise: a
/// late timestamp can raise a run's last output into the run above it, whose
/// own extension need not be pending (a beta placed from its timestamp's
/// bounds, the one above it from its own). The run swallows the runs above
/// it that the raise reaches and takes the last witness of the run it
/// swallows, and their extensions then apply to it in turn.
impl FoldRules<ofs::FutureSatA> for Eventually {
    type Absorb = TakeFirst;
    type Other = Swallows<TakeLast>;
    const CURSOR: Cursor = Cursor::Keep;
    const ORDER: Order = Order::OtherLastUnlessFolding;
}

macro_rules! group_rules {
    ($family:ty, $record:ty, $absorb:ty, $key:expr) => {
        impl GroupRules<$record> for $family {
            type Absorb = $absorb;
            const KEY: GroupKey = $key;
        }
    };
}

group_rules!(Once, ofs::PastSat0, LatestLast, GroupKey::Equal);
group_rules!(Once, ofs::PastSatA, TakeLast, GroupKey::Overlapping);
group_rules!(Eventually, ofs::FutureSat0, EarliestFirst, GroupKey::Equal);
group_rules!(Eventually, ofs::FutureSatA, TakeLast, GroupKey::Overlapping);
group_rules!(SinceTime, ofps::PastSatA, TakeLastFarthestStretch, GroupKey::Overlapping);
group_rules!(Until, ofps::FutureSatA, TakeLast, GroupKey::Overlapping);

impl InsertRules<ofs::PastSat0> for Once {
    type Absorb = TakeLast;
    const PRED_RAISE: Emit = Emit::Always;
    fn admit_pred(run: &mut ofs::PastSat0, new: &ofs::PastSat0) {
        run.tp = max(run.tp, new.tp);
    }
    fn admit_succ(_run: &mut ofs::PastSat0, _new: &ofs::PastSat0, _out: &mut Vec<Range<usize>>) {}
}

impl InsertRules<ofs::PastSatA> for Once {
    type Absorb = TakeLast;
    const PRED_RAISE: Emit = Emit::Always;
    /// A new run can start below the run below it when that run's first
    /// output came from window bounds computed before its timestamp was
    /// known; once every timestamp is known it starts at or above it, and the
    /// lowering does nothing.
    const PRED_LOWERS: Lowering = Lowering::AfterRaise;
    const LOWERING_SWALLOWS: bool = true;
    fn admit_pred(run: &mut ofs::PastSatA, new: &ofs::PastSatA) {
        run.highest_tp = max(new.highest_tp, run.highest_tp);
    }
    fn absorb_below(run: &mut ofs::PastSatA, swallowed: &ofs::PastSatA) {
        TakeFirst::absorb(run, swallowed);
    }
    fn admit_succ(run: &mut ofs::PastSatA, new: &ofs::PastSatA, _out: &mut Vec<Range<usize>>) {
        run.lowest_tp = min(run.lowest_tp, new.lowest_tp);
    }
}

impl InsertRules<ofs::FutureSat0> for Eventually {
    type Absorb = TakeFirst;
    const PRED_RAISE: Emit = Emit::Always;
    fn admit_pred(run: &mut ofs::FutureSat0, new: &ofs::FutureSat0) {
        run.tp = min(new.tp, run.tp);
    }
    fn admit_succ(run: &mut ofs::FutureSat0, new: &ofs::FutureSat0, _out: &mut Vec<Range<usize>>) {
        run.tp = min(run.tp, new.tp);
    }
}

impl InsertRules<ofs::FutureSatA> for Eventually {
    type Absorb = TakeFirst;
    const PRED_RAISE: Emit = Emit::Added;
    /// The run keeps the later of its own last witness and the new run's.
    fn admit_pred(run: &mut ofs::FutureSatA, new: &ofs::FutureSatA) {
        run.highest_tp = max(run.highest_tp, new.highest_tp);
    }
    fn admit_succ(run: &mut ofs::FutureSatA, new: &ofs::FutureSatA, _out: &mut Vec<Range<usize>>) {
        run.lowest_tp = min(run.lowest_tp, new.lowest_tp);
    }
}

impl InsertRules<ofps::PastSat0> for Since {
    type Absorb = TakeLastFarthestStretch;
    const PRED_RAISE: Emit = Emit::Always;
    fn admit_pred(run: &mut ofps::PastSat0, new: &ofps::PastSat0) {
        run.tp = max(new.tp, run.tp);
        run.seq = max(run.seq, new.seq);
    }
    fn admit_succ(run: &mut ofps::PastSat0, new: &ofps::PastSat0, _out: &mut Vec<Range<usize>>) {
        run.seq = max(run.seq, new.seq);
    }
    fn admit_bridge(run: &mut ofps::PastSat0, _own: &ofps::PastSat0, new: &ofps::PastSat0) {
        run.seq = max(run.seq, new.seq);
    }
}

impl InsertRules<ofps::PastSatA> for Since {
    type Absorb = TakeLastFarthestStretch;
    const PRED_RAISE: Emit = Emit::Added;
    const PRED_LOWERS: Lowering = Lowering::BeforeRaise;
    const LOWERING_SWALLOWS: bool = true;
    fn admit_pred(run: &mut ofps::PastSatA, new: &ofps::PastSatA) {
        run.current_tp = max(run.current_tp, new.current_tp);
        run.seq = max(run.seq, new.seq);
    }
    fn absorb_below(run: &mut ofps::PastSatA, swallowed: &ofps::PastSatA) {
        TakeFirstFarthestStretch::absorb(run, swallowed);
    }
    /// A run above whose last witness ended below the new run's would take
    /// the new run's last witness and its outputs' end, emitting up to it.
    /// The search puts the run above at or after the new run's last witness,
    /// so today this never applies.
    fn admit_succ(run: &mut ofps::PastSatA, new: &ofps::PastSatA, out: &mut Vec<Range<usize>>) {
        run.seq = max(run.seq, new.seq);
        if run.current_tp < new.current_tp {
            out.push(run.highest_out + 1..new.highest_out + 1);
            run.current_tp = new.current_tp;
            run.highest_out = new.highest_out;
        }
        run.prev_tp = min(run.prev_tp, new.prev_tp);
    }
    /// The run keeps the later of its own last witness and the swallowed
    /// runs'.
    fn admit_bridge(run: &mut ofps::PastSatA, own: &ofps::PastSatA, new: &ofps::PastSatA) {
        run.current_tp = max(run.current_tp, own.current_tp);
        run.seq = max(run.seq, new.seq);
    }
}

impl InsertRules<ofps::FutureSat0> for Until {
    type Absorb = TakeFirstTakeStretch;
    const PRED_RAISE: Emit = Emit::Added;
    fn admit_pred(run: &mut ofps::FutureSat0, new: &ofps::FutureSat0) {
        run.tp = min(run.tp, new.tp);
    }
    fn admit_succ(run: &mut ofps::FutureSat0, new: &ofps::FutureSat0, _out: &mut Vec<Range<usize>>) {
        run.tp = min(run.tp, new.tp);
    }
    fn lowered(run: &mut ofps::FutureSat0, new: &ofps::FutureSat0) {
        run.seq = new.seq;
    }
}

impl InsertRules<ofps::FutureSatA> for Until {
    type Absorb = TakeFirstTakeStretch;
    const PRED_RAISE: Emit = Emit::Added;
    fn admit_pred(run: &mut ofps::FutureSatA, new: &ofps::FutureSatA) {
        run.prev_tp = min(run.prev_tp, new.prev_tp);
        run.current_tp = max(run.current_tp, new.current_tp);
    }
    fn admit_succ(run: &mut ofps::FutureSatA, new: &ofps::FutureSatA, _out: &mut Vec<Range<usize>>) {
        run.prev_tp = min(run.prev_tp, new.prev_tp);
    }
    fn lowered(run: &mut ofps::FutureSatA, new: &ofps::FutureSatA) {
        run.seq = new.seq;
    }
}
