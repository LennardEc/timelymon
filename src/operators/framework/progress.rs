//! What a temporal operator holds and publishes: its capabilities, minted at
//! arrivals where needed, flushed under, and downgraded last in an activation
//! to what it still owes.

use std::collections::BTreeMap;

use timely::dataflow::operators::{Capability, CapabilitySet, InputCapability};
use timely::progress::frontier::AntichainRef;

use super::family::Clocks;
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::progress_data_structures::tp_notifier::StampNotifier;
use crate::core::run::{Run, RunSet};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::release_cut_off;
use crate::operators::past_temporal::past_operators::PastHulls;
use crate::operators::relational::relational_operators::relational_owed;
use crate::progress::cycle::{published_floor, CycleInputs};
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, Port};
use crate::progress::output::{OutputStage, EMISSION_CHECKS};
use crate::progress::owed::{OwedSet, RuleFloor};
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::timeunits::TimeInterval;
use crate::types::{downgrade_owed_letpast, HeldCapabilityAdvance, TDataTime, TransmissionRange, TransmissionType};

pub(crate) trait Progress {
    /// A time message named the time points `lo..=hi`.
    fn on_time(&mut self, _lo: usize, _hi: usize) {}
    /// A data message arrived on `port`.
    fn on_message(&mut self, _port: Port, _message: &InputCapability<TDataTime>) {}
    /// After the flush and before the end of the stream: a held capability
    /// advances as far as the settled set (`view`, and each data port's
    /// `ports`) and the keys allow (`gap`, the family's `settled_gap` at a
    /// time point).
    fn advance(&mut self, _view: &TimedView, _ports: &[SettledView], _gap: impl FnMut(usize) -> Option<usize>) {}
    /// After the sink's own release: the bound up to which a held capability's
    /// operator releases now (`HeldRead::Released`), when it rose; `gap` as
    /// for `advance`.
    fn held_release(&mut self, _view: &TimedView, _gap: impl FnMut(usize) -> Option<usize>) -> Option<usize> {
        None
    }
    /// After the sink's own release, for an aggregation on the LETPAST cycle:
    /// the bound up to which the sink releases now, read off the inputs'
    /// frontiers and `pending`, the lowest time point the sink still holds a
    /// verdict at (`LetPastProgress`).
    fn cycle_release<'f>(
        &mut self,
        _time: AntichainRef<'f, TDataTime>,
        _data: &[AntichainRef<'f, TDataTime>],
        _pending: Option<usize>,
        _obs: &mut ObservationSequence,
    ) -> Option<usize> {
        None
    }
    /// The staged verdicts go out under the held capabilities.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>));
    /// Last in an activation: the capabilities go down to what is still owed.
    /// `view` is the inputs' settled set as the due visit read it; `pending`
    /// is the lowest time point the sink still holds a verdict at, `owed`
    /// the sink's owed set when it knows it as a set (`Sink::owed`, whose
    /// floor `pending` is), and `released` the stretches its release passed
    /// in this activation.
    #[allow(clippy::too_many_arguments)]
    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
        owed: Option<&SettledView>,
        released: Vec<Run>,
        obs: &mut ObservationSequence,
    );
    /// The capabilities held.
    fn held(&self) -> &CapabilitySet<TDataTime>;
    /// Whether any capability is held.
    fn holds(&self) -> bool {
        !self.held().is_empty()
    }
}

/// The past operators' progress: the owed hulls (`PastHulls`), with the
/// arrival mints of a port on the LETPAST cycle (`CycleInputs`).
pub(crate) struct HullsProgress {
    caps: CapabilitySet<TDataTime>,
    hulls: PastHulls,
    owed: OwedSet,
    cycle: CycleInputs,
    interval: TimeInterval,
    /// The ports whose arrivals can mint.
    mints: &'static [Port],
}

/// The capability a past operator over `interval` starts from: a window
/// starting at 1 or later never emits at time point 0, so it holds from
/// `open(1)`.
pub(crate) fn past_window_capability(capability: Capability<TDataTime>, interval: TimeInterval) -> Capability<TDataTime> {
    if interval.get_start() == 0 {
        capability
    } else {
        capability.delayed(&TDataTime::open(1))
    }
}

impl HullsProgress {
    /// Holds `capability` as the operator places it. `hulls` computes the
    /// owed set (`PastHulls`, or its form that also owes the time points
    /// without a timestamp).
    pub(crate) fn new(
        capability: Capability<TDataTime>,
        interval: TimeInterval,
        cycle: CycleInputs,
        mints: &'static [Port],
        hulls: PastHulls,
    ) -> Self {
        HullsProgress { caps: CapabilitySet::from_elem(capability), hulls, owed: OwedSet::default(), cycle, interval, mints }
    }
}

/// The progress of an operator whose sink knows where it may still emit
/// (`Sink::owed`): a sink that reads membership, off the LETPAST cycle, whose
/// owed set is the open tail from what it released, or an asked join, which
/// owes the time points where questions can still come or wait. It
/// downgrades to that set as a relational operator downgrades to what its
/// inputs still hold (`relational_owed`): its maximal stretches, the last one
/// open at its tail, and nothing once the set is empty.
pub(crate) struct TailProgress {
    caps: CapabilitySet<TDataTime>,
    owed: OwedSet,
    /// Each time point goes out as its own batch, stamped there.
    per_point: bool,
}

impl TailProgress {
    pub(crate) fn new(capability: Capability<TDataTime>) -> Self {
        TailProgress { caps: CapabilitySet::from_elem(capability), owed: OwedSet::default(), per_point: false }
    }

    /// For a consumer released by time-point notifications (an aggregation),
    /// which is notified at a time point without a timestamp only by a stamp
    /// at it: one batch per time point, stamped exactly there.
    pub(crate) fn per_point(capability: Capability<TDataTime>) -> Self {
        TailProgress { per_point: true, ..Self::new(capability) }
    }
}

impl Progress for TailProgress {
    fn flush(&self, stage: &mut OutputStage, mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        if !self.per_point {
            return stage.flush_partitioned(&self.caps, give);
        }
        let mut by_point: BTreeMap<usize, Vec<TransmissionType>> = BTreeMap::new();
        for (tuple, ranges) in stage.drain() {
            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                by_point.entry(tp).or_default().push((tuple.clone(), vec![TransmissionRange::Single(tp)]));
            }
        }
        for (tp, mut batch) in by_point {
            give(&self.caps.delayed(&TDataTime::TimePoint(tp)), &mut batch);
        }
    }

    fn publish<'f>(
        &mut self,
        _time: AntichainRef<'f, TDataTime>,
        _data: &[AntichainRef<'f, TDataTime>],
        _view: &TimedView,
        clocks: &Clocks,
        _pending: Option<usize>,
        owed: Option<&SettledView>,
        _released: Vec<Run>,
        _obs: &mut ObservationSequence,
    ) {
        let owed_set = owed.expect("the sink of a tail progress knows where it may still emit");
        relational_owed(owed_set, clocks.all.eos(), &RunSet::new(), std::iter::empty(), &mut self.owed);
        self.owed.downgrade(&mut self.caps);
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        &self.caps
    }
}

impl Progress for HullsProgress {
    /// An arrival on a port kept out of the owed set mints what it can cause
    /// for this activation's emissions (see `CycleInputs::mint`); the
    /// downgrade at the end of the activation drops the mint again.
    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
        if !self.mints.contains(&port) {
            return;
        }
        if let Some(cap) = self.cycle.mint(port, message) {
            self.caps.insert(cap);
        }
    }

    /// Partitioned emission: when the owed set claims several stretches, a
    /// batch spanning two of them has no single covering element, so each
    /// part mints from the element of its own stretch.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        stage.flush_partitioned(&self.caps, give);
    }

    /// Downgrade to the owed HULLS: the dilated claims of the inputs' live
    /// stretches plus the open tail, so gaps pass through the operator
    /// instead of collapsing at its tail. The tail leaves out a data port the
    /// owed set does not cover (`CycleInputs`): on the LETPAST cycle a tail
    /// waiting on the loop's own output deadlocks the loop, and that port's
    /// arrivals are covered by the mints.
    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        _view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
        _owed: Option<&SettledView>,
        _released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        self.hulls.owed(
            time,
            self.cycle.tail_ports(data),
            self.cycle.claim_ports(data),
            &clocks.time,
            obs,
            &self.interval,
            &mut self.owed,
        );
        // The hulls describe what pending input can still cause, not what
        // parked state will still emit: the lowest parked position stays
        // owed, by an open element where no claim covers it.
        self.owed.ensure_covers(pending);
        self.owed.downgrade(&mut self.caps);
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        &self.caps
    }
}

/// The progress of a future operator over a window without an end: a beta at
/// any later time point can still satisfy any earlier position, so the
/// operator cannot downgrade mid-stream. It holds its capability as it got
/// it, emits a flush under it at the flush's lowest time point
/// (`min_stamp_clamped`), and lets it go once every input is at the top.
pub(crate) struct HeldProgress {
    caps: CapabilitySet<TDataTime>,
    /// For an operator that advances its capability (`advancing`).
    advance: Option<HeldAdvance>,
}

/// Where a held capability reads the keys' gaps (`Progress::advance`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HeldRead {
    /// At the highest time point a delivered notification named, or the last
    /// one below the lowest live one when that lies lower, once per rise
    /// (UNTIL).
    Notified,
    /// At the last time point below the lowest live one, once the right
    /// input can deliver no more betas (NOT UNTIL: while it can, a beta still
    /// to come reaches back to the start of the trace).
    BetasDrained,
    /// At the highest time point the time messages named over the settled
    /// prefix (the UNTIL aggregation): a position is final once every key's
    /// alpha sequence has a gap above it, so the aggregate releases up to the
    /// lowest gap when it rises, and the capability advances to it after the
    /// flush (`Progress::held_release`).
    Released,
}

/// How far a held capability may advance: the keys' gaps read at a settled
/// time point (`HeldRead`) say how far nothing more can be emitted, and the
/// settled floor clamps the advance in every activation
/// (`HeldCapabilityAdvance`).
struct HeldAdvance {
    read: HeldRead,
    /// A notification at each time message's highest time point and at each
    /// data message's lowest, delivered once no input frontier holds it
    /// (`HeldRead::Notified`).
    notifier: StampNotifier,
    /// The highest time point a delivered notification named, and the last
    /// time point the keys' gaps were read at.
    notified: Option<usize>,
    gaps_read: Option<usize>,
    held: HeldCapabilityAdvance,
    /// `HeldRead::Released`: the time points the time messages named, the
    /// highest bound released, and the one this activation released.
    named: NotificatorWithMemory,
    released_until: Option<usize>,
    released_now: Option<usize>,
}

impl HeldProgress {
    /// Holds `capability` until every input is at the top.
    pub(crate) fn new(capability: Capability<TDataTime>) -> Self {
        HeldProgress { caps: CapabilitySet::from_elem(capability), advance: None }
    }

    /// Holds `capability` and advances it as the settled set and the keys'
    /// gaps, read by `read`, allow (`Progress::advance`).
    pub(crate) fn advancing(capability: Capability<TDataTime>, read: HeldRead) -> Self {
        let advance = HeldAdvance {
            read,
            notifier: StampNotifier::default(),
            notified: None,
            gaps_read: None,
            held: HeldCapabilityAdvance::default(),
            named: NotificatorWithMemory::init(),
            released_until: None,
            released_now: None,
        };
        HeldProgress { caps: CapabilitySet::from_elem(capability), advance: Some(advance) }
    }
}

impl Progress for HeldProgress {
    fn on_time(&mut self, lo: usize, hi: usize) {
        let Some(advance) = self.advance.as_mut() else {
            return;
        };
        match advance.read {
            HeldRead::Notified => advance.notifier.notify_at(&TDataTime::TimePoint(hi)),
            HeldRead::Released => advance.named.register_time_points(lo, hi),
            HeldRead::BetasDrained => {}
        }
    }

    /// `HeldRead::Released`: the lowest gap over the keys at the highest
    /// named time point of the settled prefix, when it rose past the last
    /// bound released (a later key can report a lower gap, so the bound never
    /// moves backwards).
    fn held_release(&mut self, view: &TimedView, mut gap: impl FnMut(usize) -> Option<usize>) -> Option<usize> {
        let advance = self.advance.as_mut().filter(|a| a.read == HeldRead::Released)?;
        let tp = advance.named.highest_tp(view.prefix(TopRule::Block))?;
        let bound = gap(tp)?;
        if advance.released_until.is_some_and(|prev| bound <= prev) {
            return None;
        }
        advance.released_until = Some(bound);
        advance.released_now = Some(bound);
        Some(bound)
    }

    fn on_message(&mut self, _port: Port, message: &InputCapability<TDataTime>) {
        let advance = self.advance.as_mut().filter(|a| a.read == HeldRead::Notified);
        if let (Some(advance), Some((lo, _))) = (advance, message.time().bounds()) {
            advance.notifier.notify_at(&TDataTime::TimePoint(lo));
        }
    }

    /// `HeldRead::Notified`: a notified time is not a prefix boundary, since a
    /// time point below it can still be live, and a gap read above a live time
    /// point is not final (a beta still to come there derives verdicts below
    /// it). So the gaps are read at the highest notified time point, or at the
    /// last time point below the lowest live one when that lies lower, once
    /// per activation in which that read point has risen: a notification read
    /// below its own time point is read again as the floor rises.
    ///
    /// `HeldRead::BetasDrained`: while the right input can still deliver a
    /// beta, every time point's verdict can still be derived; once it can
    /// deliver none, the gaps are read at the last time point below the
    /// lowest live one, in every activation.
    ///
    /// Every time point up to the read point is settled. A later key can
    /// report a lower gap, so the capability never moves backwards, and the
    /// advance is clamped to the settled floor in every activation.
    fn advance(&mut self, view: &TimedView, ports: &[SettledView], mut gap: impl FnMut(usize) -> Option<usize>) {
        let Some(HeldAdvance { read: rule, notifier, notified, gaps_read, held, released_now, .. }) = self.advance.as_mut()
        else {
            return;
        };
        if *rule == HeldRead::Released {
            // The release advances the capability to its bound, unclamped.
            if let (Some(bound), Some(cap)) = (released_now.take(), self.caps.iter().next().cloned()) {
                let mut cap = cap;
                crate::types::advance_held_tp(&mut cap, bound);
                self.caps = CapabilitySet::from_elem(cap);
            }
            return;
        }
        let settled = view.floor();
        let read = match rule {
            HeldRead::Notified => {
                notifier.for_each(view, |lo| *notified = (*notified).max(Some(lo)));
                let read = match (*notified, settled) {
                    (None, _) | (_, Some(0)) => None,
                    (Some(notified), Some(floor)) => Some(notified.min(floor - 1)),
                    (Some(notified), None) => Some(notified),
                };
                let risen = read.filter(|tp| gaps_read.is_none_or(|last| *tp > last));
                if risen.is_some() {
                    *gaps_read = risen;
                }
                risen
            }
            HeldRead::BetasDrained => {
                let betas_can_come = !ports[1].at_top();
                settled.and_then(|floor| floor.checked_sub(1)).filter(|_| !betas_can_come)
            }
            HeldRead::Released => unreachable!("returned above"),
        };
        if let Some(min_gap) = read.and_then(&mut gap) {
            held.notified(min_gap);
        }
        let mut cap = self.caps.iter().next().cloned();
        held.apply(cap.as_mut(), settled);
        if let Some(cap) = cap {
            self.caps = CapabilitySet::from_elem(cap);
        }
    }

    /// Min-stamped emission under the held capability; once it is gone,
    /// nothing goes out.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        match self.caps.iter().next() {
            Some(cap) => stage.flush_scalar(|lowest| crate::types::min_stamp_clamped(cap, lowest), give),
            None => stage.clear(),
        }
    }

    fn publish<'f>(
        &mut self,
        _time: AntichainRef<'f, TDataTime>,
        _data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        _clocks: &Clocks,
        _pending: Option<usize>,
        _owed: Option<&SettledView>,
        _released: Vec<Run>,
        _obs: &mut ObservationSequence,
    ) {
        if view.at_top() {
            self.caps = CapabilitySet::new();
        }
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        &self.caps
    }
}

/// A future operator's progress, by its window: the rule floor of a bounded
/// one, the held capability of one without an end.
pub(crate) enum FutureProgress {
    Floor(RuleFloorProgress),
    Held(HeldProgress),
}

impl Progress for FutureProgress {
    fn on_time(&mut self, lo: usize, hi: usize) {
        match self {
            FutureProgress::Floor(p) => p.on_time(lo, hi),
            FutureProgress::Held(p) => p.on_time(lo, hi),
        }
    }

    fn held_release(&mut self, view: &TimedView, gap: impl FnMut(usize) -> Option<usize>) -> Option<usize> {
        match self {
            FutureProgress::Floor(p) => p.held_release(view, gap),
            FutureProgress::Held(p) => p.held_release(view, gap),
        }
    }

    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
        match self {
            FutureProgress::Floor(p) => p.on_message(port, message),
            FutureProgress::Held(p) => p.on_message(port, message),
        }
    }

    fn advance(&mut self, view: &TimedView, ports: &[SettledView], gap: impl FnMut(usize) -> Option<usize>) {
        match self {
            FutureProgress::Floor(p) => p.advance(view, ports, gap),
            FutureProgress::Held(p) => p.advance(view, ports, gap),
        }
    }

    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        match self {
            FutureProgress::Floor(p) => p.flush(stage, give),
            FutureProgress::Held(p) => p.flush(stage, give),
        }
    }

    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
        owed: Option<&SettledView>,
        released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        match self {
            FutureProgress::Floor(p) => p.publish(time, data, view, clocks, pending, owed, released, obs),
            FutureProgress::Held(p) => p.publish(time, data, view, clocks, pending, owed, released, obs),
        }
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        match self {
            FutureProgress::Floor(p) => p.held(),
            FutureProgress::Held(p) => p.held(),
        }
    }
}

/// The future operators' progress: the rule floor (`RuleFloor`), which
/// releases what the safe cut-off entitles over the settled stretches and
/// owes the complement. No notification advances the capabilities: one
/// delivered while a time point below it was live moved the capability past
/// verdicts still to come.
pub(crate) struct RuleFloorProgress {
    caps: CapabilitySet<TDataTime>,
    floor: RuleFloor,
    interval: TimeInterval,
    eos: Eos,
    entitlement: Entitlement,
}

/// What the rule floor releases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Entitlement {
    /// What the safe cut-off entitles over the settled stretches: for an
    /// operator that emits what it computes in the same activation.
    CutOff,
    /// Exactly the stretches the sink's release passed (an aggregation that
    /// parks its verdicts): the floor passes a position only in the
    /// activation that emitted what was parked there.
    Released,
}

/// Which clock's end is the end of the stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Eos {
    /// The time points the time input named.
    Time,
    /// The time points the data records hold.
    Data,
}

impl RuleFloorProgress {
    pub(crate) fn new(capability: Capability<TDataTime>, interval: TimeInterval, eos: Eos, entitlement: Entitlement) -> Self {
        RuleFloorProgress {
            caps: CapabilitySet::from_elem(capability),
            floor: RuleFloor::default(),
            interval,
            eos,
            entitlement,
        }
    }
}

impl Progress for RuleFloorProgress {
    /// Partitioned emission from the owed set.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        stage.flush_partitioned(&self.caps, give);
    }

    /// The gap-plus-tail complement of the accumulated safe cut-off over the
    /// settled stretches, real eos from the clock `eos` names. With every input
    /// drained it is empty, and the capabilities go with it. For an operator
    /// that emits what it computes in the same activation, the entitlement
    /// never releases a position with anything left to emit.
    fn publish<'f>(
        &mut self,
        _time: AntichainRef<'f, TDataTime>,
        _data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
        _owed: Option<&SettledView>,
        released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        match self.entitlement {
            Entitlement::CutOff => {
                let b = self.interval.get_raw_end();
                let eos = match self.eos {
                    Eos::Time => clocks.time.eos(),
                    Eos::Data => clocks.data.eos(),
                };
                self.floor.absorb(view.cut(eos).settled_stretches(), |hi| release_cut_off(hi, b, obs));
            }
            Entitlement::Released => {
                for run in released {
                    self.floor.release(run);
                }
            }
        }
        let owed = self.floor.owed(view.drained());
        // Invariant probe on the published floor (env-gated): nothing the sink
        // holds may lie below it.
        if self.entitlement == Entitlement::CutOff && crate::core::diag::diag().park_probe {
            let floor = owed.guaranteed().iter().filter_map(|e| e.bounds()).map(|(lo, _)| lo).min();
            if let (Some(parked), Some(floor)) = (pending, floor) {
                if parked < floor {
                    eprintln!("[PARK-VIOLATION] parked_min={parked} < published_floor={floor} owed={:?}", owed.guaranteed());
                }
            }
        }
        owed.downgrade(&mut self.caps);
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        &self.caps
    }
}

/// The progress of an aggregation inside a LETPAST definition whose operand
/// reads the loop's feedback. A feedback input's frontier holds this
/// operator's own capability coming back, so it is no evidence that anything
/// is settled: an aggregate is final once emitted, and the sink releases
/// nothing of its own (`PendingWindow::Cycle`). The lowest parked position
/// goes out alone once the deadlock-safe inputs are drained and nothing still
/// to come on the cycle lies at a time point it reads
/// (`CycleInputs::release_gate`), under the single cover of the owed set. The
/// owed set is the islands each feedback arrival mints for its activation
/// (`CycleInputs::mint`) and an open tail over the deadlock-safe inputs that
/// freezes, never empties, once they drain, until every input ends
/// (`downgrade_owed_letpast`); it never passes the lowest parked position.
pub(crate) struct LetPastProgress {
    /// The operator's name, for the emission check.
    name: &'static str,
    caps: CapabilitySet<TDataTime>,
    cycle: CycleInputs,
    /// The time points the time messages named.
    named: NotificatorWithMemory,
    /// The lowest capability held at the start of an activation, before an
    /// arrival mints: what the last downgrade left (`published_floor`).
    published: Option<usize>,
    /// The deadlock-safe inputs' floor as the release read it (a floor above
    /// the time domain's ceiling counts as drained), for the downgrade.
    safe_floor: Option<usize>,
    /// The release read QUIESCENCE: the safe inputs drained and nothing but
    /// this operator's own capability still to come on the cycle
    /// (`CycleInputs::loop_busy`).
    quiescent: bool,
}

impl LetPastProgress {
    /// Holds `capability` as the operator places it. `cycle` has a port on
    /// the cycle: the constructor builds a LETPAST aggregation only then.
    pub(crate) fn new(name: &'static str, capability: Capability<TDataTime>, cycle: CycleInputs) -> Self {
        assert!(!cycle.feedback_inputs().is_empty(), "{name}: no input reads the LETPAST feedback");
        let caps = CapabilitySet::from_elem(capability);
        let published = published_floor(&caps);
        LetPastProgress { name, caps, cycle, named: NotificatorWithMemory::init(), published, safe_floor: None, quiescent: false }
    }
}

impl Progress for LetPastProgress {
    /// The end-of-stream release needs the highest time point named: an
    /// unnamed one releases up to 0 only.
    fn on_time(&mut self, lo: usize, hi: usize) {
        self.named.register_time_points(lo, hi);
    }

    /// An arrival on a feedback port mints what it can cause for this
    /// activation's emissions; the downgrade drops the mint again. A mint kept
    /// beyond its activation would hold the loop's floor, which holds the
    /// release floor, which is the only thing that would retire it.
    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
        if let Some(cap) = self.cycle.mint(port, message) {
            self.caps.insert(cap);
        }
    }

    /// The gate releases the lowest parked position alone, up to the highest
    /// time point named at or below it: before every round that contributes
    /// to it has landed, a release would publish a partly converged
    /// aggregate.
    fn cycle_release<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        pending: Option<usize>,
        obs: &mut ObservationSequence,
    ) -> Option<usize> {
        let ceiling = time_domain_ceiling(time.clone(), || obs.highest_resolved_tp());
        self.cycle.reread(Frontiers { time, data }, self.published);
        self.safe_floor = self.cycle.safe().floor().filter(|v| ceiling.map_or(true, |c| *v <= c));
        self.quiescent = self.safe_floor.is_none() && !self.cycle.loop_busy();
        self.named.highest_tp(self.cycle.release_gate(self.safe_floor.is_none(), pending))
    }

    /// Emission from the owed set: the open capability a feedback arrival
    /// mints covers every time point the arrival can cause, so a re-surfaced
    /// round's batch goes out under it unclamped; otherwise the single cover
    /// clamps to the tail in release builds (the terminal-emission waiver),
    /// and debug and checks builds refuse the clamp, as they refuse a drop
    /// for want of any capability.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        if !stage.flush_single_cover(&self.caps, give) {
            assert!(!EMISSION_CHECKS, "{}: emission from an empty owed set", self.name);
        }
    }

    /// The tail goes to the lower of the safe inputs' floor and the lowest
    /// parked position, MINIMUM, not `or`: release on the cycle waits for the
    /// safe inputs to drain, so while they are live almost everything is
    /// unreleased, and a tail at the safe floor alone walked past positions
    /// not yet released. The single cover then found no element covering the
    /// emission and clamped it, relabelling a tp-2 verdict as tp 23; on the
    /// cycle the consumers are not terminal, and the relabelled batch reached
    /// a PREVIOUS with a `By(1)` summary, which derived a time below its own
    /// capability and aborted the worker inside timely. The set empties once
    /// every input is at the top, or once the operator is quiescent with
    /// nothing parked (the flush has emptied the stage).
    fn publish<'f>(
        &mut self,
        _time: AntichainRef<'f, TDataTime>,
        _data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        _clocks: &Clocks,
        pending: Option<usize>,
        _owed: Option<&SettledView>,
        _released: Vec<Run>,
        _obs: &mut ObservationSequence,
    ) {
        let tail = self.safe_floor.into_iter().chain(pending).min();
        downgrade_owed_letpast(&mut self.caps, tail, view.at_top() || (self.quiescent && pending.is_none()));
        self.published = published_floor(&self.caps);
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        &self.caps
    }
}

/// A past aggregation's progress, by its place: the owed hulls off the
/// LETPAST cycle, the LETPAST progress on it.
pub(crate) enum PastAggregationProgress {
    Hulls(HullsProgress),
    LetPast(LetPastProgress),
}

impl Progress for PastAggregationProgress {
    fn on_time(&mut self, lo: usize, hi: usize) {
        match self {
            PastAggregationProgress::Hulls(p) => p.on_time(lo, hi),
            PastAggregationProgress::LetPast(p) => p.on_time(lo, hi),
        }
    }

    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
        match self {
            PastAggregationProgress::Hulls(p) => p.on_message(port, message),
            PastAggregationProgress::LetPast(p) => p.on_message(port, message),
        }
    }

    fn cycle_release<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        pending: Option<usize>,
        obs: &mut ObservationSequence,
    ) -> Option<usize> {
        match self {
            PastAggregationProgress::Hulls(p) => p.cycle_release(time, data, pending, obs),
            PastAggregationProgress::LetPast(p) => p.cycle_release(time, data, pending, obs),
        }
    }

    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>)) {
        match self {
            PastAggregationProgress::Hulls(p) => p.flush(stage, give),
            PastAggregationProgress::LetPast(p) => p.flush(stage, give),
        }
    }

    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
        owed: Option<&SettledView>,
        released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        match self {
            PastAggregationProgress::Hulls(p) => p.publish(time, data, view, clocks, pending, owed, released, obs),
            PastAggregationProgress::LetPast(p) => p.publish(time, data, view, clocks, pending, owed, released, obs),
        }
    }

    fn held(&self) -> &CapabilitySet<TDataTime> {
        match self {
            PastAggregationProgress::Hulls(p) => p.held(),
            PastAggregationProgress::LetPast(p) => p.held(),
        }
    }
}
