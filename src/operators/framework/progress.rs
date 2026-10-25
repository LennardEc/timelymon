//! What a temporal operator holds and publishes: its capabilities, minted at
//! arrivals where needed, flushed under, and downgraded last in an activation
//! to what it still owes.

use timely::dataflow::operators::{Capability, CapabilitySet, InputCapability};
use timely::progress::frontier::AntichainRef;

use super::family::Clocks;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::release_cut_off;
use crate::operators::past_temporal::past_operators::PastHulls;
use crate::progress::cycle::CycleInputs;
use crate::progress::frontiers::Port;
use crate::progress::output::OutputStage;
use crate::progress::owed::{OwedSet, RuleFloor};
use crate::progress::settled::TimedView;
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionType};

pub(crate) trait Progress {
    /// A data message arrived on `port`.
    fn on_message(&mut self, _port: Port, _message: &InputCapability<TDataTime>) {}
    /// The staged verdicts go out under the held capabilities.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>));
    /// Last in an activation: the capabilities go down to what is still owed.
    /// `view` is the inputs' settled set as the due visit read it; `pending`
    /// is the lowest time point the sink still holds a verdict at, and
    /// `released` the stretches its release passed in this activation.
    #[allow(clippy::too_many_arguments)]
    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        view: &TimedView,
        clocks: &Clocks,
        pending: Option<usize>,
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
        _clocks: &Clocks,
        pending: Option<usize>,
        _released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        self.hulls.owed(
            time,
            self.cycle.tail_ports(data),
            self.cycle.claim_ports(data),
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
}

impl HeldProgress {
    pub(crate) fn new(capability: Capability<TDataTime>) -> Self {
        HeldProgress { caps: CapabilitySet::from_elem(capability) }
    }
}

impl Progress for HeldProgress {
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
    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
        match self {
            FutureProgress::Floor(p) => p.on_message(port, message),
            FutureProgress::Held(p) => p.on_message(port, message),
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
        released: Vec<Run>,
        obs: &mut ObservationSequence,
    ) {
        match self {
            FutureProgress::Floor(p) => p.publish(time, data, view, clocks, pending, released, obs),
            FutureProgress::Held(p) => p.publish(time, data, view, clocks, pending, released, obs),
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
