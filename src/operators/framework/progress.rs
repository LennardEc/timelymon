//! What a temporal operator holds and publishes: its capabilities, minted at
//! arrivals where needed, flushed under, and downgraded last in an activation
//! to what it still owes.

use timely::dataflow::operators::{Capability, CapabilitySet, InputCapability};
use timely::progress::frontier::AntichainRef;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::past_temporal::past_operators::PastHulls;
use crate::progress::cycle::CycleInputs;
use crate::progress::frontiers::Port;
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionType};

pub(crate) trait Progress {
    /// A data message arrived on `port`.
    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>);
    /// The staged verdicts go out under the held capabilities.
    fn flush(&self, stage: &mut OutputStage, give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>));
    /// Last in an activation: the capabilities go down to what is still owed.
    fn publish<'f>(
        &mut self,
        time: AntichainRef<'f, TDataTime>,
        data: &[AntichainRef<'f, TDataTime>],
        obs: &mut ObservationSequence,
    );
}

/// The past operators' progress: the owed hulls (`PastHulls`), with the
/// arrival mints of a port on the LETPAST cycle (`CycleInputs`).
pub(crate) struct HullsProgress {
    caps: CapabilitySet<TDataTime>,
    hulls: PastHulls,
    owed: OwedSet,
    cycle: CycleInputs,
    interval: TimeInterval,
}

impl HullsProgress {
    /// A window starting at 1 or later never emits at time point 0, so it
    /// holds from `open(1)`.
    pub(crate) fn new(capability: Capability<TDataTime>, interval: TimeInterval, cycle: CycleInputs) -> Self {
        let caps = CapabilitySet::from_elem(if interval.get_start() == 0 {
            capability
        } else {
            capability.delayed(&TDataTime::open(1))
        });
        HullsProgress { caps, hulls: PastHulls::default(), owed: OwedSet::default(), cycle, interval }
    }
}

impl Progress for HullsProgress {
    /// An arrival on a port kept out of the owed set mints what it can cause
    /// for this activation's emissions (see `CycleInputs::mint`); the
    /// downgrade at the end of the activation drops the mint again.
    fn on_message(&mut self, port: Port, message: &InputCapability<TDataTime>) {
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
        self.owed.downgrade(&mut self.caps);
    }
}
