use crate::Components::monitors::Monitors;
use crate::Components::oracles::Oracles;
use crate::DataRepresentation::signature_representation::Signature;
use crate::DataRepresentation::trace_representation::Trace;

pub struct Driver {
    oracle: Box<dyn Oracles>,
    monitor: Vec<Box<dyn Monitors>>,
    input_trace: Trace,
    input_signature: Signature
}

impl Driver {
    // todo start to connect tools
}