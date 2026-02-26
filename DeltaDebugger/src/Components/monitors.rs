use crate::DataRepresentation::policy_representation::Policy;
use crate::DataRepresentation::result_formats::result_trace::ResultTrace;
use crate::DataRepresentation::signature_representation::Signature;
use crate::DataRepresentation::trace_representation::Trace;

pub trait Monitors {
    fn compute(&mut self, input_trace: Trace, policy: Policy, signature: Signature) -> ResultTrace;
}
