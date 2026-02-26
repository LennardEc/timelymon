use ooomonitor::tools::paths::PATH_TO_VERIMON;
use crate::Components::oracles::Oracles;
use crate::DataRepresentation::formats::{LOG, MFOTL, OUTPUT, SIGNATURE};
use crate::DataRepresentation::policy_formats::policy_formats::PolicyFormats;
use crate::DataRepresentation::policy_representation::Policy;
use crate::DataRepresentation::result_formats::result_trace::ResultFormats;
use crate::DataRepresentation::result_trace_representation::ResultTrace;
use crate::DataRepresentation::signature_formats::signature_formats::SignatureFormats;
use crate::DataRepresentation::signature_representation::Signature;
use crate::DataRepresentation::trace_formats::trace_formats::TraceFormats;
use crate::DataRepresentation::trace_representation::Trace;

pub struct VeriMon {
    trace_formats: Box<dyn TraceFormats>,
    policy_format: Box<dyn PolicyFormats>,
    signature_format: Box<dyn SignatureFormats>,
    result: Box<dyn ResultFormats>,
    data_file: String,
    policy_file: String,
    signature_file: String,
}

impl VeriMon {
    fn new(data_file: String, policy_file: String, signature_file: String) -> Self {
        VeriMon {
            trace_formats: Box::new(LOG {}),
            policy_format: Box::new(MFOTL {}),
            signature_format: Box::new(SIGNATURE {}),
            result: Box::new(OUTPUT {}),
            data_file, policy_file, signature_file
        }
    }
}

impl Oracles for VeriMon {
    fn compute(&mut self, input_trace: Trace, policy: Policy, signature: Signature) -> ResultTrace {
        self.trace_formats.write(&self.data_file, &input_trace);
        self.policy_format.write(&self.policy_file, &policy);
        self.signature_format.write(&self.signature_file, &signature);

        let out = crate::ProcessHandling::process_handling::run(
            PATH_TO_VERIMON.to_string(),
            &[
                "-log".to_string(), self.data_file.to_string(), "-formula".to_string(), self.policy_file.to_string(),
                "-sig".to_string(), self.signature_file.to_string(), "-verified".to_string()
            ],
            "Failed to run VeriMon".to_owned()
        );

        self.result.convert(out)
    }
}