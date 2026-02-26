use ooomonitor::tools::paths::PATH_TO_TIMELYMON;
use crate::Components::monitors::Monitors;
use crate::DataRepresentation::formats::{CSV, MFOTL, OUTPUT, SIGNATURE};
use crate::DataRepresentation::policy_formats::policy_formats::PolicyFormats;
use crate::DataRepresentation::policy_representation::Policy;
use crate::DataRepresentation::result_formats::result_trace::{ResultFormats, ResultTrace};
use crate::DataRepresentation::signature_formats::signature_formats::SignatureFormats;
use crate::DataRepresentation::signature_representation::Signature;
use crate::DataRepresentation::trace_formats::trace_formats::TraceFormats;
use crate::DataRepresentation::trace_representation::Trace;

pub struct TimelyMon {
    workers: usize,
    output_mode: usize,
    trace_formats: Box<dyn TraceFormats>,
    policy_format: Box<dyn PolicyFormats>,
    signature_format: Box<dyn SignatureFormats>,
    result: Box<dyn ResultFormats>,
    data_file: String,
    policy_file: String,
    signature_file: String,
}

impl TimelyMon {
    pub fn new(workers: usize, data_file: String, output_mode: usize, policy_file: String, signature_file: String) -> Self {
        TimelyMon {
            workers, output_mode,
            trace_formats: Box::new(CSV {}),
            policy_format: Box::new(MFOTL {}),
            signature_format: Box::new(SIGNATURE {}),
            result: Box::new(OUTPUT {}),
            data_file, policy_file, signature_file
        }
    }
}

impl Monitors for TimelyMon {
    fn compute(&mut self, input_trace: Trace, policy: Policy, signature: Signature) -> ResultTrace {
        self.trace_formats.write(&self.data_file, &input_trace);
        self.policy_format.write(&self.policy_file, &policy);
        self.signature_format.write(&self.signature_file, &signature);

        let out = crate::ProcessHandling::process_handling::run(
            PATH_TO_TIMELYMON.to_string(),
            &[
                self.workers.to_string(), self.data_file.to_string(), "-m".to_string(), self.output_mode.to_string(),
                "-w".to_string(), format!("{}", self.workers), "--sig".to_string(), self.signature_file.to_string()
            ],
            "Failed to run TimelyMon".to_owned()
        );

        self.result.convert(out)
    }
}
