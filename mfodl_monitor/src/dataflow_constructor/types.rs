use std::fmt::{Formatter, self};
use parser::formula_syntax_tree::Constant;

#[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FlowValues {
    Data(bool, Vec<Constant>),
    // meta data is bool, bool; first indicates if it is a timestamp (true) or end of stream (false),
    // second bool is either true for True stream or false for False false stream
    MetaData(bool, bool),
    // Output(ts, data)
}

#[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TimeFlowValues {
    Timestamp(usize),
    EOS
}

pub type Record = FlowValues;

pub struct Profiling {
    pub(crate) op_name: String,
    pub(crate) worker_id: u64,
    pub(crate) aggregated_time: u128,
    pub(crate) received_events: u64,
}

impl fmt::Display for Profiling {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", format!("\nOperation {} at worker {}: \naggregated time in micros {} \nreceived events {}\n", self.op_name.to_string(), self.worker_id.to_string(), self.aggregated_time.to_string(), self.received_events.to_string()).to_string())
    }
}
