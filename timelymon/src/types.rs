use std::cmp::Ordering;
use std::fmt::{Formatter, self, Display};
use timely::order::TotalOrder;
use timely::PartialOrder;
use timely::progress::{PathSummary, Timestamp};
use timely::progress::timestamp::Refines;
use types::TDataTime::TimePoint;
use parser::formula_syntax_tree::Constant;

#[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FlowValues {
    Data(bool, Vec<Constant>),
    // meta data is bool, bool; first indicates if it is a timestamp (true) or end of stream (false),
    // second bool is either true for True stream or false for False false stream
    MetaData(bool, bool),
    // Indication that a batch was processed, with the emission worker index: true for data, false for time
    Tracer(usize, bool),
}

#[derive(Abomonation, Clone, Debug, Ord, Hash)]
pub enum TDataTime {
    TimePoint(usize),
    Top
}

impl Display for TDataTime {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TimePoint(x) => write!(f, "{}", format!("{:?}", x)),
            TDataTime::Top => write!(f, "{}", format!("TDataTime Top"))
        }
    }
}

impl PartialOrd<TDataTime> for TDataTime {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let (is_val_lhs, val_lhs) = if let TimePoint(x) = self {
            (true, x)
        } else {
            (false, &0usize)
        };

        let (is_val_rhs, val_rhs) = if let TimePoint(x) = other {
            (true, x)
        } else {
            (false, &0usize)
        };

        if is_val_lhs && is_val_rhs {
            if val_lhs > val_rhs {
                Some(Ordering::Greater)
            } else if val_lhs < val_rhs {
                Some(Ordering::Less)
            } else {
                Some(Ordering::Equal)
            }
        } else if !is_val_lhs && is_val_rhs {
            Some(Ordering::Greater)
        } else if is_val_lhs && !is_val_rhs {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl PartialEq<TDataTime> for TDataTime {
    fn eq(&self, other: &Self) -> bool {
        if let TimePoint(x) = other {
            match self {
                TimePoint(y) => x==y,
                TDataTime::Top => false
            }
        } else {
            match self {
                TimePoint(_) => false,
                TDataTime::Top => true
            }
        }
    }
}

impl TotalOrder for TDataTime {}

impl Eq for TDataTime {}

impl PartialOrder for TDataTime {
    fn less_equal(&self, other: &Self) -> bool {
        if let TimePoint(x) = self {
            match other {
                TimePoint(y) => x <= y,
                TDataTime::Top => true
            }
        } else {
            match other {
                TimePoint(_) => false,
                TDataTime::Top => true
            }
        }
    }
}

impl Default for TDataTime {
    fn default() -> Self { TimePoint(0) }
}

impl PathSummary<TDataTime> for TDataTime {
    fn results_in(&self, src: &TDataTime) -> Option<TDataTime> {
        let (is_val_lhs, val_lhs) = if let TimePoint(x) = self {
            (true, x)
        } else {
            (false, &0usize)
        };

        let (is_val_rhs, val_rhs) = if let TimePoint(x) = src {
            (true, x)
        } else {
            (false, &0usize)
        };

        if is_val_lhs && is_val_rhs {
            if let Some(x) = val_lhs.checked_add(*val_rhs) {
                Some(TimePoint(x))
            } else {
                None
            }
        } else {
            Some(TDataTime::Top)
        }
    }

    fn followed_by(&self, other: &Self) -> Option<Self> {
        let (is_val_lhs, val_lhs) = if let TimePoint(x) = self {
            (true, x)
        } else {
            (false, &0usize)
        };

        let (is_val_rhs, val_rhs) = if let TimePoint(x) = other {
            (true, x)
        } else {
            (false, &0usize)
        };

        if is_val_lhs && is_val_rhs {
            if let Some(x) = val_lhs.checked_add(*val_rhs) {
                Some(TimePoint(x))
            } else {
                None
            }
        } else {
            Some(TDataTime::Top)
        }
    }
}

impl Timestamp for TDataTime {
    type Summary = TDataTime;

    fn minimum() -> Self {
        TimePoint(0)
    }
}

impl Refines<()> for TDataTime {
    fn to_inner(_: ()) -> Self {
        TimePoint(0)
    }

    fn to_outer(self) -> () { () }

    fn summarize(_: <Self as Timestamp>::Summary) -> <() as Timestamp>::Summary {
        ()
    }
}

#[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeFlowValues {
    Timestamp(usize),
    EOS
}

pub type Record = Vec<Constant>;

pub struct Profiling {
    pub(crate) op_name: String,
    pub(crate) worker_id: u64,
    pub(crate) aggregated_time: u128,
    pub(crate) received_events: u64,
}

impl Display for Profiling {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", format!("\nOperation {} at worker {}: \naggregated time in micros {} \nreceived events {}\n", self.op_name.to_string(), self.worker_id.to_string(), self.aggregated_time.to_string(), self.received_events.to_string()).to_string())
    }
}

pub fn default_options() -> OperatorOptions {
    let mut ops = OperatorOptions::new();
    ops.set_output_mode(0);
    ops.set_deduplication(false);
    ops.set_flow_control(false);

    ops.set_flow_control_batches(50);
    ops
}

pub struct OperatorOptions {
    workers: usize,
    deduplication: bool,
    step: usize,
    output_mode: usize,
    output_file: Option<String>,
    output_batch: usize,
    flow_control: bool,
    flow_control_batches: usize,
    advanced_flow_control: bool,
    past_flow_control_level: usize, // 0: no flow control; 1: time flow control; 2: data flow control; 3: both
    future_flow_control_level: usize // 0: no flow control; 1: data flow control; 2: time flow control; 3: both
}

impl OperatorOptions {
    // Empty constructor
    pub fn new() -> Self {
        Self {
            workers: 1,
            deduplication: false,
            step: 1000,
            output_mode: 1,
            output_file: None,
            output_batch: 1000,
            flow_control: false,
            flow_control_batches: 1000,
            advanced_flow_control: true,
            past_flow_control_level: 0,
            future_flow_control_level: 0,
        }
    }

    pub fn clone(&self) -> OperatorOptions {
        Self {
            workers: self.workers,
            deduplication: self.deduplication,
            step: self.step,
            output_mode: self.output_mode,
            output_file: self.output_file.clone(),
            output_batch: self.output_batch,
            flow_control: self.flow_control,
            flow_control_batches: self.flow_control_batches,
            advanced_flow_control: self.advanced_flow_control,
            past_flow_control_level: self.past_flow_control_level,
            future_flow_control_level: self.future_flow_control_level,
        }
    }

    // Getters
    pub fn get_workers(&self) -> usize {
        self.workers
    }

    pub fn get_past_flow_control_level(&self) -> usize {
        self.past_flow_control_level
    }

    pub fn get_future_flow_control_level(&self) -> usize {
        self.future_flow_control_level
    }

    pub fn get_advanced_flow_control(&self) -> bool {
        self.advanced_flow_control
    }

    pub fn get_flow_control_batches(&self) -> usize {
        self.flow_control_batches
    }

    pub fn get_flow_control(&self) -> bool {
        self.flow_control
    }

    pub fn get_output_batch(&self) -> usize {
        self.output_batch
    }

    pub fn get_deduplication(&self) -> bool {
        self.deduplication
    }

    pub fn get_step(&self) -> usize {
        self.step
    }

    pub fn get_output_mode(&self) -> usize {
        self.output_mode
    }

    pub fn get_output_file(&self) -> Option<String> {
        self.output_file.clone()
    }

    // Setters
    pub fn set_workers(&mut self, workers: usize) {
        self.workers = workers;
    }

    pub fn set_past_flow_control_level(&mut self, level: usize) {
        self.past_flow_control_level = level;
    }

    pub fn set_future_flow_control_level(&mut self, level: usize) {
        self.future_flow_control_level = level;
    }

    pub fn set_advanced_flow_control(&mut self, advanced_flow_control: bool) {
        self.advanced_flow_control = advanced_flow_control;
    }

    pub fn set_flow_control_batches(&mut self, flow_control_batches: usize) { self.flow_control_batches = flow_control_batches; }

    pub fn set_flow_control(&mut self, flow: bool) {
        self.flow_control = flow;
    }

    pub fn set_output_batch(&mut self, output_batch: usize) {
        self.output_batch = output_batch;
    }

    pub fn set_deduplication(&mut self, deduplication: bool) {
        self.deduplication = deduplication;
    }

    pub fn set_step(&mut self, step: usize) {
        self.step = step;
    }

    pub fn set_output_mode(&mut self, output_mode: usize) {
        self.output_mode = output_mode;
    }

    pub fn set_output_file(&mut self, output_file: Option<String>) {
        self.output_file = output_file;
    }
}

pub enum Conjunction {
    JOIN,
    ANTIJOIN,
    UNION
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Temporal {
    ONCE,
    EVENTUALLY
}

#[derive(Hash, Eq, Clone, Debug)]
pub struct Sat0 {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl Sat0 {
    pub fn new(tup: (usize, usize, usize, bool)) -> Sat0 {
        Sat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for Sat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for Sat0 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for Sat0 {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}


#[derive(Hash, Eq, Clone, Debug)]
pub struct SatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl SatA {
    pub fn new(tup: (usize, usize, usize, bool)) -> SatA {
        SatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }

    pub fn init(tup: (usize, usize, usize, usize, bool)) -> SatA {
        SatA {
            lowest_tp: tup.0,
            highest_tp: tup.1,
            lowest: tup.2,
            highest: tup.3,
            init: tup.4,
        }
    }
}

impl PartialEq<Self> for SatA {
    fn eq(&self, other: &Self) -> bool {
        &self.highest_tp == &other.highest_tp && &self.lowest_tp == &other.lowest_tp
    }
}

impl PartialOrd<Self> for SatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for SatA {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}