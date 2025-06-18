use std::cmp::Ordering;
use std::fmt::{Formatter, self, Display};
use std::ops::Range;
use timely::order::TotalOrder;
use timely::{PartialOrder};
use timely::progress::{PathSummary, Timestamp};
use timely::progress::timestamp::Refines;
use crate::types::TDataTime::TimePoint;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::FlowControl::Controlled;
use crate::types::FlowControlSetting::Advanced;
use crate::types::Intervals::{Interval, Literal};
use serde::{Serialize, Deserialize};
use crate::Expr;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::types::TransmissionRange::{Multiple, Single};


#[derive(Clone, Debug, Hash, PartialOrd, Serialize, Deserialize)]
pub enum TransmissionRange {
    Single(usize), Multiple(usize,usize)
}

pub fn merge_and_sort_ranges(ranges: &mut Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    // Step 1: Sort the ranges by their start value
    ranges.sort_unstable_by(|a, b| a.start().cmp(&b.start()));

    // Step 2: Merge overlapping or bordering ranges
    let initial_capacity = (ranges.len() / 2).max(1);
    let mut merged_ranges : Vec<TransmissionRange> = Vec::with_capacity(initial_capacity);
    for range in ranges {
        if let Some(last) = merged_ranges.last_mut() {
            if range.start() <= last.end() + 1 {
                // Merge the ranges by updating the end value
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
            } else {
                // No overlap or adjacency, add the current range as a new entry
                merged_ranges.push(range.clone());
            }
        } else {
            // First range, just add it
            merged_ranges.push(range.clone());
        }
    }

    merged_ranges
}


impl TransmissionRange {
    // Getter for the start value
    pub fn start(&self) -> usize {
        match self {
            Single(start) | Multiple(start, _) => *start,
        }
    }

    // Getter for the end value
    pub fn end(&self) -> usize {
        match self {
            Single(end) | Multiple(_, end) => *end,
        }
    }

    // Setter to update the range
    pub fn set_range(&mut self, new_start: usize, new_end: usize) {
        *self = if new_start == new_end {
            Single(new_start)
        } else {
            Multiple(new_start, new_end)
        };
    }

    pub fn is_single(self) -> bool {
        if let Single(_) = self { true } else { false }
    }

    pub fn length(self) -> usize { (self.end() - self.start())+1 }
}

pub fn range_to_transmission_range(input: Range<usize>) -> Option<TransmissionRange> {
    if input.start >= input.end {
        None
    } else if input.start+1 == input.end {
        Some(Single(input.start))
    } else {
        Some(Multiple(input.start, input.end-1))
    }
}

pub fn transmission_range_to_intervals(v: &TransmissionRange) -> SatsIntervals {
    match v {
        Single(a) => SatsIntervals::Literal(*a),
        Multiple(a, b) => SatsIntervals::Interval(*a,*b)
    }
}

impl TransmissionRange {
    fn to_vec(self: Self) -> Vec<usize> {
        match self {
            Single(a) => {vec![a]}
            Multiple(a,b) => {(a..b+1).collect::<Vec<usize>>()}
        }
    }
}

pub fn flatten_transmission_ranges(vec: Vec<TransmissionRange>) -> Vec<usize> {
    vec.into_iter().flat_map(|t| t.to_vec() ).collect::<Vec<usize>>()
}

pub fn flatten_ranges(vec: Vec<Range<usize>>) -> Vec<usize> {
    vec.into_iter().flat_map(|t| t.collect::<Vec<usize>>() ).collect::<Vec<usize>>()
}

pub fn get_first_and_last(vec: &Vec<TransmissionRange>) -> (usize, usize) {
    if vec.len() == 1 {
        match vec.first().unwrap() {
            Single(a) => {(*a, *a)}
            Multiple(a,b) => {(*a, *b)}
        }
    } else {
        let first = match vec.first().unwrap() {
            Single(a) | Multiple(a, _) => {*a}
        };
        let last = match vec.last().unwrap() {
            Single(b) | Multiple(_, b) => {*b}
        };
        (first, last)
    }
}

pub fn get_last_elem(vec: &Vec<TransmissionRange>) -> usize {
    match vec.last().unwrap() { Single(b) | Multiple(_, b) => {*b} }
}

pub fn get_last(vec: Vec<TransmissionRange>) -> Vec<usize> {
    match vec.last().unwrap() { Single(b) | Multiple(_, b) => {vec![*b]} }
}

pub fn get_first(vec: Vec<TransmissionRange>) -> Vec<usize> {
    match vec.first().unwrap() { Single(b) | Multiple(b, _) => {vec![*b]} }
}

impl PartialEq for TransmissionRange {
    fn eq(&self, other: &Self) -> bool {
        match self {
            Single(a) => {
                match other {
                    Single(x) => a==x,
                    Multiple(_,_) => false
                }
            }
            Multiple(a,b) => {
                match other {
                    Single(_) => false,
                    Multiple(x,y) => x==a && y==b
                }
            }
        }
    }
}

impl IntoIterator for TransmissionRange {
    type Item = usize;
    type IntoIter = Box<dyn Iterator<Item = usize>>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Single(n) => Box::new(std::iter::once(n)),
            Multiple(l,r) => Box::new((l..r+1).into_iter()),
        }
    }
}

// Overall structure
// give overview over all satisfaction associated to a Valuation
//  => naturally works for join
//  => less unpacking for hashing/distribute
// Vec<(Valuation, Vec<Range<usize))>

// todo consider adding a usize value representing the number of time-points encapsulated in the range
// if the range is long enough consider truncation
pub type TransmissionType = Vec<(Valuation, Vec<TransmissionRange>)>;

#[derive(Clone, Debug, Ord, Hash, Serialize, Deserialize)]
pub enum TDataTime {
    TimePoint(usize), Top
}

#[derive(PartialEq, Clone)]
pub enum FlowControlSetting {
    Simple, Medium, Advanced
}

#[derive(PartialEq, Clone)]
pub enum FlowControl {
    Controlled, Uncontrolled
}

#[derive(PartialEq, Clone)]
pub enum OutputMode {
    PushToReceiver, PrintToStdOut, Supress, FileWrite,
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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeFlowValues {
    Timestamp(usize), EOS
}

pub type Valuation = Vec<Constant>;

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
    ops.set_flow_control(Controlled);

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
    flow_control: FlowControl,
    flow_control_batches: usize,
    advanced_flow_control: bool,
    min_max_depth: (usize, usize),
    past_flow_control_level: FlowControlSetting, // 0: no flow control; 1: time flow control; 2: data flow control; 3: both
    future_flow_control_level: FlowControlSetting // 0: no flow control; 1: data flow control; 2: time flow control; 3: both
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
            flow_control: Controlled,
            flow_control_batches: 1000,
            advanced_flow_control: true,
            min_max_depth: (1, 5),
            past_flow_control_level: Advanced,
            future_flow_control_level: Advanced,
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
            flow_control: self.flow_control.clone(),
            flow_control_batches: self.flow_control_batches,
            advanced_flow_control: self.advanced_flow_control,
            min_max_depth: self.min_max_depth.clone(),
            past_flow_control_level: self.past_flow_control_level.clone(),
            future_flow_control_level: self.future_flow_control_level.clone(),
        }
    }

    // Getters
    pub fn get_workers(&self) -> usize {
        self.workers
    }
    pub fn get_min_max_depth(&self) -> (usize, usize) {
        self.min_max_depth.clone()
    }
    pub fn get_past_flow_control_level(&self) -> FlowControlSetting { self.past_flow_control_level.clone() }
    pub fn get_future_flow_control_level(&self) -> FlowControlSetting { self.future_flow_control_level.clone() }
    pub fn get_advanced_flow_control(&self) -> bool {
        self.advanced_flow_control
    }
    pub fn get_flow_control_batches(&self) -> usize {
        self.flow_control_batches
    }
    pub fn get_flow_control(&self) -> FlowControl {
        self.flow_control.clone()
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
    pub fn set_min_max_depth(&mut self, min_max: (usize, usize)) { self.min_max_depth = min_max }
    pub fn set_past_flow_control_level(&mut self, level: FlowControlSetting) { self.past_flow_control_level = level; }
    pub fn set_future_flow_control_level(&mut self, level: FlowControlSetting) { self.future_flow_control_level = level; }
    pub fn set_advanced_flow_control(&mut self, advanced_flow_control: bool) { self.advanced_flow_control = advanced_flow_control; }
    pub fn set_flow_control_batches(&mut self, flow_control_batches: usize) { self.flow_control_batches = flow_control_batches; }
    pub fn set_flow_control(&mut self, flow: FlowControl) {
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
    pub fn set_output_file(&mut self, output_file: Option<String>) { self.output_file = output_file; }
}

pub enum Conjunction {
    JOIN, ANTIJOIN, UNION
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Temporal {
    ONCE, EVENTUALLY
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum Intervals {
    Literal(u64), Interval(u64, u64),
}

impl Display for Intervals {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}",
            match self {
                Literal(i) => i.to_string(),
                Interval(a, b) => format!("({}, {})", a.to_string(), b.to_string()).to_string(),
            }
        )
    }
}

#[derive(PartialEq)]
pub enum DistributeSide { LHS, RHS }

#[derive(PartialEq)]
pub enum DistributeOperator { Relational, Temporal }
#[derive(PartialEq)]
pub enum DistributeOperatorType {AntiJoin, Other}

pub fn extract_base_blue_prints(plan: Expr) -> Vec<Expr> {
    let mut res = Vec::new();
    extract_base(plan, &mut res);
    res
}

fn extract_base(plan: Expr, x: &mut Vec<Expr>) {
    match plan {
        Expr::Fact(_, _) => {
            x.push(plan)
        }

        Expr::SinceAgg(_,_,_,_,lhs,rhs,_) | Expr::UntilAgg(_,_,_,_,lhs,rhs,_) |
        Expr::TemporalConnective(_, _, lhs, rhs) |
        Expr::Join(lhs, rhs) | Expr::UnionJoin(lhs, rhs)
        | Expr::Antijoin(lhs, rhs) | Expr::Since(lhs, rhs, _) |
        Expr::Until(lhs, rhs, _) | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            extract_base(*lhs, x);
            extract_base(*rhs, x)
        }

        Expr::LetPast(name, args, alpha, beta) |
        Expr::LetSimple(name, args, alpha, beta) => {
            let mut tmp_res = Vec::new();
            extract_base(*alpha, x);
            extract_base(*beta,  &mut tmp_res);
            tmp_res.retain(|expr| {
                match expr.clone() {
                    Expr::Fact(n, vs) => {
                        !(n == name && vs.len() == args.len())
                    }
                    _ => { true }
                }});
            x.append(&mut tmp_res);
        }

        Expr::OnceAgg(_,_,_,_,lhs,_) | Expr::EventuallyAgg(_,_,_,_,lhs,_) |
        Expr::MultiTemporal(_, lhs) | Expr::Not(lhs) | Expr::Once(lhs, _)
        | Expr::Eventually(lhs, _) | Expr::Next(lhs, _) | Expr::Prev(lhs, _) => {
            extract_base(*lhs, x)
        }

        Expr::Project(_, lhs) | Expr::ExtendVar(_, _, lhs) | Expr::ExtendVal(_,_, lhs) |
        Expr::Filter(_, _, lhs, _) | Expr::NegFilter(_, _, lhs) => {
            extract_base(*lhs, x)
        }

        Expr::Aggregation(_,_,_,_,lhs) => extract_base(*lhs, x),

        Expr::FULL | Expr::EMPTY | Expr::VarEquals(_, _, _) |
        Expr::Error(_) | Expr::Equals(_, _, _)=> {}
    }
}

pub trait MultiTemporal {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize);
}