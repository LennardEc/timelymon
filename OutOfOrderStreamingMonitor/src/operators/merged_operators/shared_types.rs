use std::collections::HashMap;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, Valuation};

pub type RelevantRangeFunction = fn(usize, TimeInterval, &mut ObservationSequence, usize) -> Option<Range<usize>>;
pub type SequenceConstructor = fn(TimeInterval) -> Box<dyn MultiTemporal>;
pub type OperatorPipeline = Vec<(HashMap<Valuation, Box<dyn MultiTemporal>>, TimeInterval, SequenceConstructor, RelevantRangeFunction)>;

#[derive(Clone)]
pub enum MergedTemporalOperator { Eventually, Next, Once, Prev }
#[derive(Clone)]
pub enum MergedTemporalOperatorPast { Once, Prev }
#[derive(Clone)]
pub enum MergedTemporalOperatorFuture { Eventually, Next }

