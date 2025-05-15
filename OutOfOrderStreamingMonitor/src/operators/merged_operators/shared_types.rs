use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::timeunits::TimeInterval;
use crate::types::MultiTemporal;

pub type RelevantRangeFunction = fn(usize, TimeInterval, &mut ObservationSequence, usize) -> Option<Range<usize>>;
pub type SequenceConstructor = fn(TimeInterval) -> Box<dyn MultiTemporal>;

#[derive(Clone)]
pub enum MergedTemporalOperator { Eventually, Next, Once, Prev }
#[derive(Clone)]
pub enum MergedTemporalOperatorPast { Once, Prev }
#[derive(Clone)]
pub enum MergedTemporalOperatorFuture { Eventually, Next }

