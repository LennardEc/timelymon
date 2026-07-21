use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::TruncationFunction;
use crate::operators::merged_operators::types::{
    TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence,
};
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;

pub type RelevantRangeFunction =
    fn(usize, TimeInterval, &mut ObservationSequence, usize) -> Option<Range<usize>>;
pub type SequenceConstructor = fn(TimeInterval) -> Box<dyn MultiTemporal>;
pub type SequenceConstructorConnective = fn(TimeInterval) -> Box<dyn TemporalSatisfactionSequence>;
pub type OperatorPipe = (
    HashMap<Valuation, Box<dyn MultiTemporal>>,
    TimeInterval,
    SequenceConstructor,
    RelevantRangeFunction,
    TruncationFunction,
);

pub type AlphaSequenceConstructor = fn(TimeInterval) -> Box<dyn TemporalAntiJoinAlpha>;
pub type BetaSequenceConstructor = fn(TimeInterval) -> Box<dyn TemporalAntiJoinBeta>;

pub type OperatorPipeline = Vec<OperatorPipe>;

#[derive(Clone, Debug, PartialEq, Eq, Ord, PartialOrd, Hash)]
pub enum MergedTemporalOperator {
    Eventually,
    Next,
    Once,
    Prev,
}
#[derive(Clone)]
#[allow(unused)]
pub enum MergedTemporalOperatorPast {
    Once,
    Prev,
}
#[derive(Clone)]
#[allow(unused)]
pub enum MergedTemporalOperatorFuture {
    Eventually,
    Next,
}
