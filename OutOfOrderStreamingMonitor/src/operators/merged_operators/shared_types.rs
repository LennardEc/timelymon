use std::collections::HashMap;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::OverlapFreeSequencesFuture;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;

pub type RelevantRangeFunction = fn(usize, TimeInterval, &mut ObservationSequence, usize) -> Option<Range<usize>>;

#[derive(Clone, Copy)]
pub enum MergedTemporalOperator { Eventually, Next, Once, Prev }
pub enum MergedTemporalOperatorPast { Once, Prev }
pub enum MergedTemporalOperatorFuture { Eventually, Next }

pub enum TemporalWrapper {
    PastOperator(HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>>, TimeInterval, MergedTemporalOperatorPast, RelevantRangeFunction),
    FutureOperator(HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>>, TimeInterval, MergedTemporalOperatorFuture, RelevantRangeFunction)
}

