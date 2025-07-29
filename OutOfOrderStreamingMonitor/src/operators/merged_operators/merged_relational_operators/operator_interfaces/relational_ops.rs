use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{SatisfactionSequence, SatisfactionSequenceData};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::types::{StateCleaner, TemporalSatisfactionSequence};
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange;

pub fn init_base_merged_connectives(_interval: TimeInterval) -> Box<dyn TemporalSatisfactionSequence> {
    Box::new(SatisfactionSequenceData { satisfactions: vec![], min: 0, max: 0, })
}

impl TemporalSatisfactionSequence for SatisfactionSequenceData {
    fn insert_beta_wrapper(self: &mut Self, _tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> { vec![] }

    fn update_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> { vec![] }

    fn insert_wrapper(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> { self.insert(ranges) }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> { self.join(ranges) }

    fn set_max_tp_wrapper(self: &mut Self, _max_tp: usize) {}

    fn clean_up_wrapper(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up_to(frontier_tp, state_cleaner.get_mut_relational())
    }

    fn get_min_max_len_wrapper(self: &mut Self) -> (usize, usize, usize) { self.get_min_max_len() }
}