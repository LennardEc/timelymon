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
    fn update_time(self: &mut Self, _obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<TransmissionRange> { vec![] }

    fn insert_into(self: &mut Self, ranges: Vec<TransmissionRange>, _obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
        self.insert(ranges)
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> { self.join(ranges) }

    fn setting_max_tp(self: &mut Self, _max_tp: usize) {}

    fn cleaning_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up_to(frontier_tp, state_cleaner.get_mut_relational())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) { self.min_max_len() }
}