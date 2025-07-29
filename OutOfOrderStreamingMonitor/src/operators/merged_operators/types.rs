use std::ops::Range;
use crate::building_blocks::relational_state_cleaner::RelationalStateCleaner;
use crate::building_blocks::temporal_state_cleaner::TemporalStateCleaner;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::types::CleanUp;
use crate::types::TransmissionRange;

#[allow(unused)]
pub trait TemporalSatisfactionSequence {
    fn insert_beta_wrapper(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn insert_wrapper(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn set_max_tp_wrapper(self: &mut Self, max_tp: usize);
    fn clean_up_wrapper(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp;
    fn get_min_max_len_wrapper(self: &mut Self) -> (usize, usize, usize);
}

pub enum CleanUpMode {
    Past, Future
}
pub enum StateCleaner {
    RelationalCleaner(RelationalStateCleaner),
    TemporalCleaner(TemporalStateCleaner, CleanUpMode)
}

impl StateCleaner {
    pub fn get_mut_relational(&mut self) -> &mut RelationalStateCleaner {
        if let StateCleaner::RelationalCleaner(state) = self { state } else { panic!("Called on Temporal State Cleaner") }
    }

    pub fn get_mut_temporal(&mut self) -> &mut TemporalStateCleaner {
        if let StateCleaner::TemporalCleaner(state, _) = self { state } else { panic!("Called on Relational State Cleaner") }
    }
}



