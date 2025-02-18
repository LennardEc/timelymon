use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::types::{TDataTime, TransmissionRange};

// compute beta frontier on the fly and for each alpha sats below frontier, check set member ship else stash

// up on beta advancement unpark alpha stash and attempt join

// beta is a subset of alpha
 // hence alphas query beta

pub struct AntiSatisfactionSequenceAlphaData {
    satisfactions: Vec<SatsIntervals>,
    stash: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub struct AntiSatisfactionSequenceBeta {
    satisfactions: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub trait AntiSatisfactionSequenceAlpha {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange>;
    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange>;
    fn contains_time_point(self: &mut Self, to_find: usize) -> bool;
    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool;
    fn has_stashed_data(self: &mut Self) -> bool;
}

impl AntiSatisfactionSequenceAlpha for AntiSatisfactionSequenceAlphaData {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange> {
        // check if range max is below beta frontier then add all
        // if beta_frontier inside split ranges and
        // else add all if below beta_frontier

        if let Some(TDataTime::TimePoint(tp)) = beta_frontier {

        } else {
            // all beta data received

        };

        // if ranges not empty then
        todo!()
    }

    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange> {
        todo!()
    }

    fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        todo!()
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool {
        todo!()
    }

    fn has_stashed_data(self: &mut Self) -> bool {
        !self.stash.is_empty()
    }
}



fn insert_into_alpha_satisfaction(sats: &mut Vec<SatsIntervals>, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    todo!()
}

fn insert_into_alpha_stashed(stash: &mut Vec<SatsIntervals>, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    todo!()
}

