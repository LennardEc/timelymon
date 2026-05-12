use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_sats_alpha, init_anti_sats_beta, AntiSatisfactionSequenceAlpha,
    AntiSatisfactionSequenceAlphaData, AntiSatisfactionSequenceBeta,
    AntiSatisfactionSequenceBetaData,
};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{
    SatisfactionSequence, SatisfactionSequenceData,
};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::types::{
    StateCleaner, TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence,
};
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange;
use std::ops::Range;

pub fn init_base_merged_connectives(
    _interval: TimeInterval,
) -> Box<dyn TemporalSatisfactionSequence> {
    Box::new(SatisfactionSequenceData {
        satisfactions: vec![],
        min: 0,
        max: 0,
    })
}

impl TemporalSatisfactionSequence for SatisfactionSequenceData {
    fn update_time(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        vec![]
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        self.insert(ranges)
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        self.join(ranges)
    }

    fn setting_max_tp(self: &mut Self, _max_tp: usize) {}

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up_to(frontier_tp, state_cleaner.get_mut_relational())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

pub fn init_anti_alpha_base_merged_connectives(
    _interval: TimeInterval,
) -> Box<dyn TemporalAntiJoinAlpha> {
    Box::new(init_anti_sats_alpha())
}

impl TemporalAntiJoinAlpha for AntiSatisfactionSequenceAlphaData {
    fn update_time_lhs(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
        _beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        vec![]
    }

    fn insert_into_lhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        _obs_seq: &mut ObservationSequence,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.insert_alpha(ranges, beta_frontier)
    }

    fn setting_max_tp(self: &mut Self, _max_tp: usize) {}

    fn unpark_stashed_lhs(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.unpark_stashed_alphas(beta_frontier)
    }

    fn clean_up_to_lhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        _obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up_to(inclusive_cut_off, state.get_mut_relational())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

pub fn init_anti_beta_base_merged_connectives(
    _interval: TimeInterval,
) -> Box<dyn TemporalAntiJoinBeta> {
    Box::new(init_anti_sats_beta())
}

impl TemporalAntiJoinBeta for AntiSatisfactionSequenceBetaData {
    fn update_time_rhs(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        vec![]
    }

    fn insert_beta_rhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        self.insert_beta(ranges);
        vec![]
    }

    fn setting_max_tp(self: &mut Self, _max_tp: usize) {}

    fn anti_join_wrapper(
        self: &mut Self,
        alphas: Vec<TransmissionRange>,
    ) -> Vec<TransmissionRange> {
        self.anti_join(alphas)
    }

    fn clean_up_to_rhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        _obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up_to(inclusive_cut_off, state.get_mut_relational())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}
