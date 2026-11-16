use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::progress::settled::{SettledView, TopRule};
use crate::timeunits::TimeInterval;
use crate::types::{TDataTime, TransmissionRange};
use std::ops::Range;

#[allow(unused)]
pub trait TemporalSatisfactionSequence {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange>;
    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange>;
    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn setting_max_tp(self: &mut Self, max_tp: usize);
    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp;
    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize);
}

pub enum CleanUpMode {
    Past,
    Future,
}
pub enum StateCleaner {
    RelationalCleaner(RelationalStateCleaner),
    TemporalCleaner(TemporalStateCleanerSpecial, CleanUpMode),
}

impl StateCleaner {
    pub fn get_mut_relational(&mut self) -> &mut RelationalStateCleaner {
        if let StateCleaner::RelationalCleaner(state) = self {
            state
        } else {
            panic!("Called on Temporal State Cleaner")
        }
    }

    pub fn get_mut_temporal(&mut self) -> &mut TemporalStateCleanerSpecial {
        if let StateCleaner::TemporalCleaner(state, _) = self {
            state
        } else {
            panic!("Called on Relational State Cleaner")
        }
    }

    pub fn register_time(&mut self, tp: TDataTime) {
        match self {
            StateCleaner::RelationalCleaner(x) => x.register_time(tp),
            StateCleaner::TemporalCleaner(x, _) => x.register_time(tp),
        }
    }

    pub fn update_range(
        &mut self,
        old_min: usize,
        old_max: usize,
        new_min: usize,
        new_max: usize,
        old_n: usize,
        new_n: usize,
    ) {
        match self {
            StateCleaner::RelationalCleaner(x) => {
                x.update_range(old_min, old_max, new_min, new_max, old_n, new_n)
            }
            StateCleaner::TemporalCleaner(x, _) => {
                x.update_range(old_min, old_max, new_min, new_max, old_n, new_n)
            }
        }
    }

    /// This side's clean-up bound over `inputs`, without the adaptive
    /// trigger: the INCLUSIVE cut the merged join and anti-join visit their
    /// due keys up to. `None` while there is none (an infinite window, or no
    /// time point settled yet). A future side's bound is the position below
    /// the first one whose window the frontier has not closed: `safe_cut_off`
    /// answers that first open position itself, and cleaning at it (as
    /// `highest_tp` hands it on) drops a base-side tuple whose witness can
    /// still arrive (`B AND EVENTUALLY[1,7] A` lost (3,2) at time point 3 on
    /// data/Regression/prevnext_eq_cov.csv once clean-up ran every advance).
    pub fn safe_bound(
        &self,
        inputs: &SettledView,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        if interval.is_infinite() {
            return None;
        }
        match self {
            StateCleaner::RelationalCleaner(x) => x.frontier_cut(inputs.prefix(TopRule::Block)),
            StateCleaner::TemporalCleaner(x, CleanUpMode::Past) => {
                x.frontier_cut(inputs.prefix(TopRule::AsZero))
            }
            StateCleaner::TemporalCleaner(x, CleanUpMode::Future) => x
                .frontier_cut(inputs.prefix(TopRule::AsZero))
                .and_then(|high| safe_cut_off(high, interval.get_raw_end(), obs_seq))
                .and_then(|first_open| first_open.checked_sub(1)),
        }
    }

    /// The clean-up bound of this side over `inputs`, read as each cleaner
    /// reads the frontiers: the relational one blocks while some input is
    /// at `{Top}` (`TopRule::Block`), the temporal ones read `{Top}` as time
    /// point 0 (`TopRule::AsZero`).
    pub fn highest_tp(
        &mut self,
        inputs: &SettledView,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        if interval.is_infinite() {
            return None;
        }
        match self {
            StateCleaner::RelationalCleaner(x) => x.highest_tp_to_clean_up(inputs.prefix(TopRule::Block)),
            StateCleaner::TemporalCleaner(x, direction) => match direction {
                CleanUpMode::Past => x.highest_tp_to_clean_up_past(inputs.prefix(TopRule::AsZero)),
                CleanUpMode::Future => x.highest_tp_to_clean_up_future(
                    inputs.prefix(TopRule::AsZero),
                    interval.get_raw_end(),
                    obs_seq,
                ),
            },
        }
    }
}

pub trait TemporalAntiJoinAlpha {
    fn update_time_lhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange>;
    fn insert_into_lhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange>;
    fn setting_max_tp(self: &mut Self, max_tp: usize);
    fn unpark_stashed_lhs(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange>;
    fn clean_up_to_lhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp;
    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize);
}

pub trait TemporalAntiJoinBeta {
    fn update_time_rhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange>;
    fn insert_beta_rhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange>;
    fn setting_max_tp(self: &mut Self, max_tp: usize);
    fn anti_join_wrapper(self: &mut Self, alphas: Vec<TransmissionRange>)
        -> Vec<TransmissionRange>;
    fn clean_up_to_rhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp;
    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize);
}
