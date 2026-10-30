use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::merged_operators::types::{
    StateCleaner, TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence,
};
use crate::timeunits::TimeInterval;
use std::ops::Range;

use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA, FutureSatAInf};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfaction0, BetaSatisfaction0Inf, BetaSatisfactionA, BetaSatisfactionAInf, init_overlap_free_future_eventually, OverlapFreeSequencesFuture};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta, init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::{ranges_to_transmission_range};
use crate::operators::data_structures::satisfaction_sequence::types::{BetaFrontierInfo};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::merged_operators::merged_relational_operators::shared_functions::temporal_inner_join;
use crate::types::{get_first_and_last, Intervals, TransmissionRange};

pub fn init_eventually_merged_connectives(
    interval: TimeInterval,
) -> Box<dyn TemporalSatisfactionSequence> {
    if interval.get_start() != 0 {
        if interval.is_infinite() {
            Box::new(BetaSatisfactionAInf {
                satisfactions: FutureSatAInf::new((0, 0, false)),
                initialized: false,
                min_tp: None,
                max_tp: None,
                interval,
                complete: false,
            })
        } else {
            Box::new(BetaSatisfactionA::new(interval))
        }
    } else {
        if interval.is_infinite() {
            Box::new(BetaSatisfaction0Inf {
                lowest: 0,
                highest: 0,
                init: false,
                min_tp: None,
                max_tp: None,
            })
        } else {
            Box::new(BetaSatisfaction0 {
                satisfactions: Vec::new(),
                min_tp: None,
                max_tp: None,
                interval,
            })
        }
    }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0 {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<FutureSat0>) -> Vec<Intervals> {
            input
                .into_iter()
                .map(|x| {
                    if x.lowest != x.highest {
                        Intervals::Interval(x.lowest, x.highest)
                    } else {
                        Intervals::Literal(x.lowest)
                    }
                })
                .collect()
        }

        temporal_inner_join(&mut inner_cast(&self.satisfactions), ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0Inf {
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
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_beta(get_first_and_last(&ranges).1, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Only a stored beta answers a probe: `init` says one is stored. A key
        // without one keeps the placeholder (0, 0), which would read as a
        // satisfaction at time point 0.
        let mut casted_data = if self.init {
            vec![if self.lowest != self.highest {
                Intervals::Interval(self.lowest, self.highest)
            } else {
                Intervals::Literal(self.lowest)
            }]
        } else {
            vec![]
        };
        temporal_inner_join(&mut casted_data, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (0, 0, 0)
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionA {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<FutureSatA>) -> Vec<Intervals> {
            input
                .into_iter()
                .map(|x| {
                    if x.lowest != x.highest {
                        Intervals::Interval(x.lowest, x.highest)
                    } else {
                        Intervals::Literal(x.lowest)
                    }
                })
                .collect()
        }

        temporal_inner_join(&mut inner_cast(&self.satisfactions), ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionAInf {
    fn update_time(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_betas(&ranges, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // Only a placed window answers a probe: `initialized` says a beta is
        // stored, `satisfactions.init` that its window is placed. A beta whose
        // window still waits for a timestamp keeps the placeholder end 0,
        // which would read as a satisfaction at time point 0.
        let mut casted_data = if self.initialized && self.satisfactions.init {
            if self.satisfactions.highest != 0usize {
                vec![Intervals::Interval(0usize, self.satisfactions.highest)]
            } else {
                vec![Intervals::Literal(self.satisfactions.highest)]
            }
        } else {
            vec![]
        };
        temporal_inner_join(&mut casted_data, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(
        self: &mut Self,
        frontier_tp: usize,
        obs_seq: &mut ObservationSequence,
        state_cleaner: &mut StateCleaner,
    ) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

pub struct FutureAntiJoinAlpha {
    temporal_logic: Box<dyn OverlapFreeSequencesFuture>,
    anti_join_alpha_logic: Box<dyn AntiSatisfactionSequenceAlpha>,
}

pub fn init_future_anti_join_alpha(interval: TimeInterval) -> Box<dyn TemporalAntiJoinAlpha> {
    Box::new(FutureAntiJoinAlpha {
        temporal_logic: init_overlap_free_future_eventually(interval),
        anti_join_alpha_logic: init_anti_satisfaction_sequence_alpha(),
    })
}

impl TemporalAntiJoinAlpha for FutureAntiJoinAlpha {
    fn update_time_lhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.anti_join_alpha_logic.insert_alpha(
            ranges_to_transmission_range(self.temporal_logic.update(obs_seq, relevant_tp)),
            beta_frontier,
        )
    }

    fn insert_into_lhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        let vals = ranges_to_transmission_range(self.temporal_logic.insert_betas(&ranges, obs_seq));

        self.anti_join_alpha_logic.insert_alpha(vals, beta_frontier)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.temporal_logic.set_max_tp(max_tp);
    }

    fn unpark_stashed_lhs(
        self: &mut Self,
        beta_frontier: BetaFrontierInfo,
    ) -> Vec<TransmissionRange> {
        self.anti_join_alpha_logic
            .unpark_stashed_alphas(beta_frontier)
    }

    fn clean_up_to_lhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        let c0 = self
            .temporal_logic
            .clean_up(inclusive_cut_off, obs_seq, state.get_mut_temporal());
        let c1 = self.anti_join_alpha_logic.clean_up_to(
            inclusive_cut_off,
            &mut RelationalStateCleaner::init(0.0, 0.0),
        );
        combined_verdict(c0, c1)
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.temporal_logic.min_max_len()
    }
}

pub struct FutureAntiJoinBeta {
    temporal_logic: Box<dyn OverlapFreeSequencesFuture>,
    anti_join_beta_logic: Box<dyn AntiSatisfactionSequenceBeta>,
}

pub fn init_future_anti_join_beta(interval: TimeInterval) -> Box<dyn TemporalAntiJoinBeta> {
    Box::new(FutureAntiJoinBeta {
        temporal_logic: init_overlap_free_future_eventually(interval),
        anti_join_beta_logic: init_anti_satisfaction_sequence_beta(),
    })
}

impl TemporalAntiJoinBeta for FutureAntiJoinBeta {
    fn update_time_rhs(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<TransmissionRange> {
        let _ = self
            .anti_join_beta_logic
            .insert_beta(ranges_to_transmission_range(
                self.temporal_logic.update(obs_seq, relevant_tp),
            ));
        vec![]
    }

    fn insert_beta_rhs(
        self: &mut Self,
        ranges: Vec<TransmissionRange>,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<TransmissionRange> {
        let vals = ranges_to_transmission_range(self.temporal_logic.insert_betas(&ranges, obs_seq));

        let _ = self.anti_join_beta_logic.insert_beta(vals);
        vec![]
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.temporal_logic.set_max_tp(max_tp);
    }

    fn anti_join_wrapper(
        self: &mut Self,
        alphas: Vec<TransmissionRange>,
    ) -> Vec<TransmissionRange> {
        self.anti_join_beta_logic.anti_join(alphas)
    }

    fn clean_up_to_rhs(
        self: &mut Self,
        inclusive_cut_off: usize,
        obs_seq: &mut ObservationSequence,
        state: &mut StateCleaner,
    ) -> CleanUp {
        let c0 = self
            .temporal_logic
            .clean_up(inclusive_cut_off, obs_seq, state.get_mut_temporal());
        let c1 = self.anti_join_beta_logic.clean_up_to(
            inclusive_cut_off,
            &mut RelationalStateCleaner::init(0.0, 0.0),
        );
        combined_verdict(c0, c1)
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.temporal_logic.min_max_len()
    }
}

#[cfg(test)]
mod merged_future_join_wrapper_tests {
    use super::*;
    use crate::timeunits::TS;

    // Regression: EVENTUALLY[0,*) entries with no beta yet read as a phantom
    // satisfaction at tp 0 (Literal(0)) — a false-positive join verdict.
    #[test]
    fn uninitialized_eventually_0_inf_entry_probes_empty() {
        let mut seq = init_eventually_merged_connectives(TimeInterval::new(0, TS::INFINITY));
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 5)]);
        assert!(res.is_empty());
    }

    // A stored EVENTUALLY[a,*) beta whose window is not placed yet satisfies
    // no time point: beta at 5 with no timestamp at 5 must not match a probe
    // at 0. Once the timestamps arrive, the window reaches the last time
    // point whose timestamp is at most 2 below the beta's, here 3.
    #[test]
    fn eventually_a_inf_beta_without_placed_window_probes_empty() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;

        let mut obs = ObservationSequence::init();
        for i in 0..=4 {
            obs.insert(i, i);
        }
        let mut seq = init_eventually_merged_connectives(TimeInterval::new(2, TS::INFINITY));
        seq.setting_max_tp(5);
        let placed = seq.insert_into(vec![TransmissionRange::Multiple(5, 5)], &mut obs);
        assert!(placed.is_empty(), "the window of beta 5 has no timestamp yet, got {:?}", placed);
        let res = seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 0)]);
        assert!(res.is_empty(), "beta 5 cannot satisfy time point 0 yet, got {:?}", res);

        for i in 5..=8 {
            obs.insert(i, i);
        }
        let placed = seq.update_time(&mut obs, 0..9);
        assert!(!placed.is_empty(), "the window of beta 5 is placed now");
        assert!(!seq.join_wrapper(&vec![TransmissionRange::Multiple(0, 3)]).is_empty());
        assert!(seq.join_wrapper(&vec![TransmissionRange::Multiple(4, 6)]).is_empty());
    }
}
