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
use crate::types::{flatten_transmission_ranges, get_first_and_last, Intervals, TransmissionRange};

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
            })
        } else {
            Box::new(BetaSatisfactionA {
                satisfactions: Vec::new(),
                parked: Vec::new(),
                min_tp: None,
                max_tp: None,
                min_tp_parked: None,
                max_tp_parked: None,
                interval,
            })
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
        flatten_transmission_ranges(ranges)
            .into_iter()
            .flat_map(|tp| ranges_to_transmission_range(self.insert_beta(tp, obs_seq)))
            .collect()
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

        let mut casted_data = inner_cast(&self.satisfactions);
        // Exact stored-coverage bounds (see past_ops BetaSatisfaction0):
        // clean_up resets min_tp to the first surviving entry's beta tp,
        // which for EVENTUALLY sits ABOVE the satisfaction interval start
        // (satisfied positions precede the beta), so a late co-side probe
        // below it was silently skipped despite stored coverage.
        let tp_min = self.satisfactions.first().map_or(0usize, |s| s.lowest);
        let tp_max = self.satisfactions.last().map_or(0usize, |s| s.highest);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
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
        // Guard the uninitialized state: without it a key with no beta yet
        // reads as a phantom satisfaction at tp 0 (Literal(0)) — a
        // false-positive join verdict (uniform with BetaSatisfactionAInf
        // below, which guards on `initialized`).
        let mut casted_data = if self.init {
            vec![if self.lowest != self.highest {
                Intervals::Interval(self.lowest, self.highest)
            } else {
                Intervals::Literal(self.lowest)
            }]
        } else {
            vec![]
        };
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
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
        flatten_transmission_ranges(ranges)
            .into_iter()
            .flat_map(|tp| ranges_to_transmission_range(self.insert_beta(tp, obs_seq)))
            .collect()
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

        let mut casted_data = inner_cast(&self.satisfactions);
        // Exact stored-coverage bounds — this is the EVENTUALLY[1,7] delay
        // failure (tp 127 / key (7,8) on t11_rand): clean_up set min_tp to
        // the surviving betas' lowest_tp (128) while the stored satisfaction
        // interval was (46,127), so the late base-side probe at 127 was
        // skipped by the range.end() < tp_min guard.
        let tp_min = self.satisfactions.first().map_or(0usize, |s| s.lowest);
        let tp_max = self.satisfactions.last().map_or(0usize, |s| s.highest);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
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
        flatten_transmission_ranges(ranges)
            .into_iter()
            .flat_map(|tp| ranges_to_transmission_range(self.insert_beta(tp, obs_seq)))
            .collect()
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        let mut casted_data = if self.initialized {
            if self.satisfactions.highest != 0usize {
                vec![Intervals::Interval(0usize, self.satisfactions.highest)]
            } else {
                vec![Intervals::Literal(self.satisfactions.highest)]
            }
        } else {
            vec![]
        };
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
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
        let vals = flatten_transmission_ranges(ranges)
            .into_iter()
            .flat_map(|tp| {
                ranges_to_transmission_range(self.temporal_logic.insert_beta(tp, obs_seq))
            })
            .collect::<Vec<TransmissionRange>>();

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
        let vals = flatten_transmission_ranges(ranges)
            .into_iter()
            .flat_map(|tp| {
                ranges_to_transmission_range(self.temporal_logic.insert_beta(tp, obs_seq))
            })
            .collect::<Vec<TransmissionRange>>();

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
}
