use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{
    init_overlap_free_past_once, BetaSatisfaction0, BetaSatisfaction0Inf, BetaSatisfactionA,
    BetaSatisfactionAInf, OverlapFreeSequencesPast,
};
use crate::operators::data_structures::overlap_free_sequences::types::{
    PastSat0, PastSatA, PastSatAInf,
};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta,
    AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta,
};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::types::{combined_verdict, CleanUp};
use crate::operators::merged_operators::merged_relational_operators::shared_functions::temporal_inner_join;
use crate::operators::merged_operators::types::{
    StateCleaner, TemporalAntiJoinAlpha, TemporalAntiJoinBeta, TemporalSatisfactionSequence,
};
use crate::timeunits::TimeInterval;
use crate::types::{flatten_transmission_ranges, get_first_and_last, Intervals, TransmissionRange};
use std::ops::Range;

pub fn init_once_merged_connectives(
    interval: TimeInterval,
) -> Box<dyn TemporalSatisfactionSequence> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_start() == 0;

    if !based_0 && !is_infinite {
        Box::new(BetaSatisfactionA {
            satisfactions: Vec::new(),
            parked: Vec::new(),
            min_tp: None,
            max_tp: None,
            min_tp_parked: None,
            max_tp_parked: None,
            interval,
        })
    } else {
        if is_infinite {
            if based_0 {
                Box::new(BetaSatisfaction0Inf {
                    lowest: 0,
                    highest: 0,
                    initialized: false,
                    max_tp: None,
                })
            } else {
                Box::new(BetaSatisfactionAInf {
                    satisfactions: PastSatAInf::new((0, 0, 0, false)),
                    initialized: false,
                    min_tp: None,
                    max_tp: None,
                    interval,
                })
            }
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
        fn inner_cast(input: &Vec<PastSat0>) -> Vec<Intervals> {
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
        let tp_min = self.min_tp.unwrap();
        let tp_max = self.max_tp.unwrap();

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
        ranges_to_transmission_range(self.insert_beta(get_first_and_last(&ranges).0, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        let mut casted_data = vec![if self.lowest != self.highest {
            Intervals::Interval(self.lowest, self.highest)
        } else {
            Intervals::Literal(self.lowest)
        }];
        let tp_min = self.lowest;
        let tp_max = self.max_tp.unwrap();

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
        fn inner_cast(input: &Vec<PastSatA>) -> Vec<Intervals> {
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
        let mut casted_data = vec![if self.satisfactions.lowest != self.satisfactions.highest {
            Intervals::Interval(self.satisfactions.lowest, self.satisfactions.highest)
        } else {
            Intervals::Literal(self.satisfactions.lowest)
        }];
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

pub struct PastAntiJoinAlpha {
    temporal_logic: Box<dyn OverlapFreeSequencesPast>,
    anti_join_alpha_logic: Box<dyn AntiSatisfactionSequenceAlpha>,
}

pub fn init_past_anti_join_alpha(interval: TimeInterval) -> Box<dyn TemporalAntiJoinAlpha> {
    Box::new(PastAntiJoinAlpha {
        temporal_logic: init_overlap_free_past_once(interval),
        anti_join_alpha_logic: init_anti_satisfaction_sequence_alpha(),
    })
}

impl TemporalAntiJoinAlpha for PastAntiJoinAlpha {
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
        self.temporal_logic.set_max_tp(max_tp)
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

pub struct PastAntiJoinBeta {
    temporal_logic: Box<dyn OverlapFreeSequencesPast>,
    anti_join_beta_logic: Box<dyn AntiSatisfactionSequenceBeta>,
}

pub fn init_past_anti_join_beta(interval: TimeInterval) -> Box<dyn TemporalAntiJoinBeta> {
    Box::new(PastAntiJoinBeta {
        temporal_logic: init_overlap_free_past_once(interval),
        anti_join_beta_logic: init_anti_satisfaction_sequence_beta(),
    })
}

impl TemporalAntiJoinBeta for PastAntiJoinBeta {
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
