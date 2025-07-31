use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0, BetaSatisfaction0Inf, BetaSatisfactionA, BetaSatisfactionAInf, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::{ranges_to_transmission_range};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::merged_operators::merged_relational_operators::shared_functions::temporal_inner_join;
use crate::operators::merged_operators::types::{StateCleaner, TemporalSatisfactionSequence};
use crate::timeunits::TimeInterval;
use crate::types::{flatten_transmission_ranges, get_first_and_last, TransmissionRange};

pub fn init_once_merged_connectives(interval: TimeInterval) -> Box<dyn TemporalSatisfactionSequence> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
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
                    timepoints: BTreeSet::new(),
                    satisfactions_sat_0: PastSat0 {
                        tp: 0,
                        lowest: 0,
                        highest: 0,
                        init: false,
                    },
                    min_tp: None,
                    max_tp: None
                })
            } else {
                Box::new(BetaSatisfactionAInf {
                    timepoints: BTreeSet::new(),
                    satisfactions_sat_0: Vec::new(),
                    min_tp: None,
                    max_tp: None,
                    interval
                })
            }
        } else {
            Box::new(BetaSatisfaction0 {
                timepoints: BTreeSet::new(),
                satisfactions_sat_0: Vec::new(),
                min_tp: None,
                max_tp: None,
                interval,
            })
        }
    }
}


impl TemporalSatisfactionSequence for BetaSatisfaction0 {
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(self: &mut Self, ranges: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
        flatten_transmission_ranges(ranges).into_iter().flat_map(|tp| {
            ranges_to_transmission_range(self.insert_beta(tp, obs_seq))
        }).collect()
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSat0>) -> Vec<SatsIntervals> {
            input.into_iter().map(|x|
                if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }
            ).collect()
        }

        let mut casted_data = inner_cast(&self.satisfactions_sat_0);
        let tp_min = self.min_tp.unwrap();
        let tp_max = self.max_tp.unwrap();

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) { self.min_max_len() }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0Inf {
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(self: &mut Self, ranges: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.insert_beta(get_first_and_last(&ranges).0, obs_seq))
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(x: PastSat0) -> Vec<SatsIntervals> {
            vec![if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }]
        }

        let mut casted_data = inner_cast(self.satisfactions_sat_0.clone());
        let tp_min = self.min_tp.unwrap();
        let tp_max = self.max_tp.unwrap();

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) { self.min_max_len() }
}


impl TemporalSatisfactionSequence for BetaSatisfactionA {
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(self: &mut Self, ranges: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
        flatten_transmission_ranges(ranges).into_iter().flat_map(|tp| {
            ranges_to_transmission_range(self.insert_beta(tp, obs_seq))
        }).collect()
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSatA>) -> Vec<SatsIntervals> {
            input.into_iter().map(|x|
                if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }
            ).collect()
        }

        let mut casted_data = inner_cast(&self.satisfactions_sat_a);
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) {
        self.min_max_len()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionAInf {
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<TransmissionRange> {
        ranges_to_transmission_range(self.update(obs_seq, relevant_tp))
    }

    fn insert_into(self: &mut Self, ranges: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
        flatten_transmission_ranges(ranges).into_iter().flat_map(|tp| {
            ranges_to_transmission_range(self.insert_beta(tp, obs_seq))
        }).collect()
    }

    fn join_wrapper(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSat0>) -> Vec<SatsIntervals> {
            input.into_iter().map(|x|
                if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }
            ).collect()
        }

        let mut casted_data = inner_cast(&self.satisfactions_sat_0);
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn setting_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn cleaning_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state_cleaner: &mut StateCleaner) -> CleanUp {
        self.clean_up(frontier_tp, obs_seq, state_cleaner.get_mut_temporal())
    }

    fn get_min_max_len(self: &mut Self) -> (usize, usize, usize) { self.min_max_len() }
}

