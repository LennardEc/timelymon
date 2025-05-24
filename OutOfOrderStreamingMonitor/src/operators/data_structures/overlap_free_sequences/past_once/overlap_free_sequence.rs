use std::collections::BTreeSet;
use std::hash::Hash;
use std::ops::Range;
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_b::{insert_variant_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_inf::{insert_variant_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b::{insert_variant_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_inf::{insert_variant_a_inf, update_variant_a_inf};
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{prev_general_insert, prev_general_update};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::temporal_inner_join;
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA, PrevSatA, TemporalSatisfactionSequence};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange};

pub trait OverlapFreeSequencesPast {
    fn insert_beta(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_tp(self: &mut Self) -> Option<usize>;
}

pub fn init_overlap_free_past_once_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            min_tp: None,
            max_tp: None,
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

pub fn init_overlap_free_past_once_sats(interval: TimeInterval) -> Box<dyn TemporalSatisfactionSequence> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            min_tp: None,
            max_tp: None,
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

pub fn init_overlap_free_past_once(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            min_tp: None,
            max_tp: None,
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

pub fn init_overlap_free_past_prev_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(PrevSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
        interval: interval
    })
}

pub fn init_overlap_free_past_prev(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
    Box::new(PrevSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
        interval
    })
}

pub struct PrevSatisfactionsGeneral {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<PrevSatA>,
    pub(crate) parked: Vec<usize>,
    pub(crate) interval: TimeInterval
}

impl MultiTemporal for PrevSatisfactionsGeneral {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, _max_ts: usize) {}
}

impl OverlapFreeSequencesPast for PrevSatisfactionsGeneral {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        prev_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        variant_general::clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}

    fn min_tp(self: &mut Self) -> Option<usize> {
        todo!()
    }
}


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0Inf {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: PastSat0,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionAInf {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval
}


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval
}

impl TemporalSatisfactionSequence for BetaSatisfaction0 {
    fn insert_beta_into(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<PastSat0>) -> Vec<SatsIntervals> {
            input.into_iter().map(|x|
                if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }
            ).collect()
        }

        println!("Sats {:?}", self.satisfactions_sat_0);
        println!("Cast {:?}", inner_cast(&self.satisfactions_sat_0));
        println!("Rang {:?}", ranges);
        println!("Max Min {:?}  {:?}", self.max_tp, self.min_tp);

        let mut casted_data = inner_cast(&self.satisfactions_sat_0);
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = 1usize; self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        todo!()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfaction0Inf {
    fn insert_beta_into(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(x: PastSat0) -> Vec<SatsIntervals> {
            vec![if x.lowest != x.highest { SatsIntervals::Interval(x.lowest, x.highest) } else { SatsIntervals::Literal(x.lowest) }]
        }

        let mut casted_data = inner_cast(self.satisfactions_sat_0.clone());
        let tp_min = self.min_tp.unwrap_or(0usize);
        let tp_max = 1usize; self.max_tp.unwrap_or(0usize);

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        todo!()
    }
}

impl MultiTemporal for BetaSatisfaction0 {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl MultiTemporal for BetaSatisfaction0Inf {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}


impl OverlapFreeSequencesPast for BetaSatisfaction0 {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_0_b(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_0_b(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        clean_up_0_b(self, frontier_tp, self.interval, obs_seq)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_0.get(0) { Some(beta.tp) } else { None } }
}

impl OverlapFreeSequencesPast for BetaSatisfaction0Inf {
    fn insert_beta(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    fn update(self: &mut Self, _obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_0_inf(self, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        self.timepoints.remove(&frontier_tp);
        false
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { Some(self.satisfactions_sat_0.tp) }

}




impl TemporalSatisfactionSequence for BetaSatisfactionA {
    fn insert_beta_into(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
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

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        todo!()
    }
}

impl TemporalSatisfactionSequence for BetaSatisfactionAInf {
    fn insert_beta_into(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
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

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        todo!()
    }
}

impl MultiTemporal for BetaSatisfactionA {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl MultiTemporal for BetaSatisfactionAInf {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}


impl OverlapFreeSequencesPast for BetaSatisfactionA {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_a_b(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_a_b(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool {
        clean_up_a_b(self, frontier_tp, self.interval, obs_seq)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_a.get(0) { Some(beta.lowest_tp) } else { None } }
}

impl OverlapFreeSequencesPast for BetaSatisfactionAInf {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_a_inf(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        self.timepoints.remove(&frontier_tp);
        false
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_0.get(0) { Some(beta.lowest) } else { None } }
}

fn clean_up_0_b(betas: &mut BetaSatisfaction0, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
    let mut remove = false;
    if let Some(beta) = betas.satisfactions_sat_0.get(0) {
        if beta.tp <= frontier_tp && beta.highest <= frontier_tp {
            if let Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
                let max_relevant_ts = beta_ts + interval.get_raw_end();
                let relevant_tp = beta.highest+1;
                if let Literal(upper_ts) = obs_seq.associated_interval_tp(relevant_tp) {
                    if max_relevant_ts < upper_ts {
                        remove = true;
                    }
                }
            }
        }
    }

    if remove {
        let _ = betas.satisfactions_sat_0.remove(0);
    }

    let is_empty = betas.satisfactions_sat_0.is_empty();
    if !is_empty {
        betas.satisfactions_sat_0.shrink_to(betas.satisfactions_sat_0.len() + RESERVED_EXTRA_SPACE);
    }

    betas.timepoints.remove(&frontier_tp);

    is_empty
}

fn clean_up_a_b(betas: &mut BetaSatisfactionA, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
    if betas.satisfactions_sat_a.is_empty() && betas.parked.is_empty() {
        return true
    }

    if betas.satisfactions_sat_a.is_empty() && !betas.parked.is_empty() {
        return false
    }

    let mut remove_upper = false;
    let mut remove_lower = false;

    let beta =  betas.satisfactions_sat_a.get_mut(0).unwrap();
    let equal = beta.lowest_tp == beta.highest_tp;
    let smaller = beta.lowest_tp <= frontier_tp || (beta.lowest_tp <= frontier_tp && beta.highest_tp <= frontier_tp);

    let not_equal = beta.lowest_tp < beta.highest_tp;
    let in_between = beta.lowest_tp <= frontier_tp && beta.highest_tp > frontier_tp;

    betas.timepoints.remove(&frontier_tp);

    return if equal && smaller && beta.highest <= frontier_tp {
        if let Literal(beta_ts) = obs_seq.associated_interval_tp(beta.highest_tp) {
            let max_relevant_ts = beta_ts + interval.get_raw_end();
            let min_relevant_ts = beta_ts + interval.get_raw_start();

            let relevant_upper_tp = beta.highest+1;
            let relevant_lower_tp = if beta.lowest > 0 { beta.lowest-1 } else { 0 };

            if let Literal(upper_ts) = obs_seq.associated_interval_tp(relevant_upper_tp) {
                if max_relevant_ts < upper_ts {
                    remove_upper = true;
                }
            }

            if let Literal(lower_ts) = obs_seq.associated_interval_tp(relevant_lower_tp) {
                if lower_ts < min_relevant_ts {
                    remove_lower = true;
                }
            }

            if remove_lower && remove_upper {
                let _ = betas.satisfactions_sat_a.remove(0);
            }

        }

        if !betas.satisfactions_sat_a.is_empty() {
            betas.satisfactions_sat_a.shrink_to(betas.satisfactions_sat_a.len() + RESERVED_EXTRA_SPACE);
        }

        betas.satisfactions_sat_a.is_empty() && betas.parked.is_empty()
    } else if not_equal && in_between && beta.highest <= frontier_tp {
        if let Literal(beta_ts) = obs_seq.associated_interval_tp(beta.lowest_tp) {
            let max_relevant_ts = beta_ts + interval.get_raw_end();
            let min_relevant_ts = beta_ts + interval.get_raw_start();

            let relevant_upper_tp = beta.highest+1;
            let relevant_lower_tp = if beta.lowest > 0 { beta.lowest-1 } else { 0 };

            if let Literal(upper_ts) = obs_seq.associated_interval_tp(relevant_upper_tp) {
                if max_relevant_ts < upper_ts {
                    remove_upper = true;
                }
            }

            if let Literal(lower_ts) = obs_seq.associated_interval_tp(relevant_lower_tp) {
                if lower_ts < min_relevant_ts {
                    remove_lower = true;
                }
            }

            if remove_lower && remove_upper {
                beta.lowest_tp = beta.highest_tp;
            }
        }

        if !betas.satisfactions_sat_a.is_empty() {
            betas.satisfactions_sat_a.shrink_to(betas.satisfactions_sat_a.len() + RESERVED_EXTRA_SPACE);
        }

        betas.satisfactions_sat_a.is_empty() && betas.parked.is_empty()
    } else {
        betas.satisfactions_sat_a.is_empty() && betas.parked.is_empty()
    }
}