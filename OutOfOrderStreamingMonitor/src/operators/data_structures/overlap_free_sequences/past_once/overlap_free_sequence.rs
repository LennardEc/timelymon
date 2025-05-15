use std::collections::BTreeSet;
use std::hash::Hash;
use std::ops::Range;
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_b::{insert_variant_0_b, once_insert_0_b, process_time_once_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_inf::{insert_variant_0_inf, is_relevant_0_inf, once_insert_0_inf, process_time_once_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b::{insert_variant_a_b, is_relevant_a_b, once_insert_a_b, process_time_once_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_inf::{insert_variant_a_inf, is_relevant_a_inf, once_insert_a_inf, process_time_once_a_inf, update_variant_a_inf};
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{prev_general_insert, prev_general_update};
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA, PrevSatA};
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::timeunits::TimeInterval;
use crate::types::MultiTemporal;

pub trait OverlapFreeSequencesPast {
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn relevant(self: &mut Self, tp: usize) -> bool;
    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_tp(self: &mut Self) -> Option<usize>;
}

impl Default for BetaSatisfaction0 {
    fn default() -> Self {
        BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: insert_variant_0_b,
            process_time: process_time_once_0_b,
            insert_data: once_insert_0_b,
            relevant: is_relevant_0_inf,
            update_variant: update_variant_0_b,
            min_tp: None,
            max_tp: None,
        }
    }
}

impl Default for BetaSatisfactionA {
    fn default() -> Self {
        BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: vec![],
            parked: vec![],
            insert_variant: insert_variant_a_b,
            process_time: process_time_once_a_b,
            insert_data: once_insert_a_b,
            relevant: is_relevant_a_b,
            update_variant: update_variant_a_b,
            min_tp: None,
            max_tp: None,
        }
    }
}

pub fn init_overlap_free_past_once_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: insert_variant_a_b,
            process_time: process_time_once_a_b,
            insert_data: once_insert_a_b,
            relevant: is_relevant_a_b,
            update_variant: update_variant_a_b,
            min_tp: None,
            max_tp: None
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { insert_variant_0_inf } else { insert_variant_a_inf }
        } else {
            insert_variant_0_b
        };

        let fn_time_process = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { process_time_once_0_inf } else { process_time_once_a_inf }
        } else {
            process_time_once_0_b
        };

        let fn_update_variant = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { update_variant_0_inf  } else { update_variant_a_inf }
        } else {
            update_variant_0_b
        };

        let fn_insert = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { once_insert_0_inf } else { once_insert_a_inf }
        } else {
            once_insert_0_b
        };

        let fn_relevant = if interval.get_raw_start() == 0 {
            is_relevant_0_inf
        } else {
            is_relevant_a_inf
        };

        Box::new(BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            relevant: fn_relevant,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None
        })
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
            insert_variant: insert_variant_a_b,
            process_time: process_time_once_a_b,
            insert_data: once_insert_a_b,
            relevant: is_relevant_a_b,
            update_variant: update_variant_a_b,
            min_tp: None,
            max_tp: None
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { insert_variant_0_inf } else { insert_variant_a_inf }
        } else {
            insert_variant_0_b
        };

        let fn_time_process = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { process_time_once_0_inf } else { process_time_once_a_inf }
        } else {
            process_time_once_0_b
        };

        let fn_update_variant = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { update_variant_0_inf  } else { update_variant_a_inf }
        } else {
            update_variant_0_b
        };

        let fn_insert = if interval.is_infinite() {
            if interval.get_raw_start() == 0 { once_insert_0_inf } else { once_insert_a_inf }
        } else {
            once_insert_0_b
        };

        let fn_relevant = if interval.get_raw_start() == 0 {
            is_relevant_0_inf
        } else {
            is_relevant_a_inf
        };

        Box::new(BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            relevant: fn_relevant,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None
        })
    }
}

pub fn init_overlap_free_past_prev_multi(_interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(PrevSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
    })
}

pub fn init_overlap_free_past_prev() -> Box<dyn OverlapFreeSequencesPast> {
    Box::new(PrevSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
    })
}

pub struct PrevSatisfactionsGeneral {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<PrevSatA>,
    pub(crate) parked: Vec<usize>
}

impl MultiTemporal for PrevSatisfactionsGeneral {
    fn wrapper_insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(tp, time_interval, obs_seq)
    }

    fn wrapper_update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(time_interval, obs_seq, relevant_tp)
    }
}

impl OverlapFreeSequencesPast for PrevSatisfactionsGeneral {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        prev_general_update(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, _tp: usize) -> bool {
        todo!()
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> bool {
        variant_general::clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {
        todo!()
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        todo!()
    }
}


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<PastSat0>,
    insert_variant: fn(&mut BetaSatisfaction0, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfaction0, usize, usize, usize, bool) -> Vec<Range<usize>>,
    relevant: fn(&mut BetaSatisfaction0, usize) -> bool,
    update_variant: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    insert_variant: fn(&mut BetaSatisfactionA, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfactionA, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfactionA, usize, usize, usize, bool) -> Vec<Range<usize>>,
    relevant: fn(&mut BetaSatisfactionA, usize) -> bool,
    update_variant: fn(&mut BetaSatisfactionA, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl MultiTemporal for BetaSatisfaction0 {
    fn wrapper_insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(tp, time_interval, obs_seq)
    }

    fn wrapper_update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(time_interval, obs_seq, relevant_tp)
    }
}


impl OverlapFreeSequencesPast for BetaSatisfaction0 {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, tp: usize) -> bool {
        (self.relevant)(self, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        if interval.is_infinite() {
            self.timepoints.remove(&frontier_tp);
            false
        } else {
            clean_up_0_b(self, frontier_tp, interval, obs_seq)
        }
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_0.get(0) { Some(beta.tp) } else { None } }
}

impl MultiTemporal for BetaSatisfactionA {
    fn wrapper_insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(tp, time_interval, obs_seq)
    }

    fn wrapper_update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(time_interval, obs_seq, relevant_tp)
    }
}

impl OverlapFreeSequencesPast for BetaSatisfactionA {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, tp: usize) -> bool {
        (self.relevant)(self, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        clean_up_a_b(self, frontier_tp, interval, obs_seq)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_a.get(0) { Some(beta.lowest_tp) } else { None } }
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