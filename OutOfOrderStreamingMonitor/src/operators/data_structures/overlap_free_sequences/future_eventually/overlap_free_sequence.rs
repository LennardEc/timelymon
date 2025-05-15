use std::collections::BTreeSet;
use std::ops::Range;
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_b::{eventually_insert_0_b, insert_variant_0_b, process_time_eventually_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_inf::{eventually_insert_0_inf, insert_variant_0_inf, is_relevant_0_inf, process_time_eventually_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b::{eventually_insert_a_b, insert_variant_a_b, is_relevant_a_b, process_time_eventually_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_inf::{eventually_insert_a_inf, insert_variant_a_inf, is_relevant_a_inf, process_time_eventually_a_inf, update_variant_a_inf};
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general::{clean_up, next_general_insert, next_general_update};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA, NextSat};
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange, Valuation};

pub trait OverlapFreeSequencesFuture {
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn relevant(self: &mut Self, tp: usize) -> bool;
    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
}

pub fn init_overlap_free_future_eventually_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    if interval.get_raw_start() != 0 {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_a_inf } else { insert_variant_a_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_a_inf } else { process_time_eventually_a_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_a_inf } else { update_variant_a_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_a_inf } else { eventually_insert_a_b };
        let fn_relevant = if interval.get_raw_start() == 0 { is_relevant_a_inf } else { is_relevant_a_b };

        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            relevant: fn_relevant,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_0_inf } else { insert_variant_0_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_0_inf } else { process_time_eventually_0_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_0_inf } else { update_variant_0_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_0_inf } else { eventually_insert_0_b };
        let fn_relevant = if interval.get_raw_start() == 0 { is_relevant_0_inf } else { is_relevant_0_inf };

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


pub fn init_overlap_free_future_eventually(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesFuture> {
   if interval.get_raw_start() != 0 {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_a_inf } else { insert_variant_a_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_a_inf } else { process_time_eventually_a_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_a_inf } else { update_variant_a_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_a_inf } else { eventually_insert_a_b };
        let fn_relevant = if interval.get_raw_start() == 0 { is_relevant_a_inf } else { is_relevant_a_b };

        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            relevant: fn_relevant,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_0_inf } else { insert_variant_0_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_0_inf } else { process_time_eventually_0_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_0_inf } else { update_variant_0_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_0_inf } else { eventually_insert_0_b };
        let fn_relevant = if interval.get_raw_start() == 0 { is_relevant_0_inf } else { is_relevant_0_inf };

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

pub fn init_overlap_free_future_next_multi(_interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(NextSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
    })
}

pub fn init_overlap_free_future_next() -> Box<dyn OverlapFreeSequencesFuture> {
    Box::new(NextSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
    })
}

pub struct NextSatisfactionsGeneral {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<NextSat>,
    pub(crate) parked: Vec<usize>,
}

impl MultiTemporal for NextSatisfactionsGeneral {
    fn wrapper_insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(tp, time_interval, obs_seq)
    }

    fn wrapper_update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(time_interval, obs_seq, relevant_tp)
    }
}

impl OverlapFreeSequencesFuture for NextSatisfactionsGeneral {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        next_general_insert(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        next_general_update(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, _tp: usize) -> bool {
        todo!()
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> bool {
        clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {
        todo!()
    }
}


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<FutureSat0>,
    pub(crate) insert_variant: fn(&mut BetaSatisfaction0, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfaction0, usize, usize, usize) -> Vec<Range<usize>>,
    pub(crate) relevant: fn(&mut BetaSatisfaction0, usize) -> bool,
    pub(crate) update_variant: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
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


impl OverlapFreeSequencesFuture for BetaSatisfaction0 {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, tp: usize) -> bool {
        (self.relevant)(self, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> bool {
        if interval.is_infinite() {
            self.timepoints.remove(&frontier_tp);
            false
        } else {
            clean_up_0_b(self, frontier_tp)
        }
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }
}


impl OverlapFreeSequencesFuture for BetaSatisfactionA {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn relevant(self: &mut Self, tp: usize) -> bool {
        (self.relevant)(self, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> bool {
        if interval.is_infinite() {
            self.timepoints.remove(&frontier_tp);
            false
        } else {
            clean_up_a_b(self, frontier_tp)
        }
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }
}


impl MultiTemporal for BetaSatisfactionA {
    fn wrapper_insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert(tp, time_interval, obs_seq)
    }

    fn wrapper_update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(time_interval, obs_seq, relevant_tp)
    }
}


fn clean_up_0_b(betas: &mut BetaSatisfaction0, frontier_tp: usize) -> bool {
    let mut remove = false;
    if let Some(beta) = betas.satisfactions_sat_0.get(0) {
        if beta.highest < frontier_tp { remove = true; }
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

fn clean_up_a_b(betas: &mut BetaSatisfactionA, frontier_tp: usize) -> bool {
    let mut remove = false;
    if let Some(beta) = betas.satisfactions_sat_a.get(0) {
        if beta.highest < frontier_tp { remove = true; }
    }

    if remove {
        let _ = betas.satisfactions_sat_a.remove(0);
    }

    let is_empty = betas.satisfactions_sat_a.is_empty();
    if !is_empty {
        betas.satisfactions_sat_a.shrink_to(betas.satisfactions_sat_a.len() + RESERVED_EXTRA_SPACE);
    }

    betas.timepoints.remove(&frontier_tp);
    is_empty && betas.parked.is_empty()
}
