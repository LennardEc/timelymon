use std::collections::BTreeSet;
use std::ops::Range;
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_b::{eventually_insert_0_b, insert_variant_0_b, process_time_eventually_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_inf::{eventually_insert_0_inf, insert_variant_0_inf, process_time_eventually_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b::{eventually_insert_a_b, insert_variant_a_b, process_time_eventually_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_inf::{eventually_insert_a_inf, insert_variant_a_inf, process_time_eventually_a_inf, update_variant_a_inf};
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general::{clean_up, next_general_insert, next_general_update};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::temporal_inner_join;
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA, NextSat, TemporalSatisfactionSequence};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange};

pub trait OverlapFreeSequencesFuture {
    fn insert_beta(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
}

pub fn init_overlap_free_future_eventually_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    if interval.get_raw_start() != 0 {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_a_inf } else { insert_variant_a_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_a_inf } else { process_time_eventually_a_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_a_inf } else { update_variant_a_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_a_inf } else { eventually_insert_a_b };

        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_0_inf } else { insert_variant_0_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_0_inf } else { process_time_eventually_0_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_0_inf } else { update_variant_0_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_0_inf } else { eventually_insert_0_b };

        Box::new(BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    }
}

pub fn init_overlap_free_future_eventually_sats(interval: TimeInterval) -> Box<dyn TemporalSatisfactionSequence> {
    if interval.get_raw_start() != 0 {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_a_inf } else { insert_variant_a_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_a_inf } else { process_time_eventually_a_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_a_inf } else { update_variant_a_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_a_inf } else { eventually_insert_a_b };

        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_0_inf } else { insert_variant_0_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_0_inf } else { process_time_eventually_0_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_0_inf } else { update_variant_0_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_0_inf } else { eventually_insert_0_b };

        Box::new(BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    }
}

pub fn init_overlap_free_future_eventually(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesFuture> {
   if interval.get_raw_start() != 0 {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_a_inf } else { insert_variant_a_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_a_inf } else { process_time_eventually_a_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_a_inf } else { update_variant_a_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_a_inf } else { eventually_insert_a_b };

        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            parked: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    } else {
        let fn_insert_variant = if interval.is_infinite() { insert_variant_0_inf } else { insert_variant_0_b };
        let fn_time_process = if interval.is_infinite() { process_time_eventually_0_inf } else { process_time_eventually_0_b };
        let fn_update_variant = if interval.is_infinite() { update_variant_0_inf } else { update_variant_0_b };
        let fn_insert = if interval.is_infinite() { eventually_insert_0_inf } else { eventually_insert_0_b };

        Box::new(BetaSatisfaction0 {
            timepoints: BTreeSet::new(),
            satisfactions_sat_0: Vec::new(),
            insert_variant: fn_insert_variant,
            process_time: fn_time_process,
            insert_data: fn_insert,
            update_variant: fn_update_variant,
            min_tp: None,
            max_tp: None,
            interval,
        })
    }
}

pub fn init_overlap_free_future_next_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(NextSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
        interval,
    })
}

pub fn init_overlap_free_future_next(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesFuture> {
    Box::new(NextSatisfactionsGeneral {
        timepoints: Default::default(),
        satisfactions: vec![],
        parked: vec![],
        interval,
    })
}

pub struct NextSatisfactionsGeneral {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions: Vec<NextSat>,
    pub(crate) parked: Vec<usize>,
    pub(crate) interval: TimeInterval
}

impl MultiTemporal for NextSatisfactionsGeneral {
    fn wrapper_insert(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, _max_tp: usize) {}
}

impl OverlapFreeSequencesFuture for NextSatisfactionsGeneral {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        next_general_insert(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        next_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}
}


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<FutureSat0>,
    pub(crate) insert_variant: fn(&mut BetaSatisfaction0, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfaction0, usize, usize, usize) -> Vec<Range<usize>>,
    pub(crate) update_variant: fn(&mut BetaSatisfaction0, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    insert_variant: fn(&mut BetaSatisfactionA, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfactionA, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfactionA, usize, usize, usize, bool) -> Vec<Range<usize>>,
    update_variant: fn(&mut BetaSatisfactionA, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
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
        fn inner_cast(input: &Vec<FutureSat0>) -> Vec<SatsIntervals> {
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


impl OverlapFreeSequencesFuture for BetaSatisfaction0 {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        if self.interval.is_infinite() {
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



impl TemporalSatisfactionSequence for BetaSatisfactionA {
    fn insert_beta_into(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        fn inner_cast(input: &Vec<FutureSatA>) -> Vec<SatsIntervals> {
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


impl OverlapFreeSequencesFuture for BetaSatisfactionA {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
        if self.interval.is_infinite() {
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
