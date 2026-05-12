use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_b::{
    insert_variant_0_b, update_variant_0_b,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_0_inf::insert_variant_0_inf;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_b::{
    insert_variant_a_b, update_variant_a_b,
};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::variant_a_inf::{
    insert_variant_a_inf, update_variant_a_inf,
};
use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general::{
    clean_up, next_general_insert, next_general_update,
};
use crate::operators::data_structures::overlap_free_sequences::types::{
    FutureSat0, FutureSatA, FutureSatAInf, NextSat,
};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::MultiTemporal;
use std::ops::Range;

pub trait OverlapFreeSequencesFuture {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>>;
    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>>;
    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
}

pub fn init_overlap_free_future_eventually_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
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

pub fn init_overlap_free_future_eventually(
    interval: TimeInterval,
) -> Box<dyn OverlapFreeSequencesFuture> {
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

pub fn init_overlap_free_future_next_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(NextSatisfactionsGeneral {
        satisfactions: vec![],
        parked: vec![],
        interval,
    })
}

pub fn init_overlap_free_future_next(
    interval: TimeInterval,
) -> Box<dyn OverlapFreeSequencesFuture> {
    Box::new(NextSatisfactionsGeneral {
        satisfactions: vec![],
        parked: vec![],
        interval,
    })
}

pub struct NextSatisfactionsGeneral {
    pub(crate) satisfactions: Vec<NextSat>,
    pub(crate) parked: Vec<usize>,
    pub(crate) interval: TimeInterval,
}

impl MultiTemporal for NextSatisfactionsGeneral {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, _max_tp: usize) {}
}

impl OverlapFreeSequencesFuture for NextSatisfactionsGeneral {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        next_general_insert(self, tp, self.interval, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        next_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (0, 0, self.satisfactions.len())
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0Inf {
    pub(crate) init: bool,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) min_tp_parked: Option<usize>,
    pub(crate) max_tp_parked: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionAInf {
    pub(crate) satisfactions: FutureSatAInf,
    pub(crate) initialized: bool,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

impl MultiTemporal for BetaSatisfaction0 {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl MultiTemporal for BetaSatisfaction0Inf {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        vec![]
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfaction0 {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_0_b(self, tp, self.interval, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_0_b(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up_0_b(self, frontier_tp, state)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfaction0Inf {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        _obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    fn update(
        self: &mut Self,
        _obs_seq: &mut ObservationSequence,
        _relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        vec![]
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        CleanUp::Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }
}

impl MultiTemporal for BetaSatisfactionA {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl MultiTemporal for BetaSatisfactionAInf {
    fn wrapper_insert(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        self.insert_beta(tp, obs_seq)
    }

    fn wrapper_update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfactionA {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_a_b(self, tp, self.interval, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_a_b(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up_a_b(self, frontier_tp, state)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl OverlapFreeSequencesFuture for BetaSatisfactionAInf {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_a_inf(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        CleanUp::Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }
}

fn clean_up_0_b(
    betas: &mut BetaSatisfaction0,
    frontier_tp: usize,
    state: &mut TemporalStateCleanerSpecial,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.tp)
        } else {
            prev_min
        }
    }

    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;
    loop {
        if let Some(beta) = betas.satisfactions.get(running_index) {
            if beta.highest < frontier_tp {
                opt_up = Some(running_index);
            } else {
                break;
            }
        } else {
            break;
        }
        if running_index < betas.satisfactions.len() {
            running_index += 1
        } else {
            break;
        }
    }

    if let Some(up) = opt_up {
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions.drain(0..=up);
            betas.min_tp = _inner_new_min_tp(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            CleanUp::Keep
        }
    } else {
        CleanUp::Keep
    }
}

fn clean_up_a_b(
    betas: &mut BetaSatisfactionA,
    frontier_tp: usize,
    state: &mut TemporalStateCleanerSpecial,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&FutureSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.lowest_tp)
        } else {
            prev_min
        }
    }

    let mut running_index = 0usize;
    let mut opt_up: Option<usize> = None;

    loop {
        if let Some(beta) = betas.satisfactions.get_mut(running_index) {
            if beta.lowest_tp == beta.highest_tp {
                if beta.highest_tp < frontier_tp {
                    opt_up = Some(running_index);
                } else {
                    break;
                }
            } else {
                let lower_out = beta.lowest_tp < frontier_tp;
                let upper_out = beta.highest_tp < frontier_tp;

                if upper_out {
                    opt_up = Some(running_index);
                } else if !lower_out {
                    state.register_modified();
                    beta.lowest_tp = beta.highest_tp;
                    break;
                } else {
                    break;
                }
            }
        } else {
            break;
        }
        if running_index < betas.satisfactions.len() {
            running_index += 1
        } else {
            break;
        }
    }

    if let Some(up) = opt_up {
        if up + 1 == betas.satisfactions.len() {
            if betas.parked.is_empty() {
                state.register_remove();
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.clear();
                betas.min_tp = None;
                betas.max_tp = None;
                CleanUp::Keep
            }
        } else {
            let _ = betas.satisfactions.drain(..=up);
            betas.min_tp = _inner_new_min_tp(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            CleanUp::Keep
        }
    } else {
        CleanUp::Keep
    }
}
