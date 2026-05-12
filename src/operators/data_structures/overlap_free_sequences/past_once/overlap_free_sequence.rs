use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::operators::data_structures::observation_sequence::{
    find_index_tp, find_index_tp_with_upper, InfinityIntervals, ObservationSequence,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_b::{
    insert_variant_0_b, update_variant_0_b,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_inf::{
    insert_variant_0_inf, update_variant_0_inf,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b::{
    insert_variant_a_b, update_variant_a_b,
};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_inf::{
    insert_variant_a_inf, update_variant_a_inf,
};
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{
    prev_general_insert, prev_general_update,
};
use crate::operators::data_structures::overlap_free_sequences::types::{
    PastSat0, PastSatA, PastSatAInf, PrevSatA,
};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::MultiTemporal;
use std::hash::Hash;
use std::ops::Range;

pub trait OverlapFreeSequencesPast {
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
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
}

pub fn init_overlap_free_past_once_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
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

pub fn init_overlap_free_past_once(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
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

pub fn init_overlap_free_past_prev_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    Box::new(PrevSatisfactionsGeneral {
        satisfactions: vec![],
        parked: vec![],
        interval: interval,
    })
}

pub fn init_overlap_free_past_prev(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesPast> {
    Box::new(PrevSatisfactionsGeneral {
        satisfactions: vec![],
        parked: vec![],
        interval,
    })
}

pub struct PrevSatisfactionsGeneral {
    pub(crate) satisfactions: Vec<PrevSatA>,
    pub(crate) parked: Vec<usize>,
    pub(crate) interval: TimeInterval,
}

impl MultiTemporal for PrevSatisfactionsGeneral {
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

    fn wrapper_set_max_tp(self: &mut Self, _max_ts: usize) {}
}

impl OverlapFreeSequencesPast for PrevSatisfactionsGeneral {
    fn insert_beta(
        self: &mut Self,
        tp: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Vec<Range<usize>> {
        prev_general_insert(self, tp, self.interval, obs_seq)
    }

    fn update(
        self: &mut Self,
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        prev_general_update(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        variant_general::clean_up(self, frontier_tp, state)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {}

    fn min_tp(self: &mut Self) -> Option<usize> {
        None
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (0, 0, 1)
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction0Inf {
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) initialized: bool,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionAInf {
    pub(crate) satisfactions: PastSatAInf,
    pub(crate) initialized: bool,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) interval: TimeInterval,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfactionA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
    pub(crate) min_tp_parked: Option<usize>,
    pub(crate) max_tp_parked: Option<usize>,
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
        obs_seq: &mut ObservationSequence,
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        self.update(obs_seq, relevant_tp)
    }

    fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }
}

impl OverlapFreeSequencesPast for BetaSatisfaction0 {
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
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up_0_b(self, frontier_tp, self.interval, obs_seq, state)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if let Some(beta) = self.satisfactions.get(0) {
            Some(beta.tp)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl OverlapFreeSequencesPast for BetaSatisfaction0Inf {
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
        relevant_tp: Range<usize>,
    ) -> Vec<Range<usize>> {
        update_variant_0_inf(self, relevant_tp)
    }

    fn clean_up(
        self: &mut Self,
        _frontier_tp: usize,
        _obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if self.initialized {
            Some(self.lowest)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        if self.initialized {
            (self.lowest, self.highest, 1)
        } else {
            (0, 0, 1)
        }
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

impl OverlapFreeSequencesPast for BetaSatisfactionA {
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
        obs_seq: &mut ObservationSequence,
        state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        clean_up_a_b(self, frontier_tp, self.interval, obs_seq, state)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if let Some(beta) = self.satisfactions.get(0) {
            Some(beta.lowest_tp)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (
            self.min_tp.unwrap_or(0),
            self.max_tp.unwrap_or(0),
            self.satisfactions.len(),
        )
    }
}

impl OverlapFreeSequencesPast for BetaSatisfactionAInf {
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
        _obs_seq: &mut ObservationSequence,
        _state: &mut TemporalStateCleanerSpecial,
    ) -> CleanUp {
        Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        if self.initialized {
            Some(self.satisfactions.tp)
        } else {
            None
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1)
    }
}

fn clean_up_0_b(
    betas: &mut BetaSatisfaction0,
    frontier_tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    state: &mut TemporalStateCleanerSpecial,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.tp)
        } else {
            prev_min
        }
    }
    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts_opt = _extract_ts(obs_seq.observations[frontier_ind]);
    if frontier_ts_opt.is_none() || frontier_ts_opt.unwrap() < interval.get_raw_end() {
        state.register_nothing();
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;

    // todo screams for binary search on betas.satisfactions
    loop {
        if let Some(beta) = betas.satisfactions.get(running_index) {
            if beta.tp > frontier_tp {
                break;
            }
            let beta_ts = _extract_ts(
                obs_seq.observations
                    [find_index_tp_with_upper(&obs_seq.observations, frontier_ind, beta.tp)],
            )
            .unwrap();
            if beta_ts + interval.get_raw_end() < frontier_ts {
                up_opt = Some(running_index);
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

    if let Some(up) = up_opt {
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions.drain(..=up);
            state.register_modified();
            betas.min_tp = _inner_new_min_tp(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            Keep
        }
    } else {
        state.register_nothing();
        Keep
    }
}

fn clean_up_a_b(
    betas: &mut BetaSatisfactionA,
    frontier_tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    state: &mut TemporalStateCleanerSpecial,
) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst {
            min_tp(prev_min, fs.lowest_tp)
        } else {
            prev_min
        }
    }
    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts_opt = _extract_ts(obs_seq.observations[frontier_ind]);
    if frontier_ts_opt.is_none() || frontier_ts_opt.unwrap() < interval.get_raw_end() {
        state.register_nothing();
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(beta) = betas.satisfactions.get_mut(running_index) {
            if beta.lowest_tp > frontier_tp {
                break;
            }
            if beta.lowest_tp == beta.highest_tp {
                let beta_ts = _extract_ts(
                    obs_seq.observations[find_index_tp_with_upper(
                        &obs_seq.observations,
                        frontier_ind,
                        beta.lowest_tp,
                    )],
                )
                .unwrap();
                if beta_ts + interval.get_raw_end() < frontier_ts {
                    up_opt = Some(running_index);
                } else {
                    break;
                }
            } else {
                let beta_low_ts = _extract_ts(
                    obs_seq.observations[find_index_tp_with_upper(
                        &obs_seq.observations,
                        frontier_ind,
                        beta.lowest_tp,
                    )],
                )
                .unwrap();
                let beta_up_ts = _extract_ts(
                    obs_seq.observations[find_index_tp_with_upper(
                        &obs_seq.observations,
                        frontier_ind,
                        beta.highest_tp,
                    )],
                )
                .unwrap();

                let lower_out = beta_low_ts + interval.get_raw_end() < frontier_ts;
                let upper_out = beta_up_ts + interval.get_raw_end() < frontier_ts;

                if lower_out && upper_out {
                    up_opt = Some(running_index);
                } else if lower_out {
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

    if let Some(up) = up_opt {
        if up + 1 == betas.satisfactions.len() {
            state.register_remove();
            if betas.parked.is_empty() {
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions.clear();
                betas.min_tp = None;
                betas.max_tp = None;
                Keep
            }
        } else {
            let _ = betas.satisfactions.drain(..=up);
            betas.min_tp = _inner_new_min_tp(betas.satisfactions.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            state.register_modified();
            Keep
        }
    } else {
        state.register_nothing();
        Keep
    }
}
