use std::collections::BTreeSet;
use std::hash::Hash;
use std::ops::Range;
use crate::building_blocks::temporal_state_cleaner::TemporalStateCleaner;
use crate::operators::data_structures::observation_sequence::{find_index_tp, find_index_tp_with_upper, InfinityIntervals, ObservationSequence};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_b::{insert_variant_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_0_inf::{insert_variant_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_b::{insert_variant_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::past_once::variant_a_inf::{insert_variant_a_inf, update_variant_a_inf};
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general;
use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{prev_general_insert, prev_general_update};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::temporal_inner_join;
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0, PastSatA, PrevSatA, TemporalSatisfactionSequence};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::parser::formula_syntax_tree::Constant::Int;
use crate::timeunits::TimeInterval;
use crate::types::{MultiTemporal, TransmissionRange, Valuation};

pub trait OverlapFreeSequencesPast {
    fn insert_beta(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut TemporalStateCleaner, val: Valuation) -> CleanUp;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
    fn printer(self: &mut Self);
}

pub fn init_overlap_free_past_once_multi(interval: TimeInterval) -> Box<dyn MultiTemporal> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;
    if !based_0 && ! is_infinite {
        Box::new(BetaSatisfactionA {
            timepoints: BTreeSet::new(), satisfactions_sat_a: Vec::new(),
            parked: Vec::new(), min_tp: None, max_tp: None,
            min_tp_parked: None,
            max_tp_parked: None,
            interval
        })
    } else {
        if is_infinite {
            if based_0 {
                Box::new(BetaSatisfaction0Inf {
                    timepoints: BTreeSet::new(),
                    satisfactions_sat_0: PastSat0 { tp: 0, lowest: 0, highest: 0, init: false, },
                    min_tp: None, max_tp: None
                })
            } else {
                Box::new(BetaSatisfactionAInf {
                    timepoints: BTreeSet::new(), satisfactions_sat_0: Vec::new(),
                    min_tp: None, max_tp: None, interval
                })
            }
        } else {
            Box::new(BetaSatisfaction0 {
                timepoints: BTreeSet::new(), satisfactions_sat_0: Vec::new(),
                min_tp: None, max_tp: None, interval,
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

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, _state: &mut TemporalStateCleaner, _x: Valuation) -> CleanUp {
        self.timepoints.retain(|tp| tp > &frontier_tp);
        variant_general::clean_up(self, frontier_tp)
    }

    fn set_max_tp(self: &mut Self, _max_tp: usize) {  }

    fn min_tp(self: &mut Self) -> Option<usize> { None }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) { (0,0,1) }

    fn printer(self: &mut Self) {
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
    pub(crate) min_tp_parked: Option<usize>,
    pub(crate) max_tp_parked: Option<usize>,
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

        let mut casted_data = inner_cast(&self.satisfactions_sat_0);
        let tp_min = self.min_tp.unwrap();
        let tp_max = self.max_tp.unwrap();

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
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
        let tp_min = self.min_tp.unwrap();
        let tp_max = self.max_tp.unwrap();

        temporal_inner_join(&mut casted_data, tp_min, tp_max, ranges)
    }

    fn set_max_tp_into(self: &mut Self, max_tp: usize) {
        self.set_max_tp(max_tp)
    }

    fn clean_up(self: &mut Self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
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

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut TemporalStateCleaner, _val: Valuation) -> CleanUp {
        self.timepoints.retain(|tp| tp > &frontier_tp);
        clean_up_0_b(self, frontier_tp, self.interval, obs_seq, state)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_0.get(0) { Some(beta.tp) } else { None } }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) { (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), self.satisfactions_sat_0.len()) }

    fn printer(self: &mut Self) {
        todo!()
    }
}

impl OverlapFreeSequencesPast for BetaSatisfaction0Inf {
    fn insert_beta(self: &mut Self, tp: usize, _obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    fn update(self: &mut Self, _obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_0_inf(self, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, _state: &mut TemporalStateCleaner, _x: Valuation) -> CleanUp {
        self.timepoints.retain(|tp| tp > &frontier_tp);
        Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { Some(self.satisfactions_sat_0.tp) }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) { (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), 1) }

    fn printer(self: &mut Self) {
        todo!()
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

    fn clean_up(self: &mut Self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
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

    fn clean_up(self: &mut Self, _frontier_tp: usize, _obs_seq: &mut ObservationSequence) -> bool {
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

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence, state: &mut TemporalStateCleaner, val: Valuation) -> CleanUp {
        self.timepoints.retain(|tp| tp > &frontier_tp);
        clean_up_a_b(self, frontier_tp, self.interval, obs_seq, state, val)
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_a.get(0) { Some(beta.lowest_tp) } else { None } }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) { (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), self.satisfactions_sat_a.len()) }

    fn printer(self: &mut Self) {
        println!("Val {:?}", self.satisfactions_sat_a)
    }
}

impl OverlapFreeSequencesPast for BetaSatisfactionAInf {
    fn insert_beta(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs_seq)
    }

    fn update(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        update_variant_a_inf(self, self.interval, obs_seq, relevant_tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, _obs_seq: &mut ObservationSequence, _state: &mut TemporalStateCleaner, _x: Valuation) -> CleanUp {
        self.timepoints.retain(|tp| tp > &frontier_tp); Keep
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }

    fn min_tp(self: &mut Self) -> Option<usize> { if let Some(beta) = self.satisfactions_sat_0.get(0) { Some(beta.lowest) } else { None } }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) { (self.min_tp.unwrap_or(0), self.max_tp.unwrap_or(0), self.satisfactions_sat_0.len())}

    fn printer(self: &mut Self) {
        todo!()
    }
}


fn clean_up_0_b(betas: &mut BetaSatisfaction0, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence, state: &mut TemporalStateCleaner) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSat0>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.tp) } else { prev_min }
    }
    fn _extract_ts(ii: InfinityIntervals) -> usize {
        if let InfinityIntervals::Literal(_, ts) = ii { ts } else { panic!("Index is not literal, shouldn't happen") }
    }

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts = _extract_ts(obs_seq.observations[frontier_ind]);

    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(beta) = betas.satisfactions_sat_0.get(running_index) {
            // check min of obsseq and if beta.tp is smaller, remove and go to next one
            if beta.tp > frontier_tp { break }
            let beta_ts = _extract_ts(obs_seq.observations[find_index_tp_with_upper(&obs_seq.observations, frontier_ind, beta.tp)]);
            if beta_ts + interval.get_raw_start() < frontier_ts { up_opt = Some(running_index); } else { break }
        } else { break }
        if running_index < betas.satisfactions_sat_0.len() { running_index += 1 } else { break }
    }

    if let Some(up) = up_opt {
        //println!("==================> {frontier_tp} ==> Some up {:?}", up);
        if up+1 == betas.satisfactions_sat_0.len() {
            //state.register_remove();
            CleanUp::CleanUp
        } else {
            let _ = betas.satisfactions_sat_0.drain(..=up);
            //state.register_modified();
            betas.min_tp = _inner_new_min_tp(betas.satisfactions_sat_0.first(), betas.min_tp);
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);
            Keep
        }
    } else { /*state.register_nothing(); */ Keep }
}

fn clean_up_a_b(betas: &mut BetaSatisfactionA, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence, state: &mut TemporalStateCleaner, val: Valuation) -> CleanUp {
    fn _inner_new_min_tp(fst: Option<&PastSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.lowest_tp) } else { prev_min }
    }
    fn _extract_ts(ii: InfinityIntervals) -> usize {
        if let InfinityIntervals::Literal(_, ts) = ii { ts } else { panic!("Index is not literal, shouldn't happen") }
    }

    if val == vec![Int(409009077), Int(1)] { println!("Tp {}\n {:?}", frontier_tp, betas.satisfactions_sat_a); }

    let frontier_ind = find_index_tp(&obs_seq.observations, frontier_tp);
    let frontier_ts = _extract_ts(obs_seq.observations[frontier_ind]);

    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    //println!("Beta {:?}", betas.satisfactions_sat_a);
    loop {
        if let Some(beta) = betas.satisfactions_sat_a.get_mut(running_index) {
            if beta.lowest_tp > frontier_tp { break }
            //println!("Front tp {:?}\nBeta tp {:?}\nFrontier ind {:?}\nObs {:?}", frontier_tp, beta.highest_tp, frontier_ind, obs_seq.observations);
            if beta.lowest_tp == beta.highest_tp {
                let beta_ts = _extract_ts(obs_seq.observations[find_index_tp_with_upper(&obs_seq.observations, frontier_ind, beta.lowest_tp)]);
                if beta_ts + interval.get_raw_start() < frontier_ts { up_opt = Some(running_index); } else { break }
            } else {
                let beta_low_ts = _extract_ts(obs_seq.observations[find_index_tp_with_upper(&obs_seq.observations, frontier_ind, beta.lowest_tp)]);
                let beta_up_ts = _extract_ts(obs_seq.observations[find_index_tp_with_upper(&obs_seq.observations, frontier_ind, beta.highest_tp)]);

                let lower_out = beta_low_ts + interval.get_raw_start() < frontier_ts;
                let upper_out = beta_up_ts + interval.get_raw_start() < frontier_ts;

                if lower_out && upper_out {
                    up_opt = Some(running_index);
                } else if lower_out {
                    //state.register_modified();
                    beta.lowest_tp = beta.highest_tp;
                    if val == vec![Int(409009077), Int(1)] { println!("Edited"); }
                    break
                } else {
                    break
                }
            }
        } else { break }
        if running_index < betas.satisfactions_sat_a.len() { running_index += 1 } else { break }
    }

    if let Some(up) = up_opt {
        let x = if up + 1 == betas.satisfactions_sat_a.len() {
            if betas.parked.is_empty() {
                //state.register_remove();
                CleanUp::CleanUp
            } else {
                let _ = betas.satisfactions_sat_a.clear();
                betas.min_tp = None;
                betas.max_tp = None;
                Keep
            }
        } else {
            let _ = betas.satisfactions_sat_a.drain(..=up);
            betas.min_tp = _inner_new_min_tp(betas.satisfactions_sat_a.first(), betas.min_tp);
            //state.register_modified();
            let (n_min, n_max, n_n) = betas.min_max_len();
            state.insert_range(n_min, n_max, n_n);

            Keep
        };
        if val == vec![Int(409009077), Int(1)] { println!("Verdict {:?}", x); }
        x
    } else { Keep }
}