use std::collections::BTreeSet;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future::variant_0_b::{insert_variant_0_b, once_insert_0_b, process_time_once_0_b, update_variant_0_b};
use crate::operators::data_structures::overlap_free_sequences::future::variant_0_inf::{insert_variant_0_inf, is_relevant_0_inf, once_insert_0_inf, process_time_once_0_inf, update_variant_0_inf};
use crate::operators::data_structures::overlap_free_sequences::future::variant_a_b::{insert_variant_a_b, is_relevant_a_b, once_insert_a_b, process_time_once_a_b, update_variant_a_b};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA};
use crate::operators::data_structures::shared_functionalities::max_tp;
use crate::timeunits::TimeInterval;

pub trait OverlapFreeSequencesFuture {
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn relevant(self: &mut Self, tp: usize) -> bool;
    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
}

pub fn init_overlap_free_future(interval: TimeInterval) -> Box<dyn OverlapFreeSequencesFuture> {
    //let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if !based_0 {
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
            //if interval.get_raw_start() == 0 { insert_variant_0_inf } else { insert_variant_a_inf }
            insert_variant_0_inf
        } else {
            insert_variant_0_b
        };

        let fn_time_process = if interval.is_infinite() {
            //if interval.get_raw_start() == 0 { process_time_once_0_inf } else { process_time_once_a_inf }
            process_time_once_0_inf
        } else {
            process_time_once_0_b
        };

        let fn_update_variant = if interval.is_infinite() {
            //if interval.get_raw_start() == 0 { update_variant_0_inf  } else { update_variant_a_inf }
            update_variant_0_inf
        } else {
            update_variant_0_b
        };

        let fn_insert = if interval.is_infinite() {
            //if interval.get_raw_start() == 0 { once_insert_0_inf } else { once_insert_a_inf }
            once_insert_0_inf
        } else {
            once_insert_0_b
        };

        let fn_relevant = if interval.get_raw_start() == 0 {
            is_relevant_0_inf
        } else {
            //is_relevant_a_inf
            is_relevant_0_inf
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

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        /*if interval.is_infinite() {
            if interval.get_raw_start() == 0 {
                //println!("cl");
                clean_up_0_infinite(self, frontier_tp)
            } else {
                clean_up_a_infinite(self, frontier_tp, interval, obs_seq)
            }
        } else {
            clean_up_0_b(self, frontier_tp, interval, obs_seq)
        }*/
        true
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

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        //println!(" {:?}", self);
        //clean_up_a_b(self, frontier_tp, interval, obs_seq)
        true
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }
}

fn clean_up_a_infinite(betas: &mut BetaSatisfaction0, _frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
    /*if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        //println!("Beta tp {:?}", beta.tp);
        if let Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
            //println!("  Beta ts {:?}", beta_ts);
            let lower_ts = beta_ts + interval.get_raw_start();
            //println!("  Lowest ts {:?}", lower_ts);
            if let Literal(start_tp) = obs_seq.associated_interval_ts_exact(lower_ts, lower_ts) {
                //println!("    Start tp {:?}", start_tp);
                if obs_seq.start_of_sequence(start_tp) {
                    //println!("      Start of Sequence");
                    //println!("\n@{frontier_tp} Beta: {:?}", beta);
                    //beta.tp = frontier_tp;
                    //beta.lowest = frontier_tp;
                    //println!("@{frontier_tp} Beta: {:?}\n", beta);
                } else {
                    // println!("      Not start of a sequence --------------------------------------------------------------")
                }
            } else {
                //println!("  No Lowest --------------------------------------------------------------");
            }
        } else {
            //println!("  No TS --------------------------------------------------------------");
        }
    }*/
    true
}