use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use operators::data_structures::observation_sequence::ObservationSequence;
use operators::data_structures::overlap_free_partial_sequences::ReducedPartialSequence::{ReducedPartialSequence, ReducedSatisfactionDs};
use operators::data_structures::overlap_free_partial_sequences::types::Sat;
use parser::formula_syntax_tree::Constant;
use timeunits::TimeInterval;
use types::{Intervals, Valuation};

pub trait OverlapFreePartialSequencesPast {
    fn insert_empty_alpha(self: &mut Self, tp:usize);
    fn insert_alpha(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_empty_beta(self: &mut Self, tp:usize);
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn insert_time(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn relevant(self: &mut Self, tp: usize) -> bool;
    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
    fn contains_tp(self: &mut Self, tp: usize) -> bool;
}

pub trait SearchableSats {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct Sats {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) beta_satisfactions_sat: Vec<Sat>,
    pub(crate) parked: Vec<Sat>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SearchableSats for Sats {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.beta_satisfactions_sat.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.beta_satisfactions_sat.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                   Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.beta_satisfactions_sat.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.beta_satisfactions_sat.binary_search_by(|x| { if x.tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }
}


#[derive(Clone)]//, Eq, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaAlphaSequence {
    pub(crate) satisfactions: ReducedPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, Sats>,
    pub(crate) interval: TimeInterval,


    /*insert_variant: fn(&mut BetaAlphaSequence, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaAlphaSequence, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaAlphaSequence, usize, usize, usize, bool) -> Vec<Range<usize>>,
    relevant: fn(&mut BetaAlphaSequence, usize) -> bool,
    update_variant: fn(&mut BetaAlphaSequence, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,*/
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence {
    fn insert_empty_alpha(self: &mut Self, tp: usize) {
        todo!()
    }

    fn insert_alpha(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        todo!()
    }

    fn insert_empty_beta(self: &mut Self, tp: usize) {
        todo!()
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        todo!()
    }

    fn insert_time(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>) -> Vec<(Valuation, Vec<Range<usize>>)> {
        todo!()
    }

    fn relevant(self: &mut Self, tp: usize) -> bool {
        todo!()
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        todo!()
    }

    fn set_max_tp(self: &mut Self, max_tp: usize) {
        todo!()
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool {
        self.satisfactions.contains(tp)
    }
}

pub fn init_overlap_free_partial_past(interval: TimeInterval) -> BetaAlphaSequence {
    BetaAlphaSequence {
        satisfactions: ReducedPartialSequence::empty(true),
        subscribers: HashMap::new(),
        interval,
    }
}