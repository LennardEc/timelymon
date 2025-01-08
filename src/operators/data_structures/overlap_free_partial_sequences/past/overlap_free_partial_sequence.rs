use std::cmp::{min, Ordering};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past::{variant_0_b, variant_0_inf, variant_a_b, variant_a_inf};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{ReducedPartialSequence, ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::shared_functionalities::min_tp;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};

pub trait OverlapFreePartialSequencesPast {
    fn insert_alpha(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
    fn min_tp(self: &mut Self) -> Option<usize>;
    fn contains_tp(self: &mut Self, tp: usize) -> bool;
}

pub trait SearchableSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

pub trait SearchableSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

impl Display for PastSatsA {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let str_tps = format!("{:?}", self.timepoints);
        let mut beta_sat_a = "Sat_a\n".to_string();
        for sat in self.beta_satisfactions_sat_a.clone() {
            beta_sat_a.push_str(&format!("{:?}\n", sat));
        }
        beta_sat_a.pop();

        let mut parked = "Parked\n".to_string();
        for sat in self.parked.clone() {
            parked.push_str(&format!("{:?}\n", sat));
        }
        parked.pop();

        write!(f, "{}", format!("{}\n{}\n{}", str_tps, beta_sat_a, parked))
    }
}

impl Display for PastSats0 {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let str_tps = format!("{:?}", self.timepoints);
        let mut beta_sat_a = "Sat_a\n".to_string();
        for sat in self.beta_satisfactions_sat_0.clone() {
            beta_sat_a.push_str(&format!("{:?}\n", sat));
        }
        beta_sat_a.pop();

        write!(f, "{}", format!("{}\n{}", str_tps, beta_sat_a))
    }
}


#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSats0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) beta_satisfactions_sat_0: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSatsA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) beta_satisfactions_sat_a: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SearchableSats0 for PastSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.beta_satisfactions_sat_0.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.beta_satisfactions_sat_0.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.beta_satisfactions_sat_0.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.beta_satisfactions_sat_0.binary_search_by(|x| { if x.tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }
}

impl SearchableSatsA for PastSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS A: {:?}", intervals);
        if self.beta_satisfactions_sat_a.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.beta_satisfactions_sat_a.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.beta_satisfactions_sat_a.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.beta_satisfactions_sat_a.binary_search_by(|x| { if x.current_tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }

    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS A: {:?}", intervals);
        if self.beta_satisfactions_sat_a.is_empty() {
            return None
        }

        //println!("relevant_sats_a_inf");

        let mut lower_op = None;
        match intervals {
            Intervals::Literal(lower) => {
                //println!("  Lit Lower {:?}", lower);
                for (ind, p) in self.beta_satisfactions_sat_a.iter().enumerate() {
                    //println!("   Index {:?} -> {:?}", ind, p);
                    let connect_tp = p.current_tp >= lower as usize || p.current_tp+1 == lower as usize;
                    let connect_seq = p.highest_seq >= lower as usize || p.highest_seq+1 == lower as usize;
                    //println!("    connect_tp {:?}   connect_seq {:?}", connect_tp, connect_seq);
                    if connect_tp || connect_seq {
                        //println!("     ind {ind}");
                        lower_op = Some(ind);
                        break
                    }
                }
            }
            Intervals::Interval(lower, _upper) => {
                //println!("  Int Lower {:?}", lower);
                for (ind, p) in self.beta_satisfactions_sat_a.iter().enumerate() {
                    //println!("   Index {:?} -> {:?}", ind, p);
                    let connect_tp = p.current_tp >= lower as usize || p.current_tp+1 == lower as usize;
                    let connect_seq = p.highest_seq >= lower as usize || p.highest_seq+1 == lower as usize;
                    //println!("    connect_tp {:?}   connect_seq {:?}", connect_tp, connect_seq);
                    if connect_tp || connect_seq {
                        //println!("     ind {ind}");
                        lower_op = Some(ind);
                        break
                    }
                }
            }
        }


        match lower_op {
            None => None,
            Some(l_id) => {
                //println!("Some({:?})", (l_id, self.beta_satisfactions_sat_a.len()));
                Some((l_id, self.beta_satisfactions_sat_a.len()))
            }
        }
    }

    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS PARKED: {:?}", intervals);
        if self.parked.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                //println!("Literal");
                let lower = if lower > 0 { (lower-1) as usize } else { lower as usize };
                match self.parked.binary_search_by(|x| { if x.current_tp < lower { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                //println!("Interval");
                let lower = if lower > 0 { (lower-1) as usize } else { lower as usize };
                let lower_index = match self.parked.binary_search_by(|x| { if x.current_tp < lower { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.parked.binary_search_by(|x| { if x.current_tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }

    fn relevant_sats_parked_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.parked.is_empty() {
            return None
        }

        //println!("relevant_sats_parked_a_inf");

        let mut lower_op = None;
        match intervals {
            Intervals::Literal(lower) => {
                //println!("  Lit Lower {:?}", lower);
                for (ind, p) in self.parked.iter().enumerate() {
                    //println!("   Index {:?} -> {:?}", ind, p);
                    let connect_tp = p.current_tp >= lower as usize || p.current_tp+1 == lower as usize;
                    let connect_seq = p.highest_seq >= lower as usize || p.highest_seq+1 == lower as usize;
                    //println!("    connect_tp {:?}   connect_seq {:?}", connect_tp, connect_seq);
                    if connect_tp || connect_seq {
                        //println!("     ind {ind}");
                        lower_op = Some(ind);
                        break
                    }
                }
            }
            Intervals::Interval(lower, _upper) => {
                //println!("  Int Lower {:?}", lower);
                for (ind, p) in self.parked.iter().enumerate() {
                    //println!("   Index {:?} -> {:?}", ind, p);
                    let connect_tp = p.current_tp >= lower as usize || p.current_tp+1 == lower as usize;
                    let connect_seq = p.highest_seq >= lower as usize || p.highest_seq+1 == lower as usize;
                    //println!("    connect_tp {:?}   connect_seq {:?}", connect_tp, connect_seq);
                    if connect_tp || connect_seq {
                        lower_op = Some(ind);
                        break
                    }
                }
            }
        }

        match lower_op {
            None => None,
            Some(l_id) => {
                Some((l_id, self.parked.len()))
            }
        }
    }
}

pub struct BetaAlphaSequence0 {
    pub(crate) satisfactions: ReducedPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSats0>,
    pub(crate) interval: TimeInterval,

    beta_variant: fn(&mut BetaAlphaSequence0, Valuation, usize, &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>),
    alpha_variant: fn(&mut BetaAlphaSequence0, usize, &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>,
    time_variant: fn(&mut BetaAlphaSequence0, &mut ObservationSequence, Range<usize>, usize) -> Vec<(Valuation, Vec<Range<usize>>)>,

    clean_up: fn(&mut BetaAlphaSequence0, usize, &mut ObservationSequence) -> bool,
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequence0 {
    fn insert_alpha(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        (self.alpha_variant)(self, tp, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        (self.beta_variant)(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        (self.time_variant)(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool{
        (self.clean_up)(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_0.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.tp)) } else { minimum = Some(sat.tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool {
        self.satisfactions.contains(tp)
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: ReducedPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, PastSatsA>,
    pub(crate) interval: TimeInterval,

    beta_variant: fn(&mut BetaAlphaSequenceA, Valuation, usize, &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>),
    alpha_variant: fn(&mut BetaAlphaSequenceA, usize, &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>,
    time_variant: fn(&mut BetaAlphaSequenceA, &mut ObservationSequence, Range<usize>, usize) -> Vec<(Valuation, Vec<Range<usize>>)>,

    clean_up: fn(&mut BetaAlphaSequenceA, usize, &mut ObservationSequence) -> bool,
}

impl OverlapFreePartialSequencesPast for BetaAlphaSequenceA {
    fn insert_alpha(self: &mut Self, tp: usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
        (self.alpha_variant)(self, tp, obs_seq)
    }

    fn insert_beta(self: &mut Self, tuple: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
        (self.beta_variant)(self, tuple, tp, obs_seq)
    }

    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
        (self.time_variant)(self, obs_seq, relevant_range, tp)
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool{
        (self.clean_up)(self, frontier_tp, obs_seq)
    }

    fn min_tp(self: &mut Self) -> Option<usize> {
        let mut minimum = None;
        for (_, past) in self.subscribers.iter() {
            if let Some(sat) = past.beta_satisfactions_sat_a.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.prev_tp)) } else { minimum = Some(sat.prev_tp) }
            }

            if let Some(sat) = past.parked.get(0) {
                if let Some(m) = minimum { minimum = Some(min(m, sat.current_tp)) } else { minimum = Some(sat.current_tp) }
            }
        }
        minimum
    }

    fn contains_tp(self: &mut Self, tp: usize) -> bool {
        self.satisfactions.contains(tp)
    }
}

pub fn init_overlap_free_partial_past(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesPast> {
    let is_infinite = interval.is_infinite();
    let based_0 = interval.get_raw_start() == 0;

    if based_0 {
        let abs0 = if is_infinite {
            BetaAlphaSequence0 {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
                beta_variant: variant_0_inf::insert_beta_variant,
                alpha_variant: variant_0_inf::insert_alpha_variant,
                time_variant: variant_0_inf::update_time_variant,
                clean_up: variant_0_inf::clean_up,
            }
        } else {
            BetaAlphaSequence0 {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
                beta_variant: variant_0_b::insert_beta_variant,
                alpha_variant: variant_0_b::insert_alpha_variant,
                time_variant: variant_0_b::update_time_variant,
                clean_up: variant_0_b::clean_up,
            }
        };
        Box::new(abs0)
    } else {
        let abs_a = if is_infinite {
            BetaAlphaSequenceA {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
                beta_variant: variant_a_inf::insert_beta_variant,
                alpha_variant: variant_a_inf::insert_alpha_variant,
                time_variant: variant_a_inf::update_time_variant,
                clean_up: variant_a_inf::clean_up,
            }
        } else {
            BetaAlphaSequenceA {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,

                beta_variant: variant_a_b::insert_beta_variant,
                alpha_variant: variant_a_b::insert_alpha_variant,
                time_variant: variant_a_b::update_time_variant,
                clean_up: variant_a_b::clean_up,
            }
        };
        Box::new(abs_a)
    }
}