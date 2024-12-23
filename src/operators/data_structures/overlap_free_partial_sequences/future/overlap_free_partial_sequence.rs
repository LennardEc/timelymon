use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fmt::{Debug, Display, Formatter};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future::{variant_0_b, variant_0_inf, variant_a_b};
use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedPartialSequence, ReducedSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, Valuation};

pub trait OverlapFreePartialSequencesFuture {
    fn insert_alpha(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn insert_beta(self: &mut Self, tuple: Valuation, tp:usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>);
    fn insert_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)>;
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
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

impl Display for FutureSatsA {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let str_tps = format!("{:?}", self.timepoints);
        let mut beta_sat_a = "Sat_a\n".to_string();
        for sat in self.satisfactions_sat_a.clone() {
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

impl Display for FutureSats0 {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let str_tps = format!("{:?}", self.timepoints);
        let mut beta_sat_a = "Sat_a\n".to_string();
        for sat in self.satisfactions_sat_0.clone() {
            beta_sat_a.push_str(&format!("{:?}\n", sat));
        }
        beta_sat_a.pop();

        write!(f, "{}", format!("{}\n{}", str_tps, beta_sat_a))
    }
}


#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSats0 {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_0: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSatsA {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SearchableSats0 for FutureSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions_sat_0.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions_sat_0.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions_sat_0.binary_search_by(|x| { if x.tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions_sat_0.binary_search_by(|x| { if x.tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }
}

impl SearchableSatsA for FutureSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS A: {:?}", intervals);
        if self.satisfactions_sat_a.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions_sat_a.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions_sat_a.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions_sat_a.binary_search_by(|x| { if x.current_tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }

    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS A: {:?}", intervals);
        if self.satisfactions_sat_a.is_empty() {
            return None
        }

        //println!("relevant_sats_a_inf");

        let mut lower_op = None;
        match intervals {
            Intervals::Literal(lower) => {
                //println!("  Lit Lower {:?}", lower);
                for (ind, p) in self.satisfactions_sat_a.iter().enumerate() {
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
                for (ind, p) in self.satisfactions_sat_a.iter().enumerate() {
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
                Some((l_id, self.satisfactions_sat_a.len()))
            }
        }
    }

    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        //println!("RELEVANT SATS PARKED: {:?}", intervals);
        if self.parked.is_empty() {
            return None
        }

        if let Intervals::Interval(lower, upper) = intervals {
            let mut lower_ind_opt = None;
            let mut upper_ind_opt = None;

            let lower = lower as usize;
            for (index, x) in self.parked.iter().enumerate() {
                if x.prev_tp >= lower || x.current_tp >= lower  {
                    lower_ind_opt = Some(index);
                    break
                }
            }

            let upper = upper as usize;
            for (index, x) in self.parked.iter().enumerate().rev() {
                if upper >= x.current_tp || upper >= x.prev_tp {
                    upper_ind_opt = Some(index);
                    break
                }
            }

            match (lower_ind_opt, upper_ind_opt) {
                (None, None) => None,
                (None, Some(x)) => Some((x, x)),
                (Some(x), None) => Some((x, x)),
                (Some(lower_index), Some(upper_index)) => {
                    if !(lower_index >= self.parked.len() || lower_index > upper_index) {
                        Some((lower_index, upper_index))
                    } else { None }
                }
            }
        } else { None }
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
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSats0>,
    pub(crate) interval: TimeInterval,

    beta_variant: fn(&mut BetaAlphaSequence0, Valuation, usize, &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>),
    alpha_variant: fn(&mut BetaAlphaSequence0, usize, &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>,
    time_variant: fn(&mut BetaAlphaSequence0, &mut ObservationSequence, Range<usize>, usize) -> Vec<(Valuation, Vec<Range<usize>>)>,

    clean_up: fn(&mut BetaAlphaSequence0, usize, &mut ObservationSequence) -> bool,
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequence0 {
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

    fn contains_tp(self: &mut Self, tp: usize) -> bool {
        self.satisfactions.contains(tp)
    }
}

pub struct BetaAlphaSequenceA {
    pub(crate) satisfactions: ReducedPartialSequence,
    pub(crate) subscribers: HashMap<Vec<Constant>, FutureSatsA>,
    pub(crate) interval: TimeInterval,

    beta_variant: fn(&mut BetaAlphaSequenceA, Valuation, usize, &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>),
    alpha_variant: fn(&mut BetaAlphaSequenceA, usize, &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)>,
    time_variant: fn(&mut BetaAlphaSequenceA, &mut ObservationSequence, Range<usize>, usize) -> Vec<(Valuation, Vec<Range<usize>>)>,

    clean_up: fn(&mut BetaAlphaSequenceA, usize, &mut ObservationSequence) -> bool,
}

impl OverlapFreePartialSequencesFuture for BetaAlphaSequenceA {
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

    fn contains_tp(self: &mut Self, tp: usize) -> bool {
        self.satisfactions.contains(tp)
    }
}

pub fn init_overlap_free_partial_future(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
    if interval.is_infinite() {
        Box::new(BetaAlphaSequence0 {
            satisfactions: ReducedPartialSequence::empty(),
            subscribers: HashMap::new(),
            interval,
            beta_variant: variant_0_inf::insert_beta_variant,
            alpha_variant: variant_0_inf::insert_alpha_variant,
            time_variant: variant_0_inf::update_time_variant,
            clean_up: variant_0_inf::clean_up,
        })
    } else {
        if interval.get_raw_start() == 0 {
            Box::new(BetaAlphaSequence0 {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,
                beta_variant: variant_0_b::insert_beta_variant,
                alpha_variant: variant_0_b::insert_alpha_variant,
                time_variant: variant_0_b::update_time_variant,
                clean_up: variant_0_b::clean_up,
            })
        } else {
            Box::new(BetaAlphaSequenceA {
                satisfactions: ReducedPartialSequence::empty(),
                subscribers: HashMap::new(),
                interval,

                beta_variant: variant_a_b::insert_beta_variant,
                alpha_variant: variant_a_b::insert_alpha_variant,
                time_variant: variant_a_b::update_time_variant,
                clean_up: variant_a_b::clean_up,
            })
        }
    }
}

/*pub fn init_overlap_free_partial_future(interval: TimeInterval) -> Box<dyn OverlapFreePartialSequencesFuture> {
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
}*/