use std::cmp::Ordering;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::types::Intervals;

pub trait SearchableSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

pub trait SearchableSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
    fn relevant_sats_parked_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)>;
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSats0 {
    pub(crate) satisfactions: Vec<FutureSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct FutureSatsA {
    pub(crate) satisfactions: Vec<FutureSatA>,
    pub(crate) parked: Vec<FutureSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SearchableSats0 for FutureSats0 {
    fn relevant_sats_0_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() {
            return None
        }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions.binary_search_by(|x| { if x.tp < lower { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions.binary_search_by(|x| { if x.tp > upper { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }
}

impl SearchableSatsA for FutureSatsA {
    fn relevant_sats_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }

        match intervals {
            Intervals::Literal(lower) => {
                match self.satisfactions.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => Some((idx, idx))
                }
            }
            Intervals::Interval(lower, upper) => {
                let lower_index = match self.satisfactions.binary_search_by(|x| { if x.current_tp < lower as usize { Ordering::Less } else { Ordering::Greater } }) {
                    Ok(idx) | Err(idx) => idx
                };

                let upper_index = match self.satisfactions.binary_search_by(|x| { if x.current_tp > upper as usize { Ordering::Greater } else { Ordering::Less } }) {
                    Ok(idx) | Err(idx) => idx
                };
                Some((lower_index, upper_index))
            }
        }
    }

    fn relevant_sats_a_inf(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.satisfactions.is_empty() { return None }

        let mut lower_op = None;
        let lower = intervals.minimum_of();
        for (ind, p) in self.satisfactions.iter().enumerate() {
            let connect_tp = p.current_tp >= lower || p.current_tp+1 == lower;
            let connect_seq = p.highest_seq >= lower || p.highest_seq+1 == lower;
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break
            }
        }

        if let Some(l_id) = lower_op { Some((l_id, self.satisfactions.len())) } else { None }
    }

    fn relevant_sats_parked_a_b(self: &mut Self, intervals: Intervals) -> Option<(usize, usize)> {
        if self.parked.is_empty() {
            return None
        }

        if let Intervals::Interval(lower, upper) = intervals {
            let mut lower_ind_opt = None;
            let mut upper_ind_opt = None;

            let lower = lower;
            for (index, x) in self.parked.iter().enumerate() {
                if x.prev_tp >= lower || x.current_tp >= lower  {
                    lower_ind_opt = Some(index);
                    break
                }
            }

            let upper = upper;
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
        if self.parked.is_empty() { return None }

        let mut lower_op = None;
        let lower = intervals.minimum_of();
        for (ind, p) in self.parked.iter().enumerate() {
            let connect_tp = p.current_tp >= lower || p.current_tp+1 == lower;
            let connect_seq = p.highest_seq >= lower || p.highest_seq+1 == lower;
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break
            }
        }

        if let Some(l_id) = lower_op { Some((l_id, self.parked.len())) } else { None }
    }
}