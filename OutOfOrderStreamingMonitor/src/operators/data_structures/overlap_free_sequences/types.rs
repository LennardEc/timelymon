use std::cmp::Ordering;
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::types::TransmissionRange;


#[derive(Hash, Eq, Clone, Debug)]
pub struct FutureSatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl FutureSatA {
    pub fn new(tup: (usize, usize, usize, bool)) -> FutureSatA {
        FutureSatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for FutureSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.highest_tp == &other.highest_tp && &self.lowest_tp == &other.lowest_tp
    }
}

impl PartialOrd<Self> for FutureSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for FutureSatA {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}


#[derive(Hash, Eq, Clone, Debug)]
pub struct FutureSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize
}

impl FutureSat0 {
    pub fn new(tup: (usize, usize, usize)) -> FutureSat0 {
        FutureSat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2
        }
    }
}

impl PartialEq<Self> for FutureSat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for FutureSat0 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for FutureSat0 {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

#[derive(Hash, Eq, Clone, Debug)]
pub struct PrevSatA {
    pub(crate) tp: usize,
    pub(crate) highest: usize,
}

impl PrevSatA {
    pub fn new(tup: (usize, usize)) -> PrevSatA {
        PrevSatA {
            tp: tup.0,
            highest: tup.1
        }
    }
}

impl PartialEq<Self> for PrevSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for PrevSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for PrevSatA {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}



#[derive(Hash, Eq, Clone, Debug)]
pub struct PastSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool // should be removed
}

impl PastSat0 {
    pub fn new(tup: (usize, usize, usize, bool)) -> PastSat0 {
        PastSat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for PastSat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for PastSat0 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for PastSat0 {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}


#[derive(Hash, Eq, Clone, Debug)]
pub struct PastSatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl PastSatA {
    pub fn new(tup: (usize, usize, usize, bool)) -> PastSatA {
        PastSatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for PastSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.highest_tp == &other.highest_tp && &self.lowest_tp == &other.lowest_tp
    }
}

impl PartialOrd<Self> for PastSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for PastSatA {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.highest_tp;
        let other_tp = &other.highest_tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

#[derive(Hash, Eq, Clone, Debug)]
pub struct NextSat {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
}

impl NextSat {
    pub fn new(tup: (usize, usize)) -> NextSat {
        NextSat {
            tp: tup.0,
            lowest: tup.1
        }
    }
}

impl PartialEq<Self> for NextSat {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for NextSat {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for NextSat {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

pub trait TemporalSatisfactionSequence {
    fn insert_beta_into(self: &mut Self, tp:usize, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update_time(self: &mut Self, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn set_max_tp_into(self: &mut Self, max_tp: usize);
    fn clean_up(self: &mut Self, frontier_tp: usize, obs_seq: &mut ObservationSequence) -> bool;
}