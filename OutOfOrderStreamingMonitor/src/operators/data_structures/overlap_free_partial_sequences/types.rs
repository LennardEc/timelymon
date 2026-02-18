use std::cmp::Ordering;
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatBounds};

#[derive(Hash, Eq, Clone, Debug)]
pub struct PastSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest_seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_seq: usize,
    pub(crate) highest_out: usize,
    pub(crate) init: bool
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



#[derive(Hash, Eq, Clone, Debug, Copy)]
pub struct PastSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) lowest_seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_seq: usize,
    pub(crate) highest_out: usize,
    pub(crate) init: bool
}

impl PartialEq<Self> for PastSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp && &self.prev_tp == &other.prev_tp && &self.lowest_seq == &other.lowest_seq && &self.lowest_out == &other.lowest_out && &self.highest_out == &other.highest_out && &self.highest_seq == &other.highest_seq && &self.init == &other.init
    }
}

impl PartialOrd<Self> for PastSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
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
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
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
    pub(crate) lowest_seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_seq: usize,
    pub(crate) highest_out: usize,
    pub(crate) init: bool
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



#[derive(Hash, Eq, Clone, Debug, Copy)]
pub struct FutureSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) lowest_seq: usize, // maybe
    pub(crate) lowest_out: usize,
    pub(crate) highest_seq: usize,
    pub(crate) highest_out: usize,
    pub(crate) init: bool
}

impl PartialEq<Self> for FutureSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp && &self.prev_tp == &other.prev_tp && &self.lowest_seq == &other.lowest_seq && &self.lowest_out == &other.lowest_out && &self.highest_out == &other.highest_out && &self.highest_seq == &other.highest_seq && &self.init == &other.init
    }
}

impl PartialOrd<Self> for FutureSatA {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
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
        let self_tp = &self.current_tp;
        let other_tp = &other.current_tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

impl FutureSatBounds for FutureSat0 {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}

impl FutureSatBounds for FutureSatA {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}