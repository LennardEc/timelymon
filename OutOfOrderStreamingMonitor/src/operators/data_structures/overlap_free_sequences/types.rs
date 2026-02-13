use std::cmp::Ordering;

/// Trait for satisfaction types with single tp (variant 0_b)
/// Used to deduplicate logic in remove_loop and compressed_updates
pub trait SatBounds0: Clone {
    fn lowest(&self) -> usize;
    fn highest(&self) -> usize;
    fn set_lowest(&mut self, val: usize);
    fn set_highest(&mut self, val: usize);
    fn tp(&self) -> usize;
    fn set_tp(&mut self, val: usize);
}

/// Trait for satisfaction types with lowest_tp/highest_tp (variant a_b)
/// Used to deduplicate logic in remove_loop and compressed_updates
pub trait SatBoundsA: Clone {
    fn lowest(&self) -> usize;
    fn highest(&self) -> usize;
    fn set_lowest(&mut self, val: usize);
    fn set_highest(&mut self, val: usize);
    fn lowest_tp(&self) -> usize;
    fn highest_tp(&self) -> usize;
    fn set_lowest_tp(&mut self, val: usize);
    fn set_highest_tp(&mut self, val: usize);
}

/// Trait for satisfaction types that have lowest/highest bounds
/// Used to deduplicate logic in remove_loop and compressed_updates
pub trait FutureSatBounds: Clone {
    fn lowest(&self) -> usize;
    fn highest(&self) -> usize;
}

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
pub struct FutureSatAInf {
    pub(crate) tp: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl FutureSatAInf {
    pub fn new(tup: (usize, usize, bool)) -> FutureSatAInf {
        FutureSatAInf {
            tp: tup.0,
            highest: tup.1,
            init: tup.2,
        }
    }
}

impl PartialEq<Self> for FutureSatAInf {
    fn eq(&self, other: &Self) -> bool { &self.tp == &other.tp }
}

impl PartialOrd<Self> for FutureSatAInf {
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

impl Ord for FutureSatAInf {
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
        PrevSatA { tp: tup.0, highest: tup.1 }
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
    pub(crate) highest: usize
}

impl PastSat0 {
    pub fn new(tup: (usize, usize, usize)) -> PastSat0 {
        PastSat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2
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
pub struct PastSatAInf {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl PastSatAInf {
    pub fn new(tup: (usize, usize, usize, bool)) -> PastSatAInf {
        PastSatAInf {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for PastSatAInf {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for PastSatAInf {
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

impl Ord for PastSatAInf {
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
        NextSat { tp: tup.0, lowest: tup.1 }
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

impl FutureSatBounds for FutureSat0 {
    fn lowest(&self) -> usize {
        self.lowest
    }

    fn highest(&self) -> usize {
        self.highest
    }
}

impl FutureSatBounds for FutureSatA {
    fn lowest(&self) -> usize {
        self.lowest
    }

    fn highest(&self) -> usize {
        self.highest
    }
}

pub trait PastSatBounds: Clone {
    fn lowest(&self) -> usize;
    fn highest(&self) -> usize;
}

impl PastSatBounds for PastSat0 {
    fn lowest(&self) -> usize {
        self.lowest
    }

    fn highest(&self) -> usize {
        self.highest
    }
}

impl PastSatBounds for PastSatA {
    fn lowest(&self) -> usize {
        self.lowest
    }

    fn highest(&self) -> usize {
        self.highest
    }
}

// SatBounds0 implementations for types with single tp field
impl SatBounds0 for FutureSat0 {
    fn lowest(&self) -> usize { self.lowest }
    fn highest(&self) -> usize { self.highest }
    fn set_lowest(&mut self, val: usize) { self.lowest = val; }
    fn set_highest(&mut self, val: usize) { self.highest = val; }
    fn tp(&self) -> usize { self.tp }
    fn set_tp(&mut self, val: usize) { self.tp = val; }
}

impl SatBounds0 for PastSat0 {
    fn lowest(&self) -> usize { self.lowest }
    fn highest(&self) -> usize { self.highest }
    fn set_lowest(&mut self, val: usize) { self.lowest = val; }
    fn set_highest(&mut self, val: usize) { self.highest = val; }
    fn tp(&self) -> usize { self.tp }
    fn set_tp(&mut self, val: usize) { self.tp = val; }
}

// SatBoundsA implementations for types with lowest_tp/highest_tp fields
impl SatBoundsA for FutureSatA {
    fn lowest(&self) -> usize { self.lowest }
    fn highest(&self) -> usize { self.highest }
    fn set_lowest(&mut self, val: usize) { self.lowest = val; }
    fn set_highest(&mut self, val: usize) { self.highest = val; }
    fn lowest_tp(&self) -> usize { self.lowest_tp }
    fn highest_tp(&self) -> usize { self.highest_tp }
    fn set_lowest_tp(&mut self, val: usize) { self.lowest_tp = val; }
    fn set_highest_tp(&mut self, val: usize) { self.highest_tp = val; }
}

impl SatBoundsA for PastSatA {
    fn lowest(&self) -> usize { self.lowest }
    fn highest(&self) -> usize { self.highest }
    fn set_lowest(&mut self, val: usize) { self.lowest = val; }
    fn set_highest(&mut self, val: usize) { self.highest = val; }
    fn lowest_tp(&self) -> usize { self.lowest_tp }
    fn highest_tp(&self) -> usize { self.highest_tp }
    fn set_lowest_tp(&mut self, val: usize) { self.lowest_tp = val; }
    fn set_highest_tp(&mut self, val: usize) { self.highest_tp = val; }
}

