use std::cmp::Ordering;

pub trait SatBoundsCommon: Clone {
    fn lowest(&self) -> usize;
    fn highest(&self) -> usize;
    fn low_tp(&self) -> usize;
    fn high_tp(&self) -> usize;
    fn compare_tp(&self, tp: usize) -> i8;
    fn is_succ_of(&self, tp: usize) -> bool;
    fn matches_lower(&self, lower: usize) -> bool;
    fn matches_upper(&self, upper: usize) -> bool;
    fn use_binary_search_range() -> bool;
}

pub trait SatBounds0: SatBoundsCommon {
    fn set_lowest(&mut self, val: usize);
    fn set_highest(&mut self, val: usize);
    fn tp(&self) -> usize;
    fn set_tp(&mut self, val: usize);
    /// Absorb `other`'s source tp when two runs merge into this one.
    ///
    /// A `*Sat0` run remembers ONE source tp, and it is the tp its operator
    /// recomputes reach from, so the two directions keep opposite ends of the
    /// merged group: a past ONCE reaches FORWARD and must keep the LATEST tp,
    /// a future EVENTUALLY reaches BACKWARD and must keep the EARLIEST. Plain
    /// `set_tp` cannot express that -- it is why `compress_updates_0b`, shared
    /// by both, used to collapse ONCE runs onto the earliest tp and strand
    /// every verdict the later tp still had to reach (see the merge sites in
    /// past_once/variant_0_b.rs and future_eventually/variant_0_b.rs, which
    /// already pick the correct end by hand).
    fn merge_tp(&mut self, other: usize);
}

pub trait SatBoundsA: SatBoundsCommon {
    fn set_lowest(&mut self, val: usize);
    fn set_highest(&mut self, val: usize);
    fn lowest_tp(&self) -> usize;
    fn highest_tp(&self) -> usize;
    fn set_lowest_tp(&mut self, val: usize);
    fn set_highest_tp(&mut self, val: usize);
}

/// Trait for satisfaction types that have lowest/highest bounds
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
    pub(crate) init: bool,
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
    pub(crate) init: bool,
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
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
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
    pub(crate) highest: usize,
}

impl FutureSat0 {
    pub fn new(tup: (usize, usize, usize)) -> FutureSat0 {
        FutureSat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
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
            highest: tup.1,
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
}

impl PastSat0 {
    pub fn new(tup: (usize, usize, usize)) -> PastSat0 {
        PastSat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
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
    pub(crate) init: bool,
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
    pub(crate) init: bool,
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
            lowest: tup.1,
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

impl SatBoundsCommon for FutureSat0 {
    fn lowest(&self) -> usize {
        self.lowest
    }
    fn highest(&self) -> usize {
        self.highest
    }
    fn low_tp(&self) -> usize {
        self.tp
    }
    fn high_tp(&self) -> usize {
        self.tp
    }
    fn compare_tp(&self, tp: usize) -> i8 {
        if tp > self.tp {
            1
        } else if tp < self.tp {
            -1
        } else {
            0
        }
    }
    fn is_succ_of(&self, tp: usize) -> bool {
        self.lowest > tp
    }
    fn matches_lower(&self, lower: usize) -> bool {
        self.tp >= lower
    }
    fn matches_upper(&self, upper: usize) -> bool {
        upper >= self.tp
    }
    fn use_binary_search_range() -> bool {
        true
    }
}

impl SatBoundsCommon for PastSat0 {
    fn lowest(&self) -> usize {
        self.lowest
    }
    fn highest(&self) -> usize {
        self.highest
    }

    fn low_tp(&self) -> usize {
        self.tp
    }
    fn high_tp(&self) -> usize {
        self.tp
    }
    fn compare_tp(&self, tp: usize) -> i8 {
        if tp > self.tp {
            1
        } else if tp < self.tp {
            -1
        } else {
            0
        }
    }
    fn is_succ_of(&self, tp: usize) -> bool {
        self.lowest > tp
    }
    fn matches_lower(&self, lower: usize) -> bool {
        self.tp >= lower
    }
    fn matches_upper(&self, upper: usize) -> bool {
        upper >= self.tp
    }
    fn use_binary_search_range() -> bool {
        true
    }
}

impl SatBoundsCommon for FutureSatA {
    fn lowest(&self) -> usize {
        self.lowest
    }
    fn highest(&self) -> usize {
        self.highest
    }

    fn low_tp(&self) -> usize {
        self.lowest_tp
    }
    fn high_tp(&self) -> usize {
        self.highest_tp
    }
    fn compare_tp(&self, tp: usize) -> i8 {
        if tp > self.highest_tp {
            1
        } else if tp < self.lowest_tp {
            -1
        } else {
            0
        }
    }
    fn is_succ_of(&self, tp: usize) -> bool {
        self.highest_tp > tp
    }
    fn matches_lower(&self, lower: usize) -> bool {
        self.lowest_tp >= lower || self.highest_tp >= lower
    }
    fn matches_upper(&self, upper: usize) -> bool {
        upper >= self.highest_tp || upper >= self.lowest_tp
    }
    fn use_binary_search_range() -> bool {
        false
    }
}

impl SatBoundsCommon for PastSatA {
    fn lowest(&self) -> usize {
        self.lowest
    }
    fn highest(&self) -> usize {
        self.highest
    }

    fn low_tp(&self) -> usize {
        self.lowest_tp
    }
    fn high_tp(&self) -> usize {
        self.highest_tp
    }
    fn compare_tp(&self, tp: usize) -> i8 {
        if tp > self.highest_tp {
            1
        } else if tp < self.lowest_tp {
            -1
        } else {
            0
        }
    }
    fn is_succ_of(&self, tp: usize) -> bool {
        self.highest_tp > tp
    }
    fn matches_lower(&self, lower: usize) -> bool {
        self.lowest_tp >= lower || self.highest_tp >= lower
    }
    fn matches_upper(&self, upper: usize) -> bool {
        upper >= self.highest_tp || upper >= self.lowest_tp
    }
    fn use_binary_search_range() -> bool {
        false
    }
}

impl SatBounds0 for FutureSat0 {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn tp(&self) -> usize {
        self.tp
    }
    fn set_tp(&mut self, val: usize) {
        self.tp = val;
    }
    // Backward reach: the EARLIEST source tp bounds the merged run.
    fn merge_tp(&mut self, other: usize) {
        self.tp = self.tp.min(other);
    }
}

impl SatBounds0 for PastSat0 {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn tp(&self) -> usize {
        self.tp
    }
    fn set_tp(&mut self, val: usize) {
        self.tp = val;
    }
    // Forward reach: the LATEST source tp bounds the merged run.
    fn merge_tp(&mut self, other: usize) {
        self.tp = self.tp.max(other);
    }
}

impl SatBoundsA for FutureSatA {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn lowest_tp(&self) -> usize {
        self.lowest_tp
    }
    fn highest_tp(&self) -> usize {
        self.highest_tp
    }
    fn set_lowest_tp(&mut self, val: usize) {
        self.lowest_tp = val;
    }
    fn set_highest_tp(&mut self, val: usize) {
        self.highest_tp = val;
    }
}

impl SatBoundsA for PastSatA {
    fn set_lowest(&mut self, val: usize) {
        self.lowest = val;
    }
    fn set_highest(&mut self, val: usize) {
        self.highest = val;
    }
    fn lowest_tp(&self) -> usize {
        self.lowest_tp
    }
    fn highest_tp(&self) -> usize {
        self.highest_tp
    }
    fn set_lowest_tp(&mut self, val: usize) {
        self.lowest_tp = val;
    }
    fn set_highest_tp(&mut self, val: usize) {
        self.highest_tp = val;
    }
}
