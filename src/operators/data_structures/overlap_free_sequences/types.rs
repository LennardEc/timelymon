//! The run records of ONCE, EVENTUALLY, PREVIOUS and NEXT. Every list of
//! them is searched through the [`RunKey`] order; the emitted runs of the
//! bounded ONCE and EVENTUALLY are [`RunRecord`]s.

use crate::operators::data_structures::runs::record::{BetaRecord, Direction, RunKey, RunRecord};

#[derive(Clone, Debug)]
pub struct FutureSatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
}

impl FutureSatA {
    /// The run of the one beta `tp` with outputs `[lowest, highest]`.
    pub fn new(tup: (usize, usize, usize)) -> FutureSatA {
        FutureSatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
        }
    }
}

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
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

#[derive(Clone, Debug)]
pub struct PastSatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
}

impl PastSatA {
    /// The run of the one beta `tp` with outputs `[lowest, highest]`.
    pub fn new(tup: (usize, usize, usize)) -> PastSatA {
        PastSatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
        }
    }
}

#[derive(Clone, Debug)]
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

// A run with one witness is searched by it, but a run that is alone in its
// list counts as lying above a time point only when its outputs start above
// it.

impl RunKey for PastSat0 {
    fn search_key(&self) -> usize {
        self.tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.lowest > tp
    }
}

impl RunKey for FutureSat0 {
    fn search_key(&self) -> usize {
        self.tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.lowest > tp
    }
}

// A run with both witnesses is searched by its last one; alone in its list it
// counts as lying above a time point only when that witness does.

impl RunKey for PastSatA {
    fn search_key(&self) -> usize {
        self.highest_tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.highest_tp > tp
    }
}

impl RunKey for FutureSatA {
    fn search_key(&self) -> usize {
        self.highest_tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.highest_tp > tp
    }
}

// PREVIOUS and NEXT runs are searched by their tp; alone in its list a run
// counts as lying above a time point only when its tp does.

impl RunKey for PrevSatA {
    fn search_key(&self) -> usize {
        self.tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.tp > tp
    }
}

impl RunKey for NextSat {
    fn search_key(&self) -> usize {
        self.tp
    }
    fn single_is_succ(&self, tp: usize) -> bool {
        self.tp > tp
    }
}

/// A past `[0, b]` run keeps its last witness; its outputs start at its first
/// one, since a beta's own position lies in a window that starts at 0.
impl BetaRecord for PastSat0 {
    fn witnesses(&self) -> (usize, usize) {
        (self.lowest, self.tp)
    }
}

/// A future `[0, b]` run keeps its first witness; its outputs end at its last
/// one, since a beta's own position lies in a window that starts at 0.
impl BetaRecord for FutureSat0 {
    fn witnesses(&self) -> (usize, usize) {
        (self.tp, self.highest)
    }
}

impl BetaRecord for PastSatA {
    fn witnesses(&self) -> (usize, usize) {
        (self.lowest_tp, self.highest_tp)
    }
}

impl BetaRecord for FutureSatA {
    fn witnesses(&self) -> (usize, usize) {
        (self.lowest_tp, self.highest_tp)
    }
}

/// The output fields of the four bounded run types, `lowest` and `highest`.
macro_rules! impl_run_record {
    ($t:ty, $direction:expr, $keeps_first:expr) => {
        impl RunRecord for $t {
            const DIRECTION: Direction = $direction;
            const KEEPS_FIRST_WITNESS: bool = $keeps_first;
            fn lowest_out(&self) -> usize {
                self.lowest
            }
            fn highest_out(&self) -> usize {
                self.highest
            }
            fn set_lowest_out(&mut self, v: usize) {
                self.lowest = v;
            }
            fn set_highest_out(&mut self, v: usize) {
                self.highest = v;
            }
        }
    };
}

impl_run_record!(PastSat0, Direction::Past, true);
// The `[a, b]` clean-up rule raises a run's first beta to its last once the
// first has left the window (past_once/overlap_free_sequence.rs, `clean_up_a_b`).
impl_run_record!(PastSatA, Direction::Past, false);
impl_run_record!(FutureSat0, Direction::Future, true);
impl_run_record!(FutureSatA, Direction::Future, true);
