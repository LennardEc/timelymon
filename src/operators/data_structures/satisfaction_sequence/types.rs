use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals::{Interval, Literal};
use crate::types::TransmissionRange;
use crate::types::TransmissionRange::{Multiple, Single};

#[derive(Debug)]
pub enum IntervalRelationsship {
    FullExtension, LeftExtension, RightExtension, Less, Equal, Greater
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum SatsIntervals {
    Literal(usize), Interval(usize, usize),
}

impl SatsIntervals {
    pub(crate) fn set_low(self: Self, a: usize) -> SatsIntervals {
        match self {
            Literal(b) | Interval(_, b) => { if a == b { Literal(b) } else { Interval(a,b) } }
        }
    }

    pub(crate) fn set_up(self: Self, b: usize) -> SatsIntervals {
        match self {
            Literal(a) | Interval(a, _) => { if a == b {Literal(a)} else {Interval(a,b)} }
        }
    }

    pub(crate) fn get_low(self: Self) -> usize {
        match self { Literal(a) | Interval(a, _) => {a} }
    }

    pub(crate) fn get_up(self: Self) -> usize {
        match self { Literal(b) | Interval(_, b) => {b} }
    }

    pub(crate) fn intervals_to_ranges(self: Self) -> Range<usize> {
        self.get_low()..self.get_up()+1
    }

    pub(crate) fn intervals_to_transmission_ranges(self: Self) -> TransmissionRange {
        if self.is_literal() { Single(self.get_low()) } else { Multiple((self.get_low(), self.get_up())) }
    }

    pub(crate) fn is_literal(self: Self) -> bool {
        if let Literal(_) = self { true } else { false }
    }

    fn is_interval(self: Self) -> bool {
        !self.is_literal()
    }
}

#[derive(Debug)]
pub enum AdjOrdering {
    Less, Identical, Overlapping, Greater
}

pub enum AdjResultInsert {
    NoResult, OverlapResult(i64), NormalResult(i64)
}

#[derive(Clone, Copy, Debug)]
pub enum BetaFrontierInfo {
    AllElapsed, NoneElapsed, ElapsedUpTo(usize)
}