#![allow(dead_code)]
use dataflow_constructor::partial_sequence::Intervals;


pub trait TimeSeq {
    fn init() -> Self;
    fn insert(self: &mut Self, time_point : usize);
    fn contains(&mut self, time_point: usize) -> bool;
    fn associated_interval_tp(&mut self, time_point : usize) -> Intervals;
    fn associated_interval_ts(&mut self, time_stamp : usize) -> Intervals;
}

pub struct IntervalSequence {
    pub(crate) satisfactions: Vec<Intervals>,
    pub(crate) since_or_until: bool
}


