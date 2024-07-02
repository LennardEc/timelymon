use std::cmp::Ordering;

#[derive(Hash, Eq, Clone, Debug)]
pub struct SAT {
    pub(crate) tp: usize,
    pub(crate) lowest_seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_seq: usize,
    pub(crate) highest_out: usize,
    pub(crate) init: bool
}

impl SAT {
    pub fn new(tup: (usize, usize, usize, usize, usize, bool)) -> SAT {
        SAT {
            tp: tup.0,
            lowest_seq: tup.1,
            lowest_out: tup.2,
            highest_seq: tup.3,
            highest_out: tup.4,
            init: tup.5,
        }
    }
}