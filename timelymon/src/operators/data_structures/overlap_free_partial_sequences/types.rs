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

impl PartialEq<Self> for SAT {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for SAT {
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

impl Ord for SAT {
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