use std::cmp::Ordering;

#[derive(Hash, Eq, Clone, Debug)]
pub struct Sat0 {
    pub(crate) tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl Sat0 {
    pub fn new(tup: (usize, usize, usize, bool)) -> Sat0 {
        Sat0 {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for Sat0 {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for Sat0 {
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

impl Ord for Sat0 {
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
pub struct SatA {
    pub(crate) lowest_tp: usize,
    pub(crate) highest_tp: usize,
    pub(crate) lowest: usize,
    pub(crate) highest: usize,
    pub(crate) init: bool
}

impl SatA {
    pub fn new(tup: (usize, usize, usize, bool)) -> SatA {
        SatA {
            lowest_tp: tup.0,
            highest_tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }

    pub fn init(tup: (usize, usize, usize, usize, bool)) -> SatA {
        SatA {
            lowest_tp: tup.0,
            highest_tp: tup.1,
            lowest: tup.2,
            highest: tup.3,
            init: tup.4,
        }
    }
}

impl PartialEq<Self> for SatA {
    fn eq(&self, other: &Self) -> bool {
        &self.highest_tp == &other.highest_tp && &self.lowest_tp == &other.lowest_tp
    }
}

impl PartialOrd<Self> for SatA {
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

impl Ord for SatA {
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