use crate::operators::data_structures::overlap_free_sequences::types::FutureSatBounds;
use std::cmp::Ordering;

#[derive(Hash, Eq, Clone, Debug)]
pub struct PastSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) seq: usize,
    pub(crate) highest_out: usize,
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
pub struct PastSeqA {
    pub(crate) tp: usize,
    pub(crate) seq: usize
}

impl PartialEq<Self> for PastSeqA {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp && &self.seq == &other.seq
    }
}

impl PartialOrd<Self> for PastSeqA {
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

impl Ord for PastSeqA {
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
    pub(crate) lowest_out: usize,
    pub(crate) seq: usize,
    pub(crate) highest_out: usize,
}

impl PartialEq<Self> for PastSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp
            && &self.prev_tp == &other.prev_tp
            && &self.lowest_out == &other.lowest_out
            && &self.highest_out == &other.highest_out
            && &self.seq == &other.seq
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

/// One merged group of betas for a future 0-shape (`[0,b]` / `[0,inf)`)
/// subscriber.
///
/// A single beta at `tp` outputs `[seq, tp]`, so `tp == highest_out` on
/// arrival. Merging is ASYMMETRIC and the two tp-ish fields drift apart:
/// `insert_handle_pred` / `insert_handle_succ` / `perform_alpha_merge_updates_0`
/// all MIN-fold `tp` while max-folding `highest_out`. So for a merged entry
///
///   tp          = the LOWEST beta tp in the group,
///   highest_out = the HIGHEST beta tp in the group  (>= tp, always),
///   [lowest_out, highest_out] = the output already EMITTED for the group.
///
/// The a-shape keeps both ends explicitly (`prev_tp` / `current_tp`, max-folded)
/// and the past 0-shape max-folds its `tp`; this type is the odd one out, so
/// `tp` alone must never be used as "how far up this entry reaches".
/// In particular GC must expire on `highest_out`, not on `tp` -- dropping an
/// entry that has already emitted at or above the cleanup bound destroys the
/// record of that emission, and the next beta to reach those positions emits
/// them a second time (duplicate verdict; under CNT/SUM it double-counts).
#[derive(Hash, Eq, Clone, Debug)]
pub struct FutureSat0 {
    pub(crate) tp: usize,
    pub(crate) seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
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
pub struct FutureSeqA {
    pub(crate) tp: usize,
    pub(crate) seq: usize,
}

impl PartialEq<Self> for FutureSeqA {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp && &self.seq == &other.seq
    }
}

impl PartialOrd<Self> for FutureSeqA {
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

impl Ord for FutureSeqA {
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
    pub(crate) seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
}

impl PartialEq<Self> for FutureSatA {
    fn eq(&self, other: &Self) -> bool {
        &self.current_tp == &other.current_tp
            && &self.prev_tp == &other.prev_tp
            && &self.seq == &other.seq
            && &self.lowest_out == &other.lowest_out
            && &self.highest_out == &other.highest_out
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
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}

impl FutureSatBounds for FutureSatA {
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}
