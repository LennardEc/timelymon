//! The run records of SINCE and UNTIL and of their negated forms: emitted
//! runs (`*Sat*`, [`RunRecord`]s), one list per subscriber, and the members
//! of a subscriber's parked list read one at a time (`*Seq*`).

use crate::operators::data_structures::runs::record::{BetaRecord, Direction, RunKey, RunRecord};

/// One merged group of betas for a past 0-shape (`[0,b]` / `[0,inf)`)
/// subscriber: `tp` is its last beta and `seq` the end of the alpha stretch
/// after it.
#[derive(Clone, Debug)]
pub struct PastSat0 {
    pub(crate) tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) seq: usize,
    pub(crate) highest_out: usize,
}

/// A parked beta of a past [a,b] or [a,*) subscriber: its time point and the
/// end of the alpha stretch after it, one member of the subscriber's parked
/// list (`Parked<StretchBound>`) as the tests write the list out member by
/// member.
#[cfg(test)]
#[derive(Clone, Debug, Copy)]
pub struct PastSeqA {
    pub(crate) tp: usize,
    pub(crate) seq: usize
}

#[derive(Clone, Debug, Copy)]
pub struct PastSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) lowest_out: usize,
    pub(crate) seq: usize,
    pub(crate) highest_out: usize,
}

/// One merged group of betas for a future 0-shape (`[0,b]` / `[0,inf)`)
/// subscriber.
///
/// A single beta at `tp` outputs `[seq, tp]`, so `tp == highest_out` on
/// arrival. Merging is ASYMMETRIC and the two tp-ish fields drift apart: an
/// insert (into the run below or above) and an alpha or time update all
/// MIN-fold `tp` while max-folding `highest_out`. So for a merged entry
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
#[derive(Clone, Debug)]
pub struct FutureSat0 {
    pub(crate) tp: usize,
    pub(crate) seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
}

/// A parked beta of a future [a,b] or [a,*) subscriber: its time point and
/// the start of the alpha stretch before it, one member of the subscriber's
/// parked list (`Parked<StretchBound>`).
#[derive(Clone, Debug, Copy)]
pub struct FutureSeqA {
    pub(crate) tp: usize,
    pub(crate) seq: usize,
}

#[derive(Clone, Debug, Copy)]
pub struct FutureSatA {
    pub(crate) prev_tp: usize,
    pub(crate) current_tp: usize,
    pub(crate) seq: usize,
    pub(crate) lowest_out: usize,
    pub(crate) highest_out: usize,
}

// Every list is searched by one tp per record: a 0-shape run by `tp`, a
// two-ended run by its last beta. In the tests a parked list is also written
// out member by member as records of one beta each, searched by their own
// tp, to compare its bands with the bands over those records.

impl RunKey for PastSat0 {
    fn search_key(&self) -> usize {
        self.tp
    }
}

impl RunKey for PastSatA {
    fn search_key(&self) -> usize {
        self.current_tp
    }
}

#[cfg(test)]
impl RunKey for PastSeqA {
    fn search_key(&self) -> usize {
        self.tp
    }
}

impl RunKey for FutureSat0 {
    fn search_key(&self) -> usize {
        self.tp
    }
}

impl RunKey for FutureSatA {
    fn search_key(&self) -> usize {
        self.current_tp
    }
}

#[cfg(test)]
impl RunKey for FutureSeqA {
    fn search_key(&self) -> usize {
        self.tp
    }
}

/// A past 0-shape run keeps its last beta; its outputs start at its first one,
/// since a beta's own position lies in a window that starts at 0.
impl BetaRecord for PastSat0 {
    fn witnesses(&self) -> (usize, usize) {
        (self.lowest_out, self.tp)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

impl BetaRecord for PastSatA {
    fn witnesses(&self) -> (usize, usize) {
        (self.prev_tp, self.current_tp)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

#[cfg(test)]
impl BetaRecord for PastSeqA {
    fn witnesses(&self) -> (usize, usize) {
        (self.tp, self.tp)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

/// A future 0-shape run keeps its first beta in `tp` and its last one in
/// `highest_out` (see the type).
impl BetaRecord for FutureSat0 {
    fn witnesses(&self) -> (usize, usize) {
        (self.tp, self.highest_out)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

impl BetaRecord for FutureSatA {
    fn witnesses(&self) -> (usize, usize) {
        (self.prev_tp, self.current_tp)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

#[cfg(test)]
impl BetaRecord for FutureSeqA {
    fn witnesses(&self) -> (usize, usize) {
        (self.tp, self.tp)
    }
    fn seq(&self) -> Option<usize> {
        Some(self.seq)
    }
}

/// The output fields of the four emitted-run types.
macro_rules! impl_run_record {
    ($t:ty, $direction:expr) => {
        impl RunRecord for $t {
            const DIRECTION: Direction = $direction;
            fn lowest_out(&self) -> usize {
                self.lowest_out
            }
            fn highest_out(&self) -> usize {
                self.highest_out
            }
            fn set_lowest_out(&mut self, v: usize) {
                self.lowest_out = v;
            }
            fn set_highest_out(&mut self, v: usize) {
                self.highest_out = v;
            }
        }
    };
}

impl_run_record!(PastSat0, Direction::Past);
impl_run_record!(PastSatA, Direction::Past);
impl_run_record!(FutureSat0, Direction::Future);
impl_run_record!(FutureSatA, Direction::Future);
