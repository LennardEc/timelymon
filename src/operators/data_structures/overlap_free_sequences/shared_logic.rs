use crate::operators::data_structures::runs::record::{insertion_point, BetaRecord, RunKey};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use std::ops::Range;

#[inline]
pub fn park_a_b_generic<T: RunKey>(
    parked: &mut Vec<T>,
    min_tp_parked: &mut Option<usize>,
    max_tp_parked: &mut Option<usize>,
    tp: usize,
    new_elem: T,
) -> Vec<Range<usize>> {
    *min_tp_parked = min_tp(*min_tp_parked, tp);
    *max_tp_parked = max_tp(*max_tp_parked, tp);
    if parked.is_empty() {
        parked.push(new_elem);
    } else {
        parked.insert(insertion_point(parked, tp), new_elem);
    }
    vec![]
}

#[inline]
pub fn process_unpark_a_b_generic<T: BetaRecord>(
    parked: &mut Vec<T>,
    min_tp_parked: &mut Option<usize>,
    max_tp_parked: &mut Option<usize>,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
    handle_time: fn(usize, &mut ObservationSequence, TimeInterval) -> Option<Range<usize>>,
) -> Vec<(usize, Range<usize>)> {
    let mut pending_updates = Vec::new();
    let mut to_remove = Vec::new();
    for index in range {
        let tp = parked[index].witnesses().1;
        if let Some(new_upper) = handle_time(tp, obs_seq, time_interval) {
            pending_updates.push((tp, new_upper));
            to_remove.push(index);
        }
    }
    let mut offset = 0;
    for index in to_remove {
        parked.remove(index - offset);
        offset += 1;
    }

    if parked.is_empty() {
        *min_tp_parked = None;
        *max_tp_parked = None;
    }

    pending_updates
}

/// Recomputes a cached `min_tp` from the first live satisfaction, shared tail
/// of the `clean_up_*` helpers in the unary trait files (0-based variants).
/// Exact recompute: satisfactions are sorted by the anchor and clean-up drains
/// a prefix, so the first survivor's anchor IS the live minimum — min-ing with
/// the stale pre-drain value meant `min_tp` could never rise after GC (S19).
/// Unary parked entries are tracked separately via `min_tp_parked`, so no
/// parked fold is needed here. Consumers of the unary `min_tp` are stats-only
/// (min_max_len / cleaner range brackets).
#[inline]
pub fn new_min_tp_0<T: RunKey>(fst: Option<&T>, prev_min: Option<usize>) -> Option<usize> {
    if let Some(fs) = fst {
        Some(fs.search_key())
    } else {
        prev_min
    }
}

/// Same as [`new_min_tp_0`], for the a-based variants keyed on `lowest_tp`.
#[inline]
pub fn new_min_tp_a<T: BetaRecord>(fst: Option<&T>, prev_min: Option<usize>) -> Option<usize> {
    if let Some(fs) = fst {
        Some(fs.witnesses().0)
    } else {
        prev_min
    }
}

/// Implements the `MultiTemporal` boilerplate for a unary temporal structure by
/// delegating to the family trait's `insert_beta`/`update`/`set_max_tp`
/// (`OverlapFreeSequencesPast`/`OverlapFreeSequencesFuture` must be in scope at
/// the expansion site).
macro_rules! impl_multi_temporal_delegate {
    ($t:ty) => {
        impl $crate::types::MultiTemporal for $t {
            fn wrapper_insert(
                self: &mut Self,
                tp: usize,
                obs_seq: &mut $crate::operators::data_structures::observation_sequence::ObservationSequence,
            ) -> Vec<::std::ops::Range<usize>> {
                self.insert_beta(tp, obs_seq)
            }

            fn wrapper_update(
                self: &mut Self,
                obs_seq: &mut $crate::operators::data_structures::observation_sequence::ObservationSequence,
                relevant_tp: ::std::ops::Range<usize>,
            ) -> Vec<::std::ops::Range<usize>> {
                self.update(obs_seq, relevant_tp)
            }

            fn wrapper_set_max_tp(self: &mut Self, max_tp: usize) {
                self.set_max_tp(max_tp)
            }
        }
    };
}
pub(crate) use impl_multi_temporal_delegate;
