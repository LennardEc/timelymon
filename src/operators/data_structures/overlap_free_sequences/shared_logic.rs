use crate::operators::data_structures::runs::record::{BetaRecord, RunKey};

/// Recomputes a cached `min_tp` from the first live satisfaction, shared tail
/// of the `clean_up_*` helpers in the unary trait files (0-based variants).
/// Exact recompute: satisfactions are sorted by the anchor and clean-up drains
/// a prefix, so the first survivor's anchor IS the live minimum. Taking the
/// minimum with the value before the drain instead would keep `min_tp` from
/// ever rising after a clean-up. Parked betas are kept in their own list
/// (`Parked`, with its own band edge), so no parked fold is needed here.
/// `min_tp` bounds the band's fast reject (`band_rejects`) and the
/// statistics (`min_max_len`).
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
