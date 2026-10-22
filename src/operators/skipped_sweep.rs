//! Under `--tp-eq-ts` most operators look timestamps up by the identity
//! (`TimestampLookup::Identity`): an operator knows every time point's
//! timestamp before its time message arrives and computes with it as the data
//! arrives. The sweep over a time message, which places what waited for a
//! timestamp, then cannot change a key and is skipped; the time message still
//! names its time points in the trace domain, and the clean-up and the owed
//! set read the frontiers as before. Test builds still run the skipped sweep
//! on every key, once per time message, and check that it emits nothing and
//! leaves each key's state as it was ([`check_skipped_sweep`]).

use std::fmt::Debug;

use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::OverlapFreePartialSequencesFuture;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::OverlapFreeSequencesFuture;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
use crate::progress::time_message::TimeMessage;

/// What of a key's state a sweep could change, as the check compares it.
pub(crate) trait SweepState {
    type State: PartialEq + Debug;
    fn sweep_state(&mut self) -> Self::State;
}

/// ONCE: the agenda slot and the satisfactions' extent.
impl SweepState for Box<dyn OverlapFreeSequencesPast> {
    type State = (Option<usize>, (usize, usize, usize));
    fn sweep_state(&mut self) -> Self::State {
        (self.slot(), self.min_max_len())
    }
}

/// EVENTUALLY and NEXT: the agenda slot, the satisfactions' extent, the
/// earliest beta of the run the clean-up cuts first and the earliest parked
/// beta (the EVENTUALLY aggregation's sweep refiles a key and notes its
/// parked betas when these move).
impl SweepState for Box<dyn OverlapFreeSequencesFuture> {
    type State = (Option<usize>, (usize, usize, usize), Option<usize>, Option<usize>);
    fn sweep_state(&mut self) -> Self::State {
        (self.slot(), self.min_max_len(), self.first_run_beta(), self.first_parked())
    }
}

/// SINCE: the agenda slot, the first alpha and every subscriber's extent.
impl SweepState for Box<dyn OverlapFreePartialSequencesPast> {
    type State = (Option<usize>, Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), self.first_alpha(), subscribers)
    }
}

/// UNTIL: the agenda slot, the first alpha, the oldest stored time point and
/// every subscriber's extent.
impl SweepState for Box<dyn OverlapFreePartialSequencesFuture> {
    type State = (Option<usize>, Option<usize>, Option<usize>, Vec<(usize, usize, usize)>);
    fn sweep_state(&mut self) -> Self::State {
        let mut subscribers = self.get_information(None);
        subscribers.sort_unstable();
        (self.slot(), self.first_alpha(), self.oldest_tp(), subscribers)
    }
}

/// The check of test builds (see the module doc): runs `sweep` (the skipped
/// sweep of `operator` at the time message `m`) on every key and asserts that
/// it emits nothing and leaves the key's [`SweepState`] unchanged.
pub(crate) fn check_skipped_sweep<'a, K, S, V>(
    operator: &str,
    m: &TimeMessage,
    keys: impl IntoIterator<Item = (&'a K, &'a mut S)>,
    mut sweep: impl FnMut(&mut S) -> Vec<V>,
) where
    K: Debug + 'a,
    S: SweepState + 'a,
    V: Debug,
{
    for (key, state) in keys {
        let before = state.sweep_state();
        let emitted = sweep(state);
        let after = state.sweep_state();
        assert!(
            emitted.is_empty() && before == after,
            "tp = ts: the skipped {operator} sweep at the time message of tps {}..={} would have changed key \
             {key:?}: emitted {emitted:?}, state {before:?} -> {after:?}",
            m.lo,
            m.hi
        );
    }
}
