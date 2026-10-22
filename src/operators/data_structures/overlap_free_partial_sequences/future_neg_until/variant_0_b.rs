use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_0, compute_beta_neg_0, negated_beta_0};
use crate::operators::data_structures::shared_functionalities::{window_start_0_b, WindowStart};
use crate::operators::data_structures::types::CleanUp;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSats0;
use crate::operators::data_structures::runs::rules::Until;

/// Every beta holds the record of its own position (`negated_beta_0`), so
/// the records rise with the betas.
impl SubscriberKey for NegativeBetaAlphaSequence0A {
    type Entry = FutureSats0;
    type Rules = Until;
    type Shared<'a> = ();

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSats0>) {
        ((), &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<FutureSat0, ()> {
        negated_beta_0(tp)
    }

    /// A beta's record reads neither the timestamps nor the alphas.
    fn alike_until(_: &Self::Shared<'_>, _from: usize, to: usize, _obs_seq: &mut ObservationSequence) -> usize {
        to
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0A,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let interval = betas.interval;
    compute_beta_neg_0(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        cut,
        // No cursor: time_updates consults obs_seq, so entries below the
        // frontier are NOT final (results change as timestamps resolve).
        None,
        |tp, intervals| time_updates(tp, intervals, interval, obs_seq),
    )
}

/// The new lowest output of the record of the beta at `tp`: the first time
/// point that the beta's window certainly reaches, by the timestamps known now
/// (`window_start_0_b`), but not below the start of `extension`, the stretch
/// without alphas that reaches down from the beta; `None` while the
/// timestamps leave the window's start open, or no time point with a
/// timestamp lies in the window.
fn time_updates(
    tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    match window_start_0_b(obs_seq, interval.get_raw_end(), tp) {
        WindowStart::At(a) => Some(a.max(extension.lower())),
        WindowStart::Unresolved | WindowStart::Empty => None,
    }
}

pub fn clean_up_0_b(
    beta_alpha: &mut NegativeBetaAlphaSequence0A,
    frontier_tp: usize,
    dead_below: Option<usize>,
) -> CleanUp {
    clean_up_neg_future_0(
        &mut beta_alpha.satisfactions,
        &mut beta_alpha.subscribers,
        frontier_tp,
        dead_below,
    )
}

#[cfg(test)]
mod test {
    use super::time_updates;
    use crate::operators::data_structures::observation_sequence::InfinityIntervals::{InfInterval, Interval, Literal};
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
    use crate::timeunits::{TimeInterval, TS};

    // Zero-width escape hatch regression (soak 2026-07-16, neguntil_0_7_t2 tp1
    // miss): resolved ts 0 under [0,7] saturates the low cutoff onto [0,0];
    // the query is answerable and must extend the beta run downward, capped
    // by the anti-run bound.
    #[test]
    fn time_updates_saturated_ts0_resolved() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Literal(1, 0), Literal(2, 0), Literal(3, 0), InfInterval(4, 0),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        // beta at tp 2; alpha at tp 0 caps the anti-run at 1
        assert_eq!(Some(1), time_updates(2, AntiIntervals::Interval(1, 2), interval, &mut obs));
        // no alpha: extend to tp 0
        assert_eq!(Some(0), time_updates(2, AntiIntervals::Interval(0, 2), interval, &mut obs));
    }

    // NegUntil[0,0] leg: any resolved ts, the window is exactly ts == t.
    #[test]
    fn time_updates_zero_zero_any_ts() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 5), Literal(1, 5), Literal(2, 5), InfInterval(3, 5),
        ]);
        let interval = TimeInterval::new(0, TS::new(0));
        assert_eq!(Some(0), time_updates(2, AntiIntervals::Interval(0, 2), interval, &mut obs));
    }

    // The guard's original purpose must survive: unresolved timestamps defer.
    #[test]
    fn time_updates_unresolved_still_defers() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Interval(1, 2, 0, 3), Literal(3, 3), InfInterval(4, 3),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        assert_eq!(None, time_updates(2, AntiIntervals::Interval(0, 2), interval, &mut obs));
    }

    /// On every trace of `legacy::for_each_query`, with stretches without
    /// alphas from 0, 1 and 3, the query answers as the frozen one did.
    #[test]
    fn the_window_start_answers_as_the_frozen_query() {
        use crate::operators::data_structures::shared_functionalities::legacy::{self, observed};
        legacy::for_each_query(|named, interval, tp| {
            for extension in [AntiIntervals::Literal(0), AntiIntervals::Interval(1, 2), AntiIntervals::Literal(3)] {
                assert_eq!(
                    time_updates(tp, extension.clone(), interval, &mut observed(named)),
                    legacy::time_updates(tp, extension.clone(), interval, &mut observed(named)),
                    "beta at {tp} under {interval:?}, run {extension:?}, named {named:?}"
                );
            }
        });
    }
}
