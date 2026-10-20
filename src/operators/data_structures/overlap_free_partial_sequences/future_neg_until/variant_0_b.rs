use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0A};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_0, compute_beta_neg_0, negated_beta_0};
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

fn time_updates(
    tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Option<usize> {
    let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) else {
        return None;
    };
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    // Zero-width escape hatch (mirrors future_until variant_0_b's
    // insert_alpha_compute_sat and this operator's a_b sibling): when the
    // beta's timestamp is exact and the window collapses (NegUntil[0,0], or
    // the subtraction saturated at ts 0), equal-timestamp positions below
    // the beta are still valid outputs; the query [up_low, up_ts]
    // degenerates to the exact-ts run. Returning None is only correct while
    // the timestamp is unresolved (low_ts < up_ts).
    let valid = (up_low < low_ts) || (up_ts == low_ts);
    if !valid {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
            Some(a.max(extension.lower()))
        }
        _ => None,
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
}
