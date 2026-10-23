use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequenceAB};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_a, negated_beta_a};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::runs::parked::{one_by_one, Probe};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSatA;
use crate::operators::data_structures::runs::parked::StretchBound;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::runs::rules::Since;

/// Every beta parks (`negated_beta_a`).
impl SubscriberKey for NegativeBetaAlphaSequenceAB {
    type Entry = PastSatsA;
    type Rules = Since;
    type Shared<'a> = ();

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSatsA>) {
        ((), &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<PastSatA, StretchBound> {
        negated_beta_a(tp)
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequenceAB,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    compute_beta_neg_a(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        betas.interval,
        cut,
        obs_seq,
        compute_sats,
    )
}

fn compute_sats(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
    intervals: AntiIntervals,
) -> Option<(usize, usize)> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let tmp_res = match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        InfinityIntervalsReturn::Literal(b) => Some((b, b)),
        InfinityIntervalsReturn::Interval(a, b) => Some((a, b)),
        _ => None,
    };

    let (new_low, new_high) = tmp_res?;
    match intervals {
        AntiIntervals::Literal(low) => {
            if new_low == low || low == new_high || (low >= new_low && low <= new_high) {
                Some((low, low))
            } else {
                None
            }
        }
        AntiIntervals::Interval(low, up) => {
            if new_low > up {
                None
            } else {
                Some((
                    if new_low >= low { new_low } else { low },
                    if new_high > up { up } else { new_high },
                ))
            }
        }
        _ => None,
    }
}

pub fn clean_up_a_b(
    beta_alpha: &mut NegativeBetaAlphaSequenceAB,
    frontier_tp: usize,
    obs_seq: &mut ObservationSequence,
    window: bool,
) -> CleanUp {
    fn _extract_ts(ii: InfinityIntervals) -> Option<usize> {
        if let InfinityIntervals::Literal(_, ts) = ii {
            Some(ts)
        } else {
            None
        }
    }
    // The greatest timestamp a time point can have: its own, or for one
    // without a timestamp the next one's, `None` while that is unknown. A beta
    // whose window has closed even at that timestamp is out of every window
    // from the frontier on.
    fn greatest_ts(ii: InfinityIntervals) -> Option<usize> {
        match ii {
            InfinityIntervals::Literal(_, ts) | InfinityIntervals::Interval(_, _, _, ts) => Some(ts),
            InfinityIntervals::InfInterval(..) => None,
        }
    }

    let has_gap_opt = beta_alpha.satisfactions.has_gap(frontier_tp);
    let has_gap = has_gap_opt.is_some();

    // tp-based equivalent of observations[find_index_tp(&observations, frontier_tp)]
    let frontier_ts_opt = _extract_ts(obs_seq.interval_at(frontier_tp));

    if frontier_ts_opt.is_none() {
        return Keep;
    }

    let frontier_ts = frontier_ts_opt.unwrap();

    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            |sub| {
                if has_gap && sub.highest_out < has_gap_opt.unwrap() {
                    true
                } else if sub.current_tp < frontier_tp {
                    // interval_at_capped(tp, frontier_tp) replicates the old bounded lookup
                    // observations[find_index_tp_with_upper(&observations, frontier_ind, tp)]
                    // (sub.current_tp < frontier_tp here, so this is exactly the containing
                    // segment). A beta without a timestamp is judged by the greatest one it
                    // can have; reading its own aborted the worker.
                    match greatest_ts(obs_seq.interval_at_capped(sub.current_tp, frontier_tp)) {
                        Some(beta_ts) => beta_ts + beta_alpha.interval.get_raw_end() < frontier_ts,
                        None => false,
                    }
                } else {
                    false
                }
            },
            |fs| fs.prev_tp,
        );
        // A parked beta whose window has closed can no longer produce a
        // verdict: compute_sats ran for this key before clean-up, with every
        // alpha and timestamp of the window known, and left it parked. Same
        // rule as the positive SINCE [a,b]; without it such betas stayed for
        // good and kept their key hot.
        let parked_before = subs.parked.len();
        subs.parked.drop_dead(one_by_one(|tp, _| {
            if tp >= frontier_tp {
                return Probe::<()>::Waiting;
            }
            match greatest_ts(obs_seq.interval_at_capped(tp, frontier_tp)) {
                Some(p_ts) if p_ts + beta_alpha.interval.get_raw_end() < frontier_ts => Probe::Dead,
                _ => Probe::Waiting,
            }
        }));
        if subs.parked.len() != parked_before {
            subs.min_tp = subs.exact_min_tp();
        }
        // Fold the parked minimum back into min_tp (see drain core comment;
        // the parked list ascends by tp). Required for the key's slot
        // quick-reject: a parked entry below the alpha frontier must keep
        // min_tp low enough that compute_sats still runs and unparks it.
        if let Some((tp, _)) = subs.parked.first() {
            subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
        }
        !subs.satisfactions.is_empty() || !subs.parked.is_empty()
    });
    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        Keep
    };

    let min_tps = beta_alpha
        .subscribers
        .values()
        .flat_map(|subs| subs.satisfactions.first().map(|s| s.prev_tp).into_iter().chain(subs.parked.min_anchor()))
        .min()
        .unwrap_or(usize::MAX);

    combined_verdict(
        verdict,
        alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
    )
}
