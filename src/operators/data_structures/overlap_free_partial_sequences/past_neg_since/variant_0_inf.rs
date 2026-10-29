use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{NegativeBetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::{compute_beta_neg_0, negated_beta_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::alpha_clean_up;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSats0;
use crate::operators::data_structures::runs::rules::Since;

/// Every beta holds the record of its own position (`negated_beta_0`), so
/// the records rise with the betas.
impl SubscriberKey for NegativeBetaAlphaSequence0Inf {
    type Entry = PastSats0;
    type Rules = Since;
    /// The scan cursor.
    type Shared<'a> = &'a mut usize;

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSats0>) {
        (&mut self.scan_cursor, &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<PastSat0, ()> {
        negated_beta_0(tp)
    }

    /// A beta below the scan cursor, which arrived out of order, is live and
    /// must be scanned again by `compute_beta`: the cursor lowers to it.
    fn fold(scan_cursor: &mut Self::Shared<'_>, _tuple: &Valuation, tp: usize, _p: &Placement<PastSat0, ()>) {
        **scan_cursor = (**scan_cursor).min(tp);
    }

    /// A beta's record reads neither the timestamps nor the alphas.
    fn alike_until(_: &Self::Shared<'_>, _from: usize, to: usize, _obs_seq: &mut ObservationSequence) -> usize {
        to
    }
}

pub fn compute_beta(
    betas: &mut NegativeBetaAlphaSequence0Inf,
    cut: &SettledCut,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    compute_beta_neg_0(
        &mut betas.subscribers,
        &mut betas.satisfactions,
        cut,
        Some(&mut betas.scan_cursor),
        // `past_from_to` ends every stretch at its bound: none is unbounded.
        |_, intervals| match intervals {
            AntiIntervals::Literal(a) => Some(a),
            AntiIntervals::Interval(_, b) => Some(b),
            AntiIntervals::InfInterval(_) => unreachable!(),
        },
    )
}

pub fn clean_up_0_inf(
    beta_alpha: &mut NegativeBetaAlphaSequence0Inf,
    frontier_tp: usize,
    window: bool,
) -> CleanUp {
    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |sub| sub.tp < frontier_tp && sub.highest_out < frontier_tp,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        });
        if beta_alpha.subscribers.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    };

    let min_tps = beta_alpha
        .subscribers
        .iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().tp)
        .collect::<Vec<usize>>()
        .into_iter()
        .min()
        .unwrap_or(usize::MAX);

    combined_verdict(
        verdict,
        alpha_clean_up(&mut beta_alpha.satisfactions, min_tps, frontier_tp, window),
    )
}
