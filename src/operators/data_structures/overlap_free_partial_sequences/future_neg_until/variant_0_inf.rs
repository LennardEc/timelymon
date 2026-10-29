use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::{NegativeBetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{clean_up_neg_future_0, compute_beta_neg_0, negated_beta_0};
use crate::operators::data_structures::types::CleanUp;
use crate::types::Valuation;
use crate::progress::settled::SettledCut;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSats0;
use crate::operators::data_structures::runs::rules::Until;

/// Every beta holds the record of its own position (`negated_beta_0`), so
/// the records rise with the betas.
impl SubscriberKey for NegativeBetaAlphaSequence0Inf {
    type Entry = FutureSats0;
    type Rules = Until;
    /// The scan cursor.
    type Shared<'a> = &'a mut usize;

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSats0>) {
        (&mut self.scan_cursor, &mut self.subscribers)
    }

    fn place(_: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<FutureSat0, ()> {
        negated_beta_0(tp)
    }

    /// A beta below the scan cursor, which arrived out of order, is live and
    /// must be scanned again by `compute_beta`: the cursor lowers to it.
    fn fold(scan_cursor: &mut Self::Shared<'_>, _tuple: &Valuation, tp: usize, _p: &Placement<FutureSat0, ()>) {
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
        |_, intervals| Some(intervals.lower()),
    )
}

pub fn clean_up_0_inf(
    beta_alpha: &mut NegativeBetaAlphaSequence0Inf,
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
