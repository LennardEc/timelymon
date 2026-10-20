use std::cmp::{max};
use std::ops::Range;
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Since;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::select;
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{trim_dead_alpha, init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::{Keep};
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval, Literal};

/// Every beta holds a record: its positions run from the beta to the end of
/// the alpha stretch after it. Inside a piece of the alpha runs
/// (`alike_until`) those ends are equal or move with the betas, so the
/// records rise with the betas.
impl SubscriberKey for BetaAlphaSequence0Inf {
    type Entry = PastSats0;
    type Rules = Since;
    /// The alpha runs.
    type Shared<'a> = &'a PartialSequence;

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, PastSats0>) {
        (&self.satisfactions, &mut self.subscribers)
    }

    fn place(alpha: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<PastSat0, ()> {
        let (low, up) = match insert_beta_relevant_sequence(alpha, tp) {
            Interval(seq_low, seq_up) => (seq_low, seq_up),
            Literal(a) => (a, a),
        };
        Placement::Places(init_sat_0(tp, low, up, up))
    }

    /// A beta's record reads the alpha stretch after it.
    fn alike_until(alpha: &Self::Shared<'_>, from: usize, to: usize, _obs_seq: &mut ObservationSequence) -> usize {
        to.min(alpha.piece_end(from))
    }
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    tps: Vec<TransmissionRange>,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        |sats, new_interval| select(&sats.satisfactions, Band::SinceReach, new_interval),
        |sats, span, new_interval| insert_alpha_sats_update(sats, span, new_interval),
    )
}

fn insert_alpha_sats_update(
    sats: &mut PastSats0,
    span: Range<usize>,
    new_interval: Intervals,
) -> Vec<Range<usize>> {
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_upper) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending.push(Pending::up(index, new_upper));
        }
    }
    fold_extend::<_, Since>(&mut sats.satisfactions, &pending).emitted
}

fn insert_alpha_sats_update_multiple(
    sats: &mut PastSats0,
    new_interval: Intervals,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    if sat.seq >= upper || (sat.seq < lower && sat.seq + 1 != lower) {
        return None;
    }

    sat.seq = max(upper, sat.seq);
    (upper > sat.highest_out).then(|| upper.min(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    frontier_tp: usize,
) -> CleanUp {
    // A key without any alpha has no alpha at or below the cut, and all of it
    // has arrived: every retained beta's run is broken right after its reach,
    // exactly as behind a gap. has_gap answers None for a sequence that never
    // held a run, so without this such beta-only keys were never removed.
    let alpha_gap = beta_alpha.satisfactions.has_gap(frontier_tp).is_some()
        || beta_alpha.satisfactions.is_empty();
    let verdict = if alpha_gap {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |sub| sub.tp < frontier_tp && sub.seq < frontier_tp,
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

    trim_dead_alpha(&mut beta_alpha.satisfactions, min_tps, frontier_tp);
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}
