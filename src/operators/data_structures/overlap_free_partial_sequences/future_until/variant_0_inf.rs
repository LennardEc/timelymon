use std::ops::Range;
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::select;
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;

/// Every beta holds a record: its positions run from the start of the alpha
/// stretch before it to the beta. Inside a piece of the alpha runs
/// (`alike_until`) those starts are equal or move with the betas, so the
/// records rise with the betas.
impl SubscriberKey for BetaAlphaSequence0Inf {
    type Entry = FutureSats0;
    type Rules = Until;
    /// The alpha runs.
    type Shared<'a> = &'a PartialSequence;

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSats0>) {
        (&self.satisfactions, &mut self.subscribers)
    }

    fn place(alpha: &Self::Shared<'_>, tp: usize, _obs_seq: &mut ObservationSequence) -> Placement<FutureSat0, ()> {
        let seq_low = insert_beta_relevant_sequence(alpha, tp).minimum_of();
        Placement::Places(init_sat_0(tp, seq_low, seq_low, tp))
    }

    /// A beta's record reads the alpha stretch before it.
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
        |sats, new_interval| select(&sats.satisfactions, Band::UntilReach, new_interval),
        |sats, span, new_interval| insert_alpha_sats_update(sats, span, new_interval),
    )
}

fn insert_alpha_sats_update(
    sats: &mut FutureSats0,
    span: Range<usize>,
    new_interval: Intervals,
) -> Vec<Range<usize>> {
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_lower) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending.push(Pending::down(index, new_lower));
        }
    }
    fold_extend::<_, Until>(&mut sats.satisfactions, &pending).emitted
}

fn insert_alpha_sats_update_multiple(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if !((lower < sat.seq) && (sat.tp <= upper || sat.tp == upper + 1)) {
        return None;
    }
    sat.seq = lower;
    Some(lower)
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    frontier_tp: usize,
) -> CleanUp {
    // has_gap answers None for a sequence that never held a run: the
    // operator's capability logic relies on that. At the cut, though, every
    // alpha up to it has arrived, and with none there is no alpha run a beta
    // still to come could reach back through: the cut itself is the gap.
    // Without this, a key that only ever saw betas was never removed.
    let gap = beta_alpha
        .satisfactions
        .has_gap(frontier_tp)
        .or_else(|| beta_alpha.satisfactions.is_empty().then_some(frontier_tp));
    if let Some(gap_tp) = gap {
        beta_alpha.subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                // Expire on the OUTPUT top, not on `tp`: a merged entry
                // min-folds `tp` to the group's lowest beta while its emitted
                // output reaches `highest_out` (see FutureSat0). `tp < gap_tp`
                // drops entries that already emitted at or above the gap, and
                // the next beta to reach those positions re-emits them.
                |beta| beta.highest_out < gap_tp,
                |fs| fs.tp,
            );

            !subs.satisfactions.is_empty()
        });

        beta_alpha.satisfactions.clean_up(gap_tp);
        if beta_alpha.subscribers.is_empty() && beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        }
    } else {
        Keep
    }
}

#[cfg(test)]
mod test {
    use super::{clean_up, insert_alpha_variant};
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::runs::range_insert::SubscriberKey;
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::BetaAlphaSequence0Inf;
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::Valuation;
    use std::ops::Range;

    fn seq() -> BetaAlphaSequence0Inf {
        BetaAlphaSequence0Inf {
            satisfactions: PartialSequence::empty(),
            subscribers: HashMap::default(),
        }
    }

    fn positions(ranges: &[Range<usize>]) -> Vec<usize> {
        ranges.iter().flat_map(|r| r.clone()).collect()
    }

    /// GC must not expire a merged beta group whose already-emitted output
    /// reaches at or above the cleanup gap.
    ///
    /// Shrunk from `B(x,y) UNTIL [0,*) A(x,y)` on data/OpenBugs/t11_rand.csv,
    /// where time point 36 was emitted twice for (3,4) -- silent under set
    /// semantics for the plain operator, but `z <- CNT x; y (...)` turned each
    /// duplicate into a double count, reporting z=2 for a group whose only
    /// possible x is 3. That made until_agg [0,*) look nondeterministic at 4
    /// workers (the number of positions hit varied with activation order),
    /// while the real defect is deterministic and present at 1 worker too.
    ///
    /// The entry drifts to tp=34 / highest_out=36 through two adjacent merges;
    /// expiring on `tp` dropped it at gap 35 and the beta at 38 -- which
    /// reaches back to 36 over the alpha run [36,37] -- re-emitted 36.
    #[test]
    fn clean_up_keeps_a_group_that_already_emitted_above_the_gap() {
        let mut s = seq();
        let mut obs = ObservationSequence::init();
        let val: Valuation = vec![Int(3), Int(4)];

        // Alpha run {34}, so the gap sits at 35.
        insert_alpha_variant(&mut s, vec![Single(34)]);

        // Three betas merge into ONE group: tp min-folds to 34, highest_out
        // max-folds to 36.
        let mut emitted = Vec::new();
        for beta_tp in [34usize, 35, 36] {
            emitted.extend(positions(&s.insert_subscriber_beta(&val, beta_tp, &mut obs)));
        }
        assert_eq!(vec![34, 35, 36], emitted);
        let group = &s.subscribers.get(&val).unwrap().satisfactions[0];
        assert_eq!(
            (34, 36),
            (group.tp, group.highest_out),
            "precondition: tp must lag highest_out, or the test proves nothing"
        );

        // Cleanup at the alpha gap (35). tp=34 is below it; highest_out=36 is not.
        assert_eq!(Some(35), s.satisfactions.has_gap(35));
        clean_up(&mut s, 35);
        assert!(
            s.subscribers.contains_key(&val),
            "group emitted up to 36 but was expired at gap 35"
        );

        // Alpha run [36,37] now lets a beta at 38 reach back down to 36.
        insert_alpha_variant(&mut s, vec![Multiple(36, 38)]);
        let late = positions(&s.insert_subscriber_beta(&val, 38, &mut obs));

        assert_eq!(vec![37, 38], late, "re-emitted an already-emitted position");
        let mut all = emitted;
        all.extend(late);
        let mut dedup = all.clone();
        dedup.sort_unstable();
        dedup.dedup();
        assert_eq!(all.len(), dedup.len(), "duplicate emission: {:?}", all);
    }
}
