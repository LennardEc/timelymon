use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::perform_alpha_merge_updates_0;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{relevant_sats_0, FutureSats0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0Inf};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence, insert_into_sats_0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::{Intervals, TransmissionRange, Valuation};

pub fn insert_beta_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    valuation: &Valuation,
    tp: usize,
    stats: &mut RangeStats,
) -> Vec<Range<usize>> {
    let seq_low = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp).minimum_of();
    let sat = init_sat_0(tp, seq_low, seq_low, tp);
    insert_into_sats_0(&mut beta_alpha.subscribers, valuation, sat, stats)
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0Inf,
    tps: Vec<TransmissionRange>,
    stats: &mut RangeStats,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        stats,
        |sats| {
            (
                sats.min_tp.unwrap_or(0),
                sats.max_tp.unwrap_or(0),
                sats.satisfactions.len(),
            )
        },
        |sats, new_interval| relevant_sats_0(&sats.satisfactions, new_interval),
        |sats, (lower, upper), new_interval| {
            insert_alpha_sats_update(sats, lower, upper, new_interval)
        },
    )
}

fn insert_alpha_sats_update(
    sats: &mut FutureSats0,
    lower_ind: usize,
    upper_ind: usize,
    new_interval: Intervals,
) -> Vec<Range<usize>> {
    let mut pending_updates = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind + 1 {
        if let Some(new_lower) = insert_alpha_sats_update_multiple(sats, new_interval, index) {
            pending_updates.push((index, new_lower));
        }
    }
    perform_alpha_merge_updates_0(sats, pending_updates)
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
    stats: &mut RangeStats,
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
                subs.max_tp,
                stats,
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
    use super::{clean_up, insert_alpha_variant, insert_beta_variant};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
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
        let val: Valuation = vec![Int(3), Int(4)];
        let mut stats = RangeStats::init(0.0, 0.0);

        // Alpha run {34}, so the gap sits at 35.
        insert_alpha_variant(&mut s, vec![Single(34)], &mut stats);

        // Three betas merge into ONE group: tp min-folds to 34, highest_out
        // max-folds to 36.
        let mut emitted = Vec::new();
        for beta_tp in [34usize, 35, 36] {
            emitted.extend(positions(&insert_beta_variant(
                &mut s, &val, beta_tp, &mut stats,
            )));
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
        clean_up(&mut s, 35, &mut stats);
        assert!(
            s.subscribers.contains_key(&val),
            "group emitted up to 36 but was expired at gap 35"
        );

        // Alpha run [36,37] now lets a beta at 38 reach back down to 36.
        insert_alpha_variant(&mut s, vec![Multiple(36, 38)], &mut stats);
        let late = positions(&insert_beta_variant(&mut s, &val, 38, &mut stats));

        assert_eq!(vec![37, 38], late, "re-emitted an already-emitted position");
        let mut all = emitted;
        all.extend(late);
        let mut dedup = all.clone();
        dedup.sort_unstable();
        dedup.dedup();
        assert_eq!(all.len(), dedup.len(), "duplicate emission: {:?}", all);
    }
}
