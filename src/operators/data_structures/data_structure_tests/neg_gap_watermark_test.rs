#[cfg(test)]
mod neg_gap_watermark_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
        AntiPartialSequence, AntiSatisfactionDs,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
        NegativeBetaAlphaSequence0Inf, OverlapFreePartialSequencesPast,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::BetaAlphaSequence0;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;

    // NEG SINCE [0,inf): a truncating clean_up (the unconditional min_tps - 1
    // leg) must not fabricate gap evidence and delete a live subscriber.
    // NOT alpha SINCE beta with alpha never observed keeps producing verdicts
    // at every tp >= 5 forever; before the watermark, the second clean_up saw
    // the truncated [InfInterval(5)] as "gap at 4", enabled its drain leg and
    // deleted the subscriber (permanent under-reporting).
    #[test]
    fn neg_since_0_inf_cleanup_must_not_fabricate_gap_evidence() {
        let mut ds = NegativeBetaAlphaSequence0Inf {
            satisfactions: AntiPartialSequence::empty(),
            subscribers: HashMap::default(),
            scan_cursor: 0,
        };
        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.1, 0.025);
        let beta_val = vec![Int(7)];

        // beta at tp 5; alpha is NEVER observed
        let _ = ds.insert_beta(&beta_val, 5, &mut obs, &mut stats);
        assert!(ds.subscribers.contains_key(&beta_val));

        // frontier 10: has_gap is None (no alpha evidence), so the drain leg
        // is skipped — but the min_tps leg still runs clean_up(4) and
        // truncates [InfInterval(0)] to [InfInterval(5)].
        let _ = ds.clean_up(10, &mut obs, &mut stats);
        assert!(ds.subscribers.contains_key(&beta_val));

        // The truncated sequence must still report "no gap": the uncleaned
        // sequence [InfInterval(0)] answers None for every query.
        assert_eq!(ds.satisfactions.has_gap(20), None);

        // frontier 20: a fabricated Some(4) would enable the drain leg
        // (tp 5 < 20 && highest_out 5 < 20) and delete the subscriber,
        // silencing every verdict from tp 20 on.
        let _ = ds.clean_up(20, &mut obs, &mut stats);
        assert!(
            ds.subscribers.contains_key(&beta_val),
            "truncating clean_up fabricated gap evidence and drained a live subscriber"
        );
    }

    // PAST SINCE [0,b] (positive PartialSequence): reachability of the
    // emptied-but-live state — clean_up(min_tps - 1) clears the whole alpha
    // sequence while the subscriber key survives via its beta satisfactions.
    // The final assertion encodes the positive-side watermark contract
    // (partial_sequence.rs): consumers only query at the strictly larger next
    // frontier, where the uncleaned sequence answers Some(query) via the
    // index == len branch.
    #[test]
    fn past_since_0_b_cleanup_can_empty_alpha_seq_while_key_survives() {
        let interval = TimeInterval::new(0, TS::new(5));
        let mut ds = BetaAlphaSequence0 {
            satisfactions: PartialSequence::empty(),
            subscribers: HashMap::default(),
            interval,
            seq_ceiling: 0,
        };
        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.001, 0.025);
        let beta_val = vec![Int(7)];

        // alpha runs at tps 1..=2, far below the beta
        obs.insert(1, 10);
        obs.insert(2, 11);
        let _ = past_since::variant_0_b::insert_alpha_variant(
            &mut ds,
            vec![TransmissionRange::Multiple(1, 2)],
            &mut obs,
            &mut stats,
        );
        assert!(!ds.satisfactions.is_empty());

        // beta at tp 100: no adjacent alpha, so it anchors to itself
        // (seq = tp = 100) and survives every drain predicate at frontier 100.
        obs.insert(100, 50);
        let _ = past_since::variant_0_b::insert_beta_variant(
            &mut ds, &beta_val, 100, &mut obs, &mut stats,
        );
        assert!(ds.subscribers.contains_key(&beta_val));

        // frontier 100: min_tps = 100 -> clean_up(99) clears every alpha run;
        // the subscriber key survives (its satisfactions are non-empty).
        let _ = past_since::variant_0_b::clean_up(&mut ds, 100, &mut obs, &mut stats);
        assert!(
            ds.subscribers.contains_key(&beta_val),
            "subscriber must survive the emptying clean_up"
        );
        assert!(
            ds.satisfactions.is_empty(),
            "clean_up(99) must clear all alpha runs below the surviving beta"
        );

        // DEPENDS ON THE POSITIVE-SIDE WATERMARK (partial_sequence.rs): the
        // emptied-but-live sequence must answer exactly like the uncleaned one
        // (all runs <= 99 < 120 -> index == len -> Some(120)); today this
        // returns None and the gap-based drain leg of clean_up is dead forever.
        assert_eq!(
            ds.satisfactions.has_gap(120),
            Some(120),
            "empty-after-clean has_gap must fall back to the watermark answer"
        );
    }
}
