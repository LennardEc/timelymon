#[cfg(test)]
mod until_gc_watermark_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{
        FutureSats0, FutureSatsA,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
        BetaAlphaSequence0Inf, BetaAlphaSequenceAInf, OverlapFreePartialSequencesFuture,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{
        FutureSat0, FutureSatA, FutureSeqA,
    };
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;

    // The until_agg [a,inf) deadlock class: gap-gated clean_up empties a
    // key's alpha PartialSequence while the subscriber key survives through
    // its parked betas. Before the evidence watermark, has_gap returned None
    // forever afterwards and the operator's gap-based release froze.
    #[test]
    fn a_inf_clean_up_empties_alpha_but_parked_key_survives_and_has_gap_stays_alive() {
        let interval = TimeInterval::new(2, TS::INFINITY);
        let beta_val = vec![Int(7), Int(9)];

        // Alpha runs entirely below the frontier; one subscriber whose only
        // live satisfaction expires at the gap but whose parked beta keeps
        // the key alive through retain.
        let mut satisfactions = PartialSequence::empty();
        satisfactions.range_insert(TransmissionRange::Multiple(0, 2));

        let mut subscribers = HashMap::default();
        subscribers.insert(
            beta_val.clone(),
            FutureSatsA {
                satisfactions: vec![FutureSatA {
                    prev_tp: 1,
                    current_tp: 1,
                    seq: 0,
                    lowest_out: 0,
                    highest_out: 0,
                }],
                parked: vec![FutureSeqA { tp: 1, seq: 1 }],
                min_tp: Some(1),
                max_tp: Some(1),
            },
        );
        let mut ds = BetaAlphaSequenceAInf {
            satisfactions,
            subscribers,
            interval,
            resolved: Vec::new(),
            flushes: true,
        };
        let mut stats = RangeStats::init(0.1, 0.025);

        // frontier 5: has_gap(5) == Some(5) (all alpha runs <= 2), the
        // cleaner drains the expired sat, keeps the key for its parked beta,
        // and clean_up(5) empties the alpha sequence.
        assert_eq!(CleanUp::Keep, ds.clean_up(5, &mut stats));
        assert!(ds.satisfactions.satisfactions.is_empty());
        assert_eq!(1, ds.subscribers.len());
        assert!(!ds.subscribers[&beta_val].parked.is_empty());

        // Regression (the until_agg [a,inf) release deadlock): the operator's
        // release/downgrade path (has_gap at the advancing frontier) must
        // keep seeing the gap — exactly what the uncleaned sequence would
        // have answered via its index == len branch.
        assert_eq!(Some(5), ds.has_gap(5));
        assert_eq!(Some(6), ds.has_gap(6));
        assert_eq!(Some(9), ds.has_gap(9));

        // A later gap-gated cleaner round must also stay functional.
        assert_eq!(CleanUp::Keep, ds.clean_up(7, &mut stats));
        assert_eq!(Some(8), ds.has_gap(8));
    }

    // Same class on the 0_inf shape (until_infinite downgrade at
    // future_operators.rs ~:529): the key survives through a beta that still
    // waits above the gap while the alpha evidence is emptied.
    #[test]
    fn zero_inf_clean_up_empties_alpha_but_live_beta_key_survives_and_has_gap_stays_alive() {
        let beta_val = vec![Int(7), Int(9)];

        let mut satisfactions = PartialSequence::empty();
        satisfactions.range_insert(TransmissionRange::Multiple(0, 2));

        let mut subscribers = HashMap::default();
        subscribers.insert(
            beta_val.clone(),
            FutureSats0 {
                satisfactions: vec![FutureSat0 {
                    tp: 6, // beta above the gap: survives the drain
                    seq: 6,
                    lowest_out: 6,
                    highest_out: 6,
                }],
                min_tp: Some(6),
                max_tp: Some(6),
            },
        );
        let mut ds = BetaAlphaSequence0Inf {
            satisfactions,
            subscribers,
        };
        let mut stats = RangeStats::init(0.1, 0.025);

        assert_eq!(CleanUp::Keep, ds.clean_up(5, &mut stats));
        assert!(ds.satisfactions.satisfactions.is_empty());
        assert_eq!(1, ds.subscribers.len());

        assert_eq!(Some(5), ds.has_gap(5));
        assert_eq!(Some(6), ds.has_gap(6));
    }
}
