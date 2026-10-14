#[cfg(test)]
mod until_parked_flush_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
        BetaAlphaSequenceAInf, OverlapFreePartialSequencesFuture,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, FutureSeqA};
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;

    // EOS parked-entry drop (positive UNTIL [a,inf)): a beta parked because
    // its anchor window was unresolvable at insertion, whose window resolves
    // only after the last alpha/time event that reaches its key, must be
    // converted by the operator's end-of-stream flush_parked pass.
    // Trace: A(1,7)@1(ts5), A(1,7)@2(ts6), B(7,9)@3(ts10), UNTIL[2,inf)
    // arriving as: ts(3)+beta first, alphas (timestamps unknown), then the
    // timestamps 5 and 6 — expected verdicts at tps 1 and 2 ([1..3)).
    #[test]
    fn eos_flush_converts_resolvable_parked_beta() {
        let interval = TimeInterval::new(2, TS::INFINITY);
        let mut ds = BetaAlphaSequenceAInf {
            satisfactions: PartialSequence::empty(),
            subscribers: HashMap::default(),
            interval,
            resolved: Vec::new(),
            flushes: true,
        };
        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.1, 0.025);
        let beta_val = vec![Int(7), Int(9)];

        // beta@3 first: ts(3)=10 known, everything below unresolved ->
        // associated_upper_bound_ts(8) is Empty -> parked, nothing emitted.
        obs.insert(3, 10);
        assert!(ds.insert_beta(&beta_val, 3, &mut obs, &mut stats).is_empty());

        // Alphas arrive while their timestamps are still unknown: the
        // alpha-path unpark connects but the window stays unresolvable.
        let res = ds.insert_alpha(vec![TransmissionRange::Multiple(1, 2)], &mut obs, &mut stats);
        assert!(res.iter().all(|(_, v)| v.is_empty()));

        // The missing timestamps resolve without any further event reaching
        // this key's structure; the stream then ends.
        obs.insert(1, 5);
        obs.insert(2, 6);

        // EOS flush converts the parked beta: verdicts at tps 1 and 2.
        let flushed = ds.flush_parked(&mut obs, &mut stats);
        assert_eq!(flushed, vec![(beta_val.clone(), vec![1..3])]);
        // Flushing again must not re-emit.
        assert!(ds.flush_parked(&mut obs, &mut stats).is_empty());
    }

    // Ranges already emitted mid-stream must not be re-emitted by the flush:
    // conversion goes through insert_into_satisfactions_a, which only
    // surfaces the gap against the existing run.
    #[test]
    fn eos_flush_does_not_double_emit() {
        let interval = TimeInterval::new(2, TS::INFINITY);
        let beta_val = vec![Int(7), Int(9)];
        let mut subscribers = HashMap::default();
        subscribers.insert(
            beta_val.clone(),
            FutureSatsA {
                // tp 2 was already emitted mid-stream...
                satisfactions: vec![FutureSatA {
                    prev_tp: 3,
                    current_tp: 3,
                    seq: 2,
                    lowest_out: 2,
                    highest_out: 2,
                }],
                // ...while a parked duplicate of the same beta still waits.
                parked: vec![FutureSeqA { tp: 3, seq: 3 }],
                min_tp: Some(3),
                max_tp: Some(3),
            },
        );
        let mut satisfactions = PartialSequence::empty();
        satisfactions.range_insert(TransmissionRange::Multiple(1, 2));
        let mut ds = BetaAlphaSequenceAInf { satisfactions, subscribers, interval, resolved: Vec::new(), flushes: true };

        let mut obs = ObservationSequence::init();
        let mut stats = RangeStats::init(0.1, 0.025);
        obs.insert(1, 5);
        obs.insert(2, 6);
        obs.insert(3, 10);

        // The parked entry resolves to [1,2], but tp 2 is already covered:
        // only the new tp 1 may come out.
        let flushed = ds.flush_parked(&mut obs, &mut stats);
        assert_eq!(flushed, vec![(beta_val, vec![1..2])]);
    }
}