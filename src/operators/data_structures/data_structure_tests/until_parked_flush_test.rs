#[cfg(test)]
mod until_parked_flush_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
        init_overlap_free_partial_future, BetaAlphaSequenceAInf, OverlapFreePartialSequencesFuture,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSatA;
    use crate::operators::data_structures::runs::parked::{Parked, StretchBound};
    use crate::operators::future_temporal::future_shared_functionalities::until_message_selector;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};
    use crate::progress::settled::SettledView;
    use crate::progress::time_message::TimeMessage;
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
        let beta_val = vec![Int(7), Int(9)];

        // beta@3 first: ts(3)=10 known, everything below unresolved ->
        // associated_upper_bound_ts(8) is Empty -> parked, nothing emitted.
        obs.insert(3, 10);
        assert!(ds.insert_beta(&beta_val, 3, &mut obs).is_empty());

        // Alphas arrive while their timestamps are still unknown: the
        // alpha-path unpark connects but the window stays unresolvable.
        let res = ds.insert_alpha(vec![TransmissionRange::Multiple(1, 2)], &mut obs);
        assert!(res.iter().all(|(_, v)| v.is_empty()));

        // The missing timestamps resolve without any further event reaching
        // this key's structure; the stream then ends.
        obs.insert(1, 5);
        obs.insert(2, 6);

        // EOS flush converts the parked beta: verdicts at tps 1 and 2.
        let flushed = ds.flush_parked(&mut obs);
        assert_eq!(flushed, vec![(beta_val.clone(), vec![1..3])]);
        // Flushing again must not re-emit.
        assert!(ds.flush_parked(&mut obs).is_empty());
    }

    // Ranges already emitted mid-stream must not be re-emitted by the flush:
    // conversion goes through the run insert, which only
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
                parked: Parked::from_members([(3, StretchBound::Own)]),
                min_tp: Some(3),
                max_tp: Some(3),
            },
        );
        let mut satisfactions = PartialSequence::empty();
        satisfactions.range_insert(TransmissionRange::Multiple(1, 2));
        let mut ds = BetaAlphaSequenceAInf { satisfactions, subscribers, interval, resolved: Vec::new(), flushes: true };

        let mut obs = ObservationSequence::init();
        obs.insert(1, 5);
        obs.insert(2, 6);
        obs.insert(3, 10);

        // The parked entry resolves to [1,2], but tp 2 is already covered:
        // only the new tp 1 may come out.
        let flushed = ds.flush_parked(&mut obs);
        assert_eq!(flushed, vec![(beta_val, vec![1..2])]);
    }

    // A due visit keeps the alpha that a parked beta's alpha stretch starts
    // at. Alphas at 0..5 with the timestamps 0..5; the beta at 6 arrives
    // before its timestamp and parks, its stretch starting at 0. A visit with
    // 0..5 settled may drop the alphas that no window reads any more, but
    // none from 0 on, so the timestamp 6 places the beta in its own step and
    // leaves the flush nothing: 2..5 under [1,4], 0..5 under [1,*).
    #[test]
    fn a_visit_keeps_the_alpha_a_parked_stretch_starts_at() {
        for (interval, want) in [(TimeInterval::new(1, TS::new(4)), 2..=5), (TimeInterval::new(1, TS::INFINITY), 0..=5)] {
            let mut until = init_overlap_free_partial_future(interval);
            until.flushes_parked();
            let beta_val = vec![Int(1), Int(1)];
            let mut obs = ObservationSequence::init();
            for tp in 0..=5 {
                obs.insert(tp, tp);
            }
            let positions = |out: Vec<(Vec<Constant>, Vec<std::ops::Range<usize>>)>| -> Vec<usize> {
                out.into_iter().flat_map(|(_, ranges)| ranges.into_iter().flatten()).collect()
            };
            assert!(positions(until.insert_alpha(vec![TransmissionRange::Multiple(0, 5)], &mut obs)).is_empty());
            assert!(until.insert_beta(&beta_val, 6, &mut obs).is_empty(), "{interval:?}: the beta at 6 placed before its timestamp");
            until.clean_settled(&SettledView::scalar(6).cut(6), &mut obs);
            assert_eq!(until.first_alpha(), Some(0), "{interval:?}: the alpha the parked stretch starts at went");
            let m = TimeMessage { lo: 6, hi: 6, ts: 6 };
            obs.insert(6, 6);
            let relevant = until_message_selector(&m, interval, &mut obs).expect("the timestamp of the beta reaches its key");
            let placed = until.insert_time_message(&mut obs, relevant, &m);
            assert_eq!(positions(placed), want.collect::<Vec<_>>(), "{interval:?}");
            assert!(positions(until.flush_parked(&mut obs)).is_empty(), "{interval:?}: the flush emitted");
        }
    }
}
