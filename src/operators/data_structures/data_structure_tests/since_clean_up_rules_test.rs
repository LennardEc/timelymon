#[cfg(test)]
mod since_clean_up_rules_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{
        init_overlap_free_partial_since, BetaAlphaSequenceAInf, OverlapFreePartialSequencesPast,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::trim_dead_alpha;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSeqA;
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::Intervals::{Interval, Literal};
    use crate::types::TransmissionRange;

    // One interval per SINCE variant: [0,b], [a,b], [0,*), [a,*).
    fn intervals() -> [TimeInterval; 4] {
        [
            TimeInterval::new(0, TS::new(10)),
            TimeInterval::new(2, TS::new(6)),
            TimeInterval::new(0, TS::INFINITY),
            TimeInterval::new(2, TS::INFINITY),
        ]
    }

    // Timestamps equal to time points for 0..=up_to.
    fn identity_obs(up_to: usize) -> ObservationSequence {
        let mut obs = ObservationSequence::init();
        for tp in 0..=up_to {
            obs.insert(tp, tp);
        }
        obs
    }

    fn stats() -> RangeStats {
        RangeStats::init(0.1, 0.025)
    }

    // A key that only ever saw alpha facts owes nothing: no beta can use
    // alpha at or below the cut. Before trim_dead_alpha, the alpha sequence
    // was trimmed only below the oldest retained beta, so with no beta it
    // was kept and the key never removed.
    #[test]
    fn alpha_only_key_is_removed_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            ds.insert_alpha(vec![TransmissionRange::Single(1)], &mut obs, &mut st);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // A beta whose key never sees alpha has a final run once the cut passes
    // it. Unbounded variants had no time bound to expire it by, and has_gap
    // answers None for a sequence that never held a run, so such keys stayed.
    #[test]
    fn beta_only_key_is_removed_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            ds.insert_beta(&vec![Int(7)], 1, &mut obs, &mut st);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // Alpha and beta of one key at the same time point, the next alpha
    // absent: under [2,*) the beta is parked (its window opens at ts 3,
    // after its run ends at tp 1) and owes nothing. It used to stay parked
    // for good because the key's alpha sequence is not empty.
    #[test]
    fn key_with_alpha_and_beta_at_one_tp_is_removed_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            ds.insert_alpha(vec![TransmissionRange::Single(1)], &mut obs, &mut st);
            ds.insert_beta(&vec![Int(7)], 1, &mut obs, &mut st);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // [2,*): beta at 1, alpha at 2. The run reaches 2 at ts 2, below the
    // window start ts 3: parked, owes nothing, dropped once the cut passes 2.
    #[test]
    fn a_inf_parked_beta_whose_run_ends_before_the_window_is_dropped() {
        let mut ds = init_overlap_free_partial_since(TimeInterval::new(2, TS::INFINITY));
        let mut obs = identity_obs(20);
        let mut st = stats();
        assert!(ds.insert_beta(&vec![Int(7)], 1, &mut obs, &mut st).is_empty());
        let res = ds.insert_alpha(vec![TransmissionRange::Single(2)], &mut obs, &mut st);
        assert!(res.iter().all(|(_, v)| v.is_empty()));
        assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st));
    }

    // [2,*): beta at 1, alpha at 2, ts(3) not yet known. At cut 2 the run may
    // still grow (alpha at 3 can arrive), so the parked beta stays. It then
    // owes the verdict at 3 once alpha and timestamp at 3 arrive.
    #[test]
    fn a_inf_parked_beta_with_open_run_is_kept_and_later_emits() {
        let mut ds = init_overlap_free_partial_since(TimeInterval::new(2, TS::INFINITY));
        let mut obs = identity_obs(2);
        let mut st = stats();
        let beta = vec![Int(7)];
        assert!(ds.insert_beta(&beta, 1, &mut obs, &mut st).is_empty());
        let res = ds.insert_alpha(vec![TransmissionRange::Single(2)], &mut obs, &mut st);
        assert!(res.iter().all(|(_, v)| v.is_empty()));

        assert_eq!(CleanUp::Keep, ds.clean_up(2, &mut obs, &mut st));

        obs.insert(3, 3);
        let emitted: Vec<_> = ds
            .insert_time(&mut obs, 0..2, 3, &mut st)
            .into_iter()
            .chain(ds.insert_alpha(vec![TransmissionRange::Single(3)], &mut obs, &mut st))
            .filter(|(_, v)| !v.is_empty())
            .collect();
        assert_eq!(emitted, vec![(beta, vec![3..4])]);
    }

    // The drop rests on the timestamps, not on the parked state being
    // current: a parked beta whose final run does reach the window owes
    // verdicts and must be kept, even if it should have been unparked.
    // The state is built by hand to reach that case.
    #[test]
    fn a_inf_parked_beta_whose_final_run_reaches_the_window_is_kept() {
        let mut alphas = PartialSequence::empty();
        alphas.range_insert(TransmissionRange::Multiple(2, 4));
        let beta = vec![Int(7)];
        let mut subscribers = HashMap::default();
        subscribers.insert(
            beta.clone(),
            PastSatsA {
                satisfactions: vec![],
                parked: vec![PastSeqA { tp: 1, seq: 4 }],
                min_tp: Some(1),
                max_tp: Some(1),
            },
        );
        let mut ds = BetaAlphaSequenceAInf {
            satisfactions: alphas,
            subscribers,
            interval: TimeInterval::new(2, TS::INFINITY),
        };
        let mut obs = identity_obs(20);
        let mut st = stats();

        // Run 2..=4 is final at cut 5 and ts(4) = 4 >= ts(1) + 2.
        assert_eq!(CleanUp::Keep, ds.clean_up(5, &mut obs, &mut st));
        assert_eq!(ds.subscribers[&beta].parked, vec![PastSeqA { tp: 1, seq: 4 }]);
        // The alpha it needs is kept too.
        assert_eq!(ds.satisfactions.satisfactions, vec![Interval(2, 4)]);
    }

    #[test]
    fn trim_dead_alpha_cuts_below_the_oldest_beta_and_the_cut() {
        let mut alphas = PartialSequence::empty();
        alphas.range_insert(TransmissionRange::Multiple(1, 8));
        // A retained beta at 0 may use everything.
        trim_dead_alpha(&mut alphas, 0, 5);
        assert_eq!(alphas.satisfactions, vec![Interval(1, 8)]);
        // Oldest retained beta at 3, below the cut.
        trim_dead_alpha(&mut alphas, 3, 5);
        assert_eq!(alphas.satisfactions, vec![Interval(3, 8)]);
        // Every retained beta above the cut: trim to the cut.
        trim_dead_alpha(&mut alphas, 7, 5);
        assert_eq!(alphas.satisfactions, vec![Interval(6, 8)]);
        // No beta retained.
        trim_dead_alpha(&mut alphas, usize::MAX, 7);
        assert_eq!(alphas.satisfactions, vec![Literal(8)]);
    }
}
