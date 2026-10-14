#[cfg(test)]
mod neg_since_clean_up_rules_test {
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
        AntiPartialSequence, AntiSatisfactionDs,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::{
        init_overlap_free_partial_neg_since, NegativeBetaAlphaSequenceAInf, OverlapFreePartialSequencesPast,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSeqA;
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::SettledCut;

    // One interval per NOT SINCE variant: [0,b], [a,b], [0,*), [a,*).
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

    #[test]
    fn trim_dead_keeps_alpha_a_later_beta_reads() {
        let mut alpha = AntiPartialSequence::empty();
        alpha.insert(3);
        alpha.insert(8);
        // A retained beta at 5 reads the run after it, cut by the alpha at 8.
        alpha.trim_dead(5, 10);
        assert!(!alpha.holds_no_alpha_above(10));
        assert!(alpha.contains(6) && alpha.contains(7) && !alpha.contains(8));
        // No beta retained: everything up to the cut goes.
        alpha.trim_dead(usize::MAX, 10);
        assert!(alpha.holds_no_alpha_above(10));
        // An alpha above the cut is kept.
        alpha.insert(12);
        alpha.trim_dead(usize::MAX, 10);
        assert!(!alpha.holds_no_alpha_above(10));
        assert!(!alpha.contains(12));
    }

    // An alpha right above the cut survives trimming only as the start of
    // the last run: [InfInterval(c + 2)] records the alpha at c + 1. Taking
    // "one run left" for "no alpha" lost it; a beta arriving right below it
    // then held across it (spurious NOT SINCE verdicts at 4 workers).
    #[test]
    fn alpha_right_above_the_cut_is_known() {
        let mut alpha = AntiPartialSequence::empty();
        alpha.insert(11);
        alpha.trim_dead(usize::MAX, 10);
        assert_eq!(alpha.satisfactions.len(), 1);
        assert!(!alpha.holds_no_alpha_above(10));
        assert!(!alpha.contains(11) && alpha.contains(12));
        alpha.trim_dead(usize::MAX, 11);
        assert!(alpha.holds_no_alpha_above(11));
    }

    // The alpha sequence of NOT SINCE stores the NOT-alpha runs and always
    // ends in an unbounded one, so the old "alpha sequence is empty" test
    // never held and no key was ever removed.
    #[test]
    fn alpha_only_key_is_removed_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_neg_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            ds.insert_alpha(1, &mut obs);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // An alpha that arrived ahead of the cut is information a later beta
    // needs: the key stays until the cut passes it.
    #[test]
    fn alpha_above_the_cut_keeps_the_key_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_neg_since(interval);
            let mut obs = identity_obs(30);
            let mut st = stats();
            ds.insert_alpha(20, &mut obs);
            assert_eq!(CleanUp::Keep, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(25, &mut obs, &mut st), "{:?}", interval);
            // Right above the cut: the alpha is stored only as the start of
            // the last run.
            let mut ds = init_overlap_free_partial_neg_since(interval);
            ds.insert_alpha(16, &mut obs);
            assert_eq!(CleanUp::Keep, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(16, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // A beta whose NOT-alpha run is cut right after it (alpha at the next
    // tp) is finished once the cut passes the alpha. Under [2,*) and [2,6]
    // the beta is parked (its window opens at ts 3) and owes nothing; it
    // used to stay parked for good.
    #[test]
    fn beta_then_alpha_key_is_removed_in_every_variant() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_neg_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            let beta = vec![Int(7)];
            ds.insert_beta(&beta, 1, &mut obs, &mut st);
            ds.insert_alpha(2, &mut obs);
            ds.compute_sats(&SettledCut::scalar(16), &mut obs, &mut st);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
            assert_eq!(None, ds.min_tp(), "{:?}", interval);
        }
    }

    // A bounded beta that never sees an alpha is finished once its window
    // closes. An unbounded one holds at every later time point until an
    // alpha arrives, so it stays.
    #[test]
    fn beta_only_key_is_removed_once_its_window_closes() {
        for interval in intervals() {
            let mut ds = init_overlap_free_partial_neg_since(interval);
            let mut obs = identity_obs(20);
            let mut st = stats();
            ds.insert_beta(&vec![Int(7)], 1, &mut obs, &mut st);
            ds.compute_sats(&SettledCut::scalar(16), &mut obs, &mut st);
            let expected = if interval.is_infinite() { CleanUp::Keep } else { CleanUp::CleanUp };
            assert_eq!(expected, ds.clean_up(15, &mut obs, &mut st), "{:?}", interval);
        }
    }

    // [2,*): beta at 1, alpha at 5. The run 2..=4 reaches the window
    // (ts >= 3): verdicts at 3 and 4, then the key is finished.
    #[test]
    fn a_inf_beta_whose_run_reaches_the_window_emits_then_goes() {
        let mut ds = init_overlap_free_partial_neg_since(TimeInterval::new(2, TS::INFINITY));
        let mut obs = identity_obs(20);
        let mut st = stats();
        let beta = vec![Int(7)];
        ds.insert_beta(&beta, 1, &mut obs, &mut st);
        ds.insert_alpha(5, &mut obs);
        let emitted: Vec<_> = ds
            .compute_sats(&SettledCut::scalar(16), &mut obs, &mut st)
            .into_iter()
            .filter(|(_, v)| !v.is_empty())
            .collect();
        assert_eq!(emitted, vec![(beta, vec![3..5])]);
        assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut obs, &mut st));
    }

    // [2,*): alpha at 0, beta at 1, no alpha after it, ts(3) not yet known.
    // The alpha at 0 opens the gap gate of the clean-up. At cut 2 the run
    // after the beta may still grow, so the parked beta stays; it owes the
    // verdict at 3.
    #[test]
    fn a_inf_parked_beta_with_open_run_is_kept_and_later_emits() {
        let mut ds = init_overlap_free_partial_neg_since(TimeInterval::new(2, TS::INFINITY));
        let mut obs = identity_obs(2);
        let mut st = stats();
        let beta = vec![Int(7)];
        ds.insert_alpha(0, &mut obs);
        ds.insert_beta(&beta, 1, &mut obs, &mut st);
        assert!(ds.compute_sats(&SettledCut::scalar(3), &mut obs, &mut st).iter().all(|(_, v)| v.is_empty()));
        assert_eq!(CleanUp::Keep, ds.clean_up(2, &mut obs, &mut st));

        obs.insert(3, 3);
        let emitted: Vec<_> = ds
            .compute_sats(&SettledCut::scalar(4), &mut obs, &mut st)
            .into_iter()
            .filter(|(_, v)| !v.is_empty())
            .collect();
        assert_eq!(emitted, vec![(beta, vec![3..4])]);
    }

    // The parked drop rests on the timestamps, not on the parked state being
    // current: a parked beta whose final run reaches the window owes
    // verdicts and is kept, even though it should have been resolved. The
    // state is built by hand to reach that case.
    #[test]
    fn a_inf_parked_beta_whose_final_run_reaches_the_window_is_kept() {
        let mut alpha = AntiPartialSequence::empty();
        alpha.insert(5);
        let beta = vec![Int(7)];
        let mut subscribers = HashMap::default();
        subscribers.insert(
            beta.clone(),
            PastSatsA {
                satisfactions: vec![],
                parked: vec![PastSeqA { tp: 1, seq: 1 }],
                min_tp: Some(1),
                max_tp: Some(1),
            },
        );
        let mut ds = NegativeBetaAlphaSequenceAInf {
            satisfactions: alpha,
            subscribers,
            interval: TimeInterval::new(2, TS::INFINITY),
        };
        let mut obs = identity_obs(20);
        let mut st = stats();

        // Run 2..=4 is final at cut 10 and ts(4) = 4 >= ts(1) + 2.
        assert_eq!(CleanUp::Keep, ds.clean_up(10, &mut obs, &mut st));
        assert_eq!(ds.subscribers[&beta].parked, vec![PastSeqA { tp: 1, seq: 1 }]);
        // The alpha at 5 that ends its run is kept too.
        assert!(!ds.satisfactions.contains(5) && ds.satisfactions.contains(4));
    }
}
