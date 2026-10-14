#[cfg(test)]
mod until_next_clean_up_rules_test {
    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::init_overlap_free_partial_future;
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange;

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

    // A UNTIL [0,*) B: a key that only ever saw a beta. With no alpha at or
    // below the cut, no beta still to come reaches back past it, so the key
    // is finished once its verdicts lie below the cut. has_gap answers None
    // for a sequence that never held a run, which kept such keys for good.
    #[test]
    fn unbounded_until_beta_only_key_is_removed() {
        let mut ds = init_overlap_free_partial_future(TimeInterval::new(0, TS::INFINITY));
        let mut obs = identity_obs(20);
        let mut st = stats();
        ds.insert_beta(&vec![Int(7)], 5, &mut obs, &mut st);
        assert_eq!(None, ds.has_gap(15));
        assert_eq!(CleanUp::CleanUp, ds.clean_up(15, &mut st));
    }

    // A UNTIL [2,*) B: with no alpha a beta's window holds no position, so
    // it parks. The gap stand-in drains runs only, and a parked beta keeps
    // its key: on tp-interval nothing converts or drops parked betas before
    // the end-of-stream flush (development does it below the frontier with
    // dab32af3, which is not ported).
    #[test]
    fn unbounded_until_parked_beta_keeps_its_key() {
        let mut ds = init_overlap_free_partial_future(TimeInterval::new(2, TS::INFINITY));
        let mut obs = identity_obs(20);
        let mut st = stats();
        assert!(ds.insert_beta(&vec![Int(7)], 5, &mut obs, &mut st).is_empty());
        assert_eq!(CleanUp::Keep, ds.clean_up(15, &mut st));
    }

    // The gap stand-in applies only when the key has no alpha: a key whose
    // alpha run reaches the cut keeps a beta that run leads into.
    #[test]
    fn unbounded_until_key_with_alpha_at_the_cut_is_kept() {
        let mut ds = init_overlap_free_partial_future(TimeInterval::new(0, TS::INFINITY));
        let mut obs = identity_obs(20);
        let mut st = stats();
        ds.insert_alpha(vec![TransmissionRange::Multiple(10, 15)], &mut obs, &mut st);
        ds.insert_beta(&vec![Int(7)], 16, &mut obs, &mut st);
        assert_eq!(Some(9), ds.has_gap(15));
        assert_eq!(CleanUp::Keep, ds.clean_up(15, &mut st));
    }

    // NEXT's clean-up bound. The operator prunes its observation sequence to
    // one step behind the frontier. A bound that trails the frontier by the
    // window looks up a timestamp already pruned and gets None, so a bounded
    // NEXT never cleaned up. The one-step bound (window 0) resolves.
    #[test]
    fn next_bound_resolves_on_the_pruned_observation_sequence() {
        let mut obs = identity_obs(20);
        obs.clean_up_tp(18);
        assert_eq!(None, safe_cut_off(19, 4, &mut obs));
        assert_eq!(Some(19), safe_cut_off(19, 0, &mut obs));
    }
}
