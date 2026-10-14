#[cfg(test)]
mod neg_until_clean_up_rules_test {
    use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::init_overlap_free_future_neg_until;
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::SettledCut;

    fn bounded() -> [TimeInterval; 2] {
        [TimeInterval::new(0, TS::new(10)), TimeInterval::new(2, TS::new(6))]
    }

    fn unbounded() -> [TimeInterval; 2] {
        [TimeInterval::new(0, TS::INFINITY), TimeInterval::new(2, TS::INFINITY)]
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

    // What the operator passes: the first tp at or above ts(cut) - b.
    fn dead_below(interval: TimeInterval, cut: usize, obs: &mut ObservationSequence) -> Option<usize> {
        safe_cut_off(cut, interval.get_raw_end(), obs)
    }

    #[test]
    fn dead_below_is_the_window_behind_the_cut() {
        let mut obs = identity_obs(30);
        assert_eq!(Some(10), dead_below(TimeInterval::new(0, TS::new(10)), 20, &mut obs));
        assert_eq!(Some(14), dead_below(TimeInterval::new(2, TS::new(6)), 20, &mut obs));
    }

    // An alpha behind every window a later beta can have is dead. The
    // sequence of NOT-alpha runs always ends in an unbounded run, so the old
    // emptiness test never let any NOT UNTIL key go.
    #[test]
    fn bounded_alpha_only_key_goes_once_the_alpha_is_behind_every_window() {
        for interval in bounded() {
            let mut ds = init_overlap_free_future_neg_until(interval);
            let mut obs = identity_obs(30);
            let mut st = stats();
            ds.insert_alpha(1, &mut obs);
            let d = dead_below(interval, 20, &mut obs);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(20, d, &mut st), "{:?}", interval);
        }
    }

    // A later beta reaches back to the last alpha however far behind it is,
    // so an unbounded NOT UNTIL key keeps it.
    #[test]
    fn unbounded_alpha_only_key_stays() {
        for interval in unbounded() {
            let mut ds = init_overlap_free_future_neg_until(interval);
            let mut obs = identity_obs(30);
            let mut st = stats();
            ds.insert_alpha(1, &mut obs);
            assert_eq!(CleanUp::Keep, ds.clean_up(20, None, &mut st), "{:?}", interval);
        }
    }

    // An alpha at the bound is still inside a later beta's window. Right
    // below the bound it survives trimming only as the start of the last
    // run, which must not read as "no alpha".
    #[test]
    fn alpha_at_the_bound_keeps_the_key() {
        for interval in bounded() {
            let mut obs = identity_obs(30);
            let mut st = stats();
            let mut ds = init_overlap_free_future_neg_until(interval);
            ds.insert_alpha(10, &mut obs);
            assert_eq!(CleanUp::Keep, ds.clean_up(20, Some(10), &mut st), "{:?}", interval);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(21, Some(11), &mut st), "{:?}", interval);
            let mut ds = init_overlap_free_future_neg_until(interval);
            ds.insert_alpha(9, &mut obs);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(20, Some(10), &mut st), "{:?}", interval);
        }
    }

    // A beta's verdicts all lie at or below its tp. Once they are behind the
    // bound its run only served deduplication for positions no beta can
    // reach, and the key goes; before that it stays.
    #[test]
    fn bounded_beta_only_key_goes_once_its_run_is_behind_the_bound() {
        for interval in bounded() {
            let mut ds = init_overlap_free_future_neg_until(interval);
            let mut obs = identity_obs(40);
            let mut st = stats();
            ds.insert_beta(&vec![Int(7)], 15, &mut obs, &mut st);
            ds.compute_sats(&SettledCut::scalar(21), &mut obs, &mut st);
            assert_eq!(CleanUp::Keep, ds.clean_up(20, Some(10), &mut st), "{:?}", interval);
            assert!(ds.min_tp().is_some() || interval.get_start() == 0, "{:?}", interval);
            assert_eq!(CleanUp::CleanUp, ds.clean_up(35, Some(25), &mut st), "{:?}", interval);
            assert_eq!(None, ds.min_tp(), "{:?}", interval);
        }
    }

    // [2,6]: beta at 1 whose window holds no time point (ts 1 - 2 < 0). It
    // stays parked, owes nothing, and used to keep its key for good.
    #[test]
    fn a_b_parked_beta_behind_the_bound_is_dropped() {
        let interval = TimeInterval::new(2, TS::new(6));
        let mut ds = init_overlap_free_future_neg_until(interval);
        let mut obs = identity_obs(30);
        let mut st = stats();
        ds.insert_beta(&vec![Int(7)], 1, &mut obs, &mut st);
        assert!(ds.compute_sats(&SettledCut::scalar(21), &mut obs, &mut st).iter().all(|(_, v)| v.is_empty()));
        assert_eq!(Some(1), ds.min_tp());
        assert_eq!(CleanUp::CleanUp, ds.clean_up(20, Some(14), &mut st));
        assert_eq!(None, ds.min_tp());
    }

    // The emitted verdicts do not depend on clean-up having run: a beta
    // after a clean-up that removed the key's earlier alpha still stops at
    // the window edge.
    #[test]
    fn beta_after_a_removed_key_is_bounded_by_its_window() {
        let interval = TimeInterval::new(0, TS::new(10));
        let mut ds = init_overlap_free_future_neg_until(interval);
        let mut obs = identity_obs(40);
        let mut st = stats();
        ds.insert_alpha(1, &mut obs);
        assert_eq!(CleanUp::CleanUp, ds.clean_up(20, Some(10), &mut st));
        let mut ds = init_overlap_free_future_neg_until(interval);
        let beta = vec![Int(7)];
        let mut emitted: Vec<usize> = ds
            .insert_beta(&beta, 25, &mut obs, &mut st)
            .into_iter()
            .flatten()
            .collect();
        for (tuple, ranges) in ds.compute_sats(&SettledCut::scalar(26), &mut obs, &mut st) {
            assert_eq!(tuple, beta);
            emitted.extend(ranges.into_iter().flatten());
        }
        emitted.sort();
        assert_eq!(emitted, (15..26).collect::<Vec<_>>());
    }

    // Interval model: a live island at 18..=19 on the alpha plane, settled
    // around it up to 33. A beta at 21 reaches down only to the island until
    // it settles. The operator's cut is the settled prefix (17), so the bound
    // lies below the island and the run stays; once the island settles with
    // no alpha, the run reaches its window edge (ts 21 - 10). The verdicts
    // equal those of a run never cleaned. A bound taken from a settled tp
    // above the island (safe_cut_off(33) = 23) would have dropped the run and
    // lost 11..=19.
    #[test]
    fn a_run_blocked_by_a_live_island_survives_clean_up() {
        use crate::types::TDataTime;
        use timely::progress::Antichain;
        let interval = TimeInterval::new(0, TS::new(10));
        let island = Antichain::from(vec![TDataTime::covering(18, 19), TDataTime::open(34)]);
        let with_island = SettledCut::from_frontiers(&[island.borrow()], 34);
        let mut emitted_by_mode = Vec::new();
        for clean in [false, true] {
            let mut ds = init_overlap_free_future_neg_until(interval);
            let mut obs = identity_obs(40);
            let mut st = stats();
            let beta = vec![Int(7)];
            let mut emitted: Vec<usize> = ds
                .insert_beta(&beta, 21, &mut obs, &mut st)
                .into_iter()
                .flatten()
                .collect();
            for (_, ranges) in ds.compute_sats(&with_island, &mut obs, &mut st) {
                emitted.extend(ranges.into_iter().flatten());
            }
            emitted.sort();
            assert_eq!(emitted, vec![20, 21]);
            if clean {
                let d = dead_below(interval, 17, &mut obs);
                assert_eq!(Some(7), d);
                assert_eq!(CleanUp::Keep, ds.clean_up(17, d, &mut st));
                assert_eq!(Some(21), ds.min_tp());
            }
            for (_, ranges) in ds.compute_sats(&SettledCut::scalar(34), &mut obs, &mut st) {
                emitted.extend(ranges.into_iter().flatten());
            }
            emitted.sort();
            emitted_by_mode.push(emitted);
        }
        assert_eq!(emitted_by_mode[0], (11..22).collect::<Vec<_>>());
        assert_eq!(emitted_by_mode[0], emitted_by_mode[1]);
    }
}
