#[cfg(test)]
mod test_obs_seq {
    use crate::operators::data_structures::observation_sequence::InfinityIntervals::{
        InfInterval, Interval, Literal,
    };
    use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Empty;
    use crate::operators::data_structures::observation_sequence::TimeMode::{Future, Past};
    use crate::operators::data_structures::observation_sequence::{
        binary_search_tp, compare, find_index_tp, inside_tp, InfinityIntervalsReturn,
        ObservationSequence, TimeSeq,
    };
    use itertools::Itertools;

    extern crate itertools;

    // A time point that never gets a timestamp (no fact carried it) leaves an
    // unknown stretch between its known neighbours. The timestamp prune used to
    // stop at the first such stretch, so the history of a trace with empty time
    // points was never pruned again; it now passes a stretch whose upper bound
    // lies at or below the bound, and still stops at one that may lie above it.
    #[test]
    fn clean_up_ts_passes_unknown_stretches_below_the_bound() {
        let mut obs = ObservationSequence::init();
        for (tp, ts) in [(0, 0), (2, 2), (3, 3), (5, 5), (6, 6)] {
            obs.insert(tp, ts);
        }
        assert_eq!(
            obs.to_flat(),
            vec![
                Literal(0, 0),
                Interval(1, 1, 0, 2),
                Literal(2, 2),
                Literal(3, 3),
                Interval(4, 4, 3, 5),
                Literal(5, 5),
                Literal(6, 6),
                InfInterval(7, 6),
            ]
        );
        obs.clean_up_ts(3);
        assert_eq!(
            obs.to_flat(),
            vec![
                Interval(4, 4, 3, 5),
                Literal(5, 5),
                Literal(6, 6),
                InfInterval(7, 6),
            ]
        );
        // tp 4 may carry a timestamp up to 5: it stays below a bound of 4
        obs.clean_up_ts(4);
        assert_eq!(obs.to_flat()[0], Interval(4, 4, 3, 5));
        obs.clean_up_ts(5);
        assert_eq!(obs.to_flat(), vec![Literal(6, 6), InfInterval(7, 6)]);
        assert_eq!(obs.associated_interval_tp(6), InfinityIntervalsReturn::Literal(6));
    }

    #[test]
    fn assoc_lower_bound_test() {
        let intervals = vec![
            Interval(0, 9, 0, 10),
            Literal(10, 10),
            Literal(11, 11),
            Literal(12, 12),
            InfInterval(13, 12),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Literal(10),
            obs.associated_upper_bound_ts(10)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(11),
            obs.associated_upper_bound_ts(11)
        );
    }

    // Regression for UNTIL [a,inf) under-reporting: the upper bound of a ts that
    // never occurs (tie or jump hole between two resolved Literals) is the
    // predecessor, and an exact hit on a duplicated ts is the run's greatest tp.
    #[test]
    fn assoc_upper_bound_hole_and_duplicate_run() {
        let intervals = vec![
            Literal(0, 0),
            Literal(1, 1),
            Literal(2, 3),
            Literal(3, 3),
            Literal(4, 10),
            InfInterval(5, 10),
        ];
        let mut obs = ObservationSequence::from_flat(intervals);

        // hole between Literals (ts 2 absent: jump 1 -> 3)
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_upper_bound_ts(2)
        );
        // holes above a tie run (ts 4..9 absent: jump 3 -> 10)
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(4)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(9)
        );
        // exact hit on the duplicated ts 3 must return the run's greatest tp
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(3)
        );
    }

    // Regression for ONCE/SINCE/EVENTUALLY [a,inf) verdict loss (symmetric twin
    // of assoc_upper_bound_hole_and_duplicate_run): the lower bound of a
    // duplicated ts is the run's SMALLEST tp (the binary search may land
    // mid-run), a ts-hole resolves to the successor Literal, and a landing on a
    // leading unresolved gap must scan forward instead of returning Empty.
    #[test]
    fn assoc_lower_bound_hole_and_duplicate_run() {
        let intervals = vec![
            Literal(0, 0),
            Literal(1, 10),
            Literal(2, 10),
            Literal(3, 10),
            Literal(4, 10),
            Literal(5, 10),
            InfInterval(6, 10),
        ];
        let mut obs = ObservationSequence::from_flat(intervals);

        // exact hit on the duplicated ts 10 must return the run's smallest tp
        // (the binary search probe lands on tp 3)
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_lower_bound_ts(10)
        );
        // hole between Literals (ts 1..9 absent: jump 0 -> 10): the successor
        // is the run's first tp
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_lower_bound_ts(4)
        );
        // above every resolved ts
        assert_eq!(Empty, obs.associated_lower_bound_ts(11));

        // pure-OOO start: landing index 0 on a leading unresolved gap must scan
        // forward to the first resolved Literal instead of demanding an exact
        // ts match at index 0
        let intervals = vec![
            Interval(0, 4, 0, 100),
            Literal(5, 100),
            InfInterval(6, 100),
        ];
        let mut obs = ObservationSequence::from_flat(intervals);
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_lower_bound_ts(40)
        );

        // gap whose low_ts ties with the query: the answer is the FIRST tp of
        // the tied Literal run before the gap, not the last (tp-1)
        let intervals = vec![
            Literal(0, 0),
            Literal(1, 10),
            Literal(2, 10),
            Interval(3, 4, 10, 20),
            Literal(5, 20),
            Literal(6, 21),
            InfInterval(7, 21),
        ];
        let mut obs = ObservationSequence::from_flat(intervals);
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_lower_bound_ts(10)
        );
    }

    #[test]
    fn test_range_query() {
        let intervals = vec![
            Literal(0, 0),        //0
            Literal(1, 1),        //1
            Interval(2, 2, 1, 3), //2
            Literal(3, 3),        //3
            Literal(4, 4),        //4
            InfInterval(5, 4),
        ]; //5
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            vec![
                Literal(0, 0),
                Literal(1, 1),
                Interval(2, 2, 1, 3),
                Literal(3, 3),
            ],
            obs.range_query(0, 3)
        );
        assert_eq!(vec![Literal(0, 0)], obs.range_query(0, 0));
        assert_eq!(vec![InfInterval(5, 4)], obs.range_query(1000, 1200));

        println!("-----------------");

        let intervals = vec![
            Literal(0, 0),                // 0
            Literal(1, 1),                // 1
            Literal(2, 1),                // 2
            Literal(3, 1),                // 3
            Interval(4, 99, 1, 100),      // 4
            Literal(100, 100),            // 5
            Interval(101, 199, 100, 200), // 6
            Literal(200, 200),            // 7
            InfInterval(201, 200),
        ]; // 8
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            vec![Interval(101, 199, 100, 200)],
            obs.range_query(101, 199)
        );
        assert_eq!(
            vec![Interval(101, 199, 100, 200), Literal(200, 200)],
            obs.range_query(101, 200)
        );
        assert_eq!(intervals, obs.range_query(0, 202));
    }

    #[test]
    fn test_associated_upper() {
        let intervals = vec![
            Literal(0, 0),        //0
            Literal(1, 1),        //1
            Interval(2, 2, 1, 3), //2
            Literal(3, 3),        //3
            Literal(4, 4),        //4
            InfInterval(5, 4),
        ]; //5
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_upper_bound_ts(0)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_upper_bound_ts(1)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_upper_bound_ts(2)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(3)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(4),
            obs.associated_upper_bound_ts(4)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(4),
            obs.associated_upper_bound_ts(10)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(4),
            obs.associated_upper_bound_ts(1000)
        );

        println!("-----------------");

        let intervals = vec![
            Literal(0, 0),                // 0
            Literal(1, 1),                // 1
            Literal(2, 1),                // 2
            Literal(3, 1),                // 3
            Interval(4, 99, 1, 100),      // 4
            Literal(100, 100),            // 5
            Interval(101, 199, 100, 200), // 6
            Literal(200, 200),            // 7
            InfInterval(201, 200),
        ]; // 8
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_upper_bound_ts(0)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(1)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(2)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(3)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(4)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(50)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_upper_bound_ts(100)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_upper_bound_ts(150)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_upper_bound_ts(200)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_upper_bound_ts(1000)
        );

        println!("-----------------");

        let intervals = vec![
            Literal(0, 0),                // 0
            Literal(1, 1),                // 1
            Literal(2, 1),                // 2
            Interval(3, 4, 1, 1),         // 3
            Literal(5, 1),                // 4
            Interval(6, 99, 1, 100),      // 5
            Literal(100, 100),            // 6
            Interval(101, 199, 100, 200), // 7
            Literal(200, 200),            // 8
            InfInterval(201, 200),
        ]; // 9
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_upper_bound_ts(0)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_upper_bound_ts(1)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_upper_bound_ts(2)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_upper_bound_ts(3)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_upper_bound_ts(4)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(5),
            obs.associated_upper_bound_ts(50)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_upper_bound_ts(100)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_upper_bound_ts(150)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_upper_bound_ts(200)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_upper_bound_ts(1000)
        );

        let intervals = vec![
            Literal(0, 0),
            Interval(1, 2, 0, 3),
            Literal(3, 3),
            Literal(4, 4),
            InfInterval(5, 4),
        ];

        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_upper_bound_ts(2)
        );
    }

    #[test]
    fn test_associated_low() {
        let intervals = vec![
            Literal(0, 0),                // 0
            Literal(1, 1),                // 1
            Interval(2, 99, 1, 100),      // 2
            Literal(100, 100),            // 3
            Interval(101, 199, 100, 200), // 4
            Literal(200, 200),            // 5
            InfInterval(201, 200),
        ]; // 6
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        // TS 1 to 100 => TP 1 to 100
        // TS 1 to 150 => TP 1 to 100
        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_lower_bound_ts(0)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_lower_bound_ts(1)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_lower_bound_ts(80)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_lower_bound_ts(100)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_lower_bound_ts(200)
        );

        assert_eq!(Empty, obs.associated_lower_bound_ts(251)); // empty
        assert_eq!(Empty, obs.associated_lower_bound_ts(201)); // empty

        let intervals = vec![
            Literal(0, 0), // 0
            Literal(1, 1),
            Literal(2, 1), // 1
            Literal(3, 1),
            Interval(4, 99, 1, 100),      // 2
            Literal(100, 100),            // 3
            Interval(101, 199, 100, 200), // 4
            Literal(200, 200),            // 5
            InfInterval(201, 200),
        ]; // 6
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Interval(1, 3),
            obs.associated_interval_ts_exact(1, 1, Future)
        );
        assert_eq!(
            InfinityIntervalsReturn::Interval(1, 3),
            obs.associated_interval_ts_exact(1, 1, Future)
        );

        let intervals = vec![
            Interval(0, 0, 0, 1),
            Literal(1, 1),
            Literal(2, 2),
            Literal(3, 3),
            Interval(4, 4, 3, 5),
            Literal(5, 5),
            Literal(6, 6),
            Literal(7, 7),
            Literal(8, 8),
            Literal(9, 9),
            Literal(10, 10),
            Literal(11, 11),
            Interval(12, 12, 11, 13),
            Literal(13, 13),
            Interval(14, 15, 13, 16),
            Literal(16, 16),
            Literal(17, 17),
            Literal(18, 18),
            Literal(19, 19),
            Literal(20, 20),
            Literal(21, 21),
            Interval(22, 26, 21, 27),
            Literal(27, 27),
            Literal(28, 28),
            Literal(29, 29),
            Literal(30, 30),
            Literal(31, 31),
            Interval(32, 32, 31, 33),
            Literal(33, 33),
            Interval(34, 35, 33, 36),
            Literal(36, 36),
            Literal(37, 37),
            Interval(38, 38, 37, 39),
            Literal(39, 39),
            Literal(40, 40),
            Interval(41, 41, 40, 42),
            Literal(42, 42),
            Literal(43, 43),
            Literal(44, 44),
            Interval(45, 45, 44, 46),
            Literal(46, 46),
            Literal(47, 47),
            Literal(48, 48),
            Literal(49, 49),
            InfInterval(50, 49),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_upper_bound_ts(3)
        );
    }

    #[test]
    fn test_associated_low2_past() {
        let intervals = vec![
            Interval(0, 99, 0, 100),      // 0
            Literal(100, 100),            // 1
            Interval(101, 199, 100, 200), // 2
            Literal(200, 200),            // 3
            InfInterval(201, 200),
        ]; // 4
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        // TS 1 to 100 => TP 1 to 100
        // TS 1 to 150 => TP 1 to 100
        assert_eq!(Empty, obs.associated_interval_ts_exact(0, 0, Past));
        assert_eq!(Empty, obs.associated_interval_ts_exact(1, 1, Past));

        assert_eq!(Empty, obs.associated_interval_ts_exact(80, 80, Past));
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_interval_ts_exact(100, 100, Past)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_interval_ts_exact(200, 200, Past)
        );

        let intervals = vec![
            Interval(0, 0, 1, 1),
            Literal(2, 1), // 1
            Literal(3, 1),
            Interval(4, 99, 1, 100),      // 2
            Literal(100, 100),            // 3
            Interval(101, 199, 100, 200), // 4
            Literal(200, 200),            // 5
            InfInterval(201, 200),
        ]; // 6
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Interval(2, 3),
            obs.associated_interval_ts_exact(1, 1, Past)
        );

        let intervals = vec![
            Interval(0, 0, 0, 1),
            Literal(1, 1),
            Literal(2, 2),
            Literal(3, 3),
            Interval(4, 4, 3, 5),
            Literal(5, 5),
            Literal(6, 6),
            Literal(7, 7),
            Literal(8, 8),
            Literal(9, 9),
            Literal(10, 10),
            Literal(11, 11),
            Interval(12, 12, 11, 13),
            Literal(13, 13),
            Interval(14, 15, 13, 16),
            Literal(16, 16),
            Literal(17, 17),
            Literal(18, 18),
            Literal(19, 19),
            Literal(20, 20),
            Literal(21, 21),
            Interval(22, 26, 21, 27),
            Literal(27, 27),
            Literal(28, 28),
            Literal(29, 29),
            Literal(30, 30),
            Literal(31, 31),
            Interval(32, 32, 31, 33),
            Literal(33, 33),
            Interval(34, 35, 33, 36),
            Literal(36, 36),
            Literal(37, 37),
            Interval(38, 38, 37, 39),
            Literal(39, 39),
            Literal(40, 40),
            Interval(41, 41, 40, 42),
            Literal(42, 42),
            Literal(43, 43),
            Literal(44, 44),
            Interval(45, 45, 44, 46),
            Literal(46, 46),
            Literal(47, 47),
            Literal(48, 48),
            Literal(49, 49),
            InfInterval(50, 49),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_interval_ts_exact(3, 3, Past)
        );

        let intervals = vec![
            Interval(0, 9, 0, 10),
            Literal(10, 10),
            Literal(11, 11),
            InfInterval(12, 11),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());
        assert_eq!(
            InfinityIntervalsReturn::Literal(10),
            obs.associated_interval_ts_exact(10, 10, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Interval(10, 11),
            obs.associated_interval_ts_exact(10, 11, Past)
        );
    }

    #[test]
    fn test_associated_low2_future() {
        let intervals = vec![
            Interval(0, 99, 0, 100),      // 0
            Literal(100, 100),            // 1
            Interval(101, 199, 100, 200), // 2
            Literal(200, 200),            // 3
            InfInterval(201, 200),
        ]; // 4
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        // TS 1 to 100 => TP 1 to 100
        // TS 1 to 150 => TP 1 to 100
        assert_eq!(Empty, obs.associated_interval_ts_exact(0, 0, Future));
        assert_eq!(Empty, obs.associated_interval_ts_exact(1, 1, Future));

        assert_eq!(Empty, obs.associated_interval_ts_exact(80, 80, Future));
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_interval_ts_exact(100, 100, Future)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_interval_ts_exact(200, 200, Future)
        );

        let intervals = vec![
            Interval(0, 0, 1, 1),
            Literal(2, 1), // 1
            Literal(3, 1),
            Interval(4, 99, 1, 100),      // 2
            Literal(100, 100),            // 3
            Interval(101, 199, 100, 200), // 4
            Literal(200, 200),            // 5
            InfInterval(201, 200),
        ]; // 6
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        assert_eq!(
            InfinityIntervalsReturn::Interval(2, 3),
            obs.associated_interval_ts_exact(1, 1, Future)
        );

        let intervals = vec![
            Interval(0, 0, 0, 1),
            Literal(1, 1),
            Literal(2, 2),
            Literal(3, 3),
            Interval(4, 4, 3, 5),
            Literal(5, 5),
            Literal(6, 6),
            Literal(7, 7),
            Literal(8, 8),
            Literal(9, 9),
            Literal(10, 10),
            Literal(11, 11),
            Interval(12, 12, 11, 13),
            Literal(13, 13),
            Interval(14, 15, 13, 16),
            Literal(16, 16),
            Literal(17, 17),
            Literal(18, 18),
            Literal(19, 19),
            Literal(20, 20),
            Literal(21, 21),
            Interval(22, 26, 21, 27),
            Literal(27, 27),
            Literal(28, 28),
            Literal(29, 29),
            Literal(30, 30),
            Literal(31, 31),
            Interval(32, 32, 31, 33),
            Literal(33, 33),
            Interval(34, 35, 33, 36),
            Literal(36, 36),
            Literal(37, 37),
            Interval(38, 38, 37, 39),
            Literal(39, 39),
            Literal(40, 40),
            Interval(41, 41, 40, 42),
            Literal(42, 42),
            Literal(43, 43),
            Literal(44, 44),
            Interval(45, 45, 44, 46),
            Literal(46, 46),
            Literal(47, 47),
            Literal(48, 48),
            Literal(49, 49),
            InfInterval(50, 49),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());
        assert_eq!(
            InfinityIntervalsReturn::Literal(3),
            obs.associated_interval_ts_exact(3, 3, Future)
        );

        let intervals = vec![
            Interval(0, 9, 0, 10),
            Literal(10, 10),
            Literal(11, 11),
            InfInterval(12, 11),
        ];
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());
        assert_eq!(
            InfinityIntervalsReturn::Literal(10),
            obs.associated_interval_ts_exact(10, 10, Future)
        );
        assert_eq!(
            InfinityIntervalsReturn::Interval(10, 11),
            obs.associated_interval_ts_exact(10, 11, Future)
        );
    }

    #[test]
    fn test_associated_interval_ts() {
        let intervals = vec![
            Literal(0, 0),                // 0
            Literal(1, 1),                // 1
            Interval(2, 99, 1, 100),      // 2
            Literal(100, 100),            // 3
            Interval(101, 199, 100, 200), // 4
            Literal(200, 200),            // 5
            InfInterval(201, 200),
        ]; // 6
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals.clone());

        // TS 1 to 100 => TP 1 to 100
        // TS 1 to 150 => TP 1 to 100
        assert_eq!(
            InfinityIntervalsReturn::Interval(1, 100),
            obs.associated_interval_ts_exact(1, 100, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Interval(1, 100),
            obs.associated_interval_ts_exact(1, 150, Past)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(0),
            obs.associated_interval_ts_exact(0, 0, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_interval_ts_exact(1, 1, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_interval_ts_exact(1, 2, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(1),
            obs.associated_interval_ts_exact(1, 99, Past)
        );

        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_interval_ts_exact(80, 100, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_interval_ts_exact(100, 100, Past)
        );
        assert_eq!(
            InfinityIntervalsReturn::Literal(100),
            obs.associated_interval_ts_exact(100, 102, Past)
        );

        assert_eq!(
            InfinityIntervalsReturn::Interval(0, 200),
            obs.associated_interval_ts_exact(0, 250, Past)
        ); // 0 to 200
        assert_eq!(
            InfinityIntervalsReturn::Interval(0, 100),
            obs.associated_interval_ts_exact(0, 199, Past)
        ); // 0 to 100
        assert_eq!(
            InfinityIntervalsReturn::Interval(0, 100),
            obs.associated_interval_ts_exact(0, 101, Past)
        ); // 0 to 100
        assert_eq!(
            InfinityIntervalsReturn::Interval(0, 1),
            obs.associated_interval_ts_exact(0, 3, Past)
        ); // 0 to 100

        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_interval_ts_exact(199, 200, Past)
        ); // 200
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_interval_ts_exact(200, 200, Past)
        ); // 200
        assert_eq!(
            InfinityIntervalsReturn::Literal(200),
            obs.associated_interval_ts_exact(200, 201, Past)
        );

        assert_eq!(Empty, obs.associated_interval_ts_exact(251, 255, Past)); // empty
        assert_eq!(Empty, obs.associated_interval_ts_exact(201, 201, Past)); // empty
                                                                             // fully contained in the query interval
    }

    #[test]
    fn clean_up_test() {
        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(vec![
            Literal(0, 0),
            Literal(1, 1),
            Interval(2, 99, 1, 100),
            Literal(100, 100),
            Interval(101, 199, 100, 200),
            Literal(200, 200),
            InfInterval(201, 200),
        ]);
        obs.clean_up_tp(0);
        assert_eq!(
            obs.to_flat(),
            vec![
                Literal(0, 0),
                Literal(1, 1),
                Interval(2, 99, 1, 100),
                Literal(100, 100),
                Interval(101, 199, 100, 200),
                Literal(200, 200),
                InfInterval(201, 200)
            ]
        );

        let intervals = vec![
            Literal(1, 1),
            Literal(2, 2),
            Literal(3, 3),
            Literal(4, 4),
            Literal(5, 5),
            Literal(6, 6),
            InfInterval(7, 6),
        ];
        obs = ObservationSequence::from_flat(intervals.clone());

        obs.clean_up_tp(2);
        assert_eq!(
            obs.to_flat(),
            vec![
                Literal(2, 2),
                Literal(3, 3),
                Literal(4, 4),
                Literal(5, 5),
                Literal(6, 6),
                InfInterval(7, 6)
            ]
        );
        obs.clean_up_tp(5);
        assert_eq!(
            obs.to_flat(),
            vec![Literal(5, 5), Literal(6, 6), InfInterval(7, 6)]
        );

        obs = ObservationSequence::from_flat(intervals);
        obs.clean_up_tp(6);
        assert_eq!(obs.to_flat(), vec![Literal(6, 6), InfInterval(7, 6)]);

        obs = ObservationSequence::from_flat(vec![
            Literal(1, 1),
            Literal(2, 2),
            Literal(3, 3),
            Literal(4, 4),
            Literal(5, 5),
            Literal(6, 6),
            InfInterval(7, 6),
        ]);
        obs.clean_up_tp(1);
        assert_eq!(
            obs.to_flat(),
            vec![
                Literal(1, 1),
                Literal(2, 2),
                Literal(3, 3),
                Literal(4, 4),
                Literal(5, 5),
                Literal(6, 6),
                InfInterval(7, 6)
            ]
        );
    }

    #[test]
    fn associated_interval_tp_test() {
        let intervals = vec![
            (Literal(0, 0)),
            (Literal(1, 1)),
            (Interval(2, 99, 1, 100)),
            (Literal(100, 100)),
            (Interval(101, 199, 100, 200)),
            (Literal(200, 200)),
            (InfInterval(201, 200)),
        ];

        let mut obs = ObservationSequence::init();
        obs = ObservationSequence::from_flat(intervals);

        assert_eq!(
            obs.associated_interval_tp(0),
            InfinityIntervalsReturn::Literal(0)
        );
        assert_eq!(
            obs.associated_interval_tp(1),
            InfinityIntervalsReturn::Literal(1)
        );
        assert_eq!(
            obs.associated_interval_tp(50),
            InfinityIntervalsReturn::Interval(1, 100)
        );
        assert_eq!(
            obs.associated_interval_tp(100),
            InfinityIntervalsReturn::Literal(100)
        );
        assert_eq!(
            obs.associated_interval_tp(150),
            InfinityIntervalsReturn::Interval(100, 200)
        );
        assert_eq!(
            obs.associated_interval_tp(200),
            InfinityIntervalsReturn::Literal(200)
        );
        assert_eq!(obs.associated_interval_tp(250), Empty);

        let intervals1 = vec![
            (Literal(0, 10)),
            (Literal(1, 11)),
            (Literal(2, 11)),
            (Literal(3, 12)),
            (Literal(4, 24)),
            (Literal(5, 100)),
            (InfInterval(6, 100)),
        ];

        obs = ObservationSequence::from_flat(intervals1);

        assert_eq!(
            obs.associated_interval_tp(0),
            InfinityIntervalsReturn::Literal(10)
        );
        assert_eq!(
            obs.associated_interval_tp(1),
            InfinityIntervalsReturn::Literal(11)
        );
        assert_eq!(
            obs.associated_interval_tp(2),
            InfinityIntervalsReturn::Literal(11)
        );
        assert_eq!(
            obs.associated_interval_tp(3),
            InfinityIntervalsReturn::Literal(12)
        );
        assert_eq!(
            obs.associated_interval_tp(4),
            InfinityIntervalsReturn::Literal(24)
        );
        assert_eq!(
            obs.associated_interval_tp(5),
            InfinityIntervalsReturn::Literal(100)
        );
        assert_eq!(obs.associated_interval_tp(250), Empty);
    }

    #[test]
    fn insert_property() {
        let correct = vec![
            (Literal(0, 0)),
            (Literal(1, 1)),
            (Interval(2, 99, 1, 100)),
            (Literal(100, 100)),
            (Interval(101, 199, 100, 200)),
            (Literal(200, 200)),
            (InfInterval(201, 200)),
        ];

        let items = vec![(0, 0), (1, 1), (100, 100), (200, 200)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn insert_property1() {
        let correct = vec![
            (Literal(0, 0)),
            (Literal(1, 1)),
            (Literal(2, 2)),
            (Literal(3, 3)),
            (Literal(4, 4)),
            (Literal(5, 5)),
            (Literal(6, 6)),
            (Literal(7, 7)),
            (Literal(8, 8)),
            (Literal(9, 9)),
            (InfInterval(10, 9)),
        ];

        let items = vec![
            (0, 0),
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (5, 5),
            (6, 6),
            (7, 7),
            (8, 8),
            (9, 9),
        ];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn insert_property2() {
        let correct = vec![
            (Literal(0, 10)),
            (Literal(1, 11)),
            (Literal(2, 11)),
            (Literal(3, 12)),
            (Literal(4, 24)),
            (Literal(5, 100)),
            (InfInterval(6, 100)),
        ];

        let items = vec![(0, 10), (1, 11), (2, 11), (3, 12), (4, 24), (5, 100)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn insert_property_2_variant() {
        let correct = vec![
            (Interval(0, 9, 0, 10)),
            (Literal(10, 10)),
            (Literal(11, 11)),
            (Literal(12, 11)),
            (Literal(13, 12)),
            (Literal(14, 24)),
            (Literal(15, 100)),
            (InfInterval(16, 100)),
        ];

        let items = vec![(10, 10), (11, 11), (12, 11), (13, 12), (14, 24), (15, 100)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }

            assert_eq!(
                InfinityIntervalsReturn::Literal(10),
                obs_seq.associated_interval_ts_exact(10, 10, Past)
            );
            assert_eq!(
                InfinityIntervalsReturn::Interval(10, 12),
                obs_seq.associated_interval_ts_exact(10, 11, Past)
            );
            assert_eq!(
                InfinityIntervalsReturn::Interval(10, 13),
                obs_seq.associated_interval_ts_exact(10, 14, Past)
            );

            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn insert_property_2_variant1() {
        let correct = vec![
            (Interval(0, 0, 0, 10)),
            (Literal(1, 10)),
            (Literal(2, 11)),
            (Literal(3, 11)),
            (Literal(4, 12)),
            (Literal(5, 24)),
            (InfInterval(6, 24)),
        ];

        let items = vec![(1, 10), (2, 11), (3, 11), (4, 12), (5, 24)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn insert_property4() {
        let correct = vec![
            (Literal(0, 10)),
            (Literal(1, 10)),
            (Interval(2, 99, 10, 1000)),
            (Literal(100, 1000)),
            (Interval(101, 199, 1000, 2000)),
            (Literal(200, 2000)),
            (InfInterval(201, 2000)),
        ];

        let items = vec![(0, 10), (1, 10), (100, 1000), (200, 2000)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp, ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.to_flat(), correct);
        }
    }

    #[test]
    fn obs_seq_init() {
        let obs_seq = ObservationSequence::init();
        assert_eq!(obs_seq.to_flat(), vec![InfInterval(0, 0)]);

        let obs_seq = ObservationSequence::init();
        assert_eq!(obs_seq.to_flat(), vec![InfInterval(0, 0)])
    }

    #[test]
    fn obs_seq_insert_init_case() {
        let mut obs_seq = ObservationSequence::init();
        obs_seq.insert(0, 1);
        assert_eq!(
            obs_seq.to_flat(),
            vec![(Literal(0, 1)), (InfInterval(1, 1))]
        );

        obs_seq = ObservationSequence::init();
        obs_seq.insert(10, 11);
        assert_eq!(
            obs_seq.to_flat(),
            vec![
                (Interval(0, 9, 0, 11)),
                (Literal(10, 11)),
                (InfInterval(11, 11))
            ]
        );
    }

    #[test]
    fn test_binary_search() {
        let single_literal = vec![Interval(0, 9, 0, 10), Literal(10, 10), InfInterval(11, 10)];
        let single_interval = vec![
            Interval(0, 9, 0, 10),
            Literal(10, 10),
            (Interval(10, 19, 10, 20)),
            Literal(19, 20),
            InfInterval(21, 20),
        ];
        let single_infinterval = vec![
            Interval(0, 9, 0, 10),
            Literal(10, 10),
            (InfInterval(11, 10)),
        ];

        // lesser
        assert_eq!(binary_search_tp(&single_literal, 0), 0);
        assert_eq!(binary_search_tp(&single_interval, 0), 0);
        assert_eq!(binary_search_tp(&single_infinterval, 0), 0);

        // equal
        assert_eq!(binary_search_tp(&single_literal, 10), 1);
        assert_eq!(binary_search_tp(&single_interval, 10), 2);
        assert_eq!(binary_search_tp(&single_interval, 15), 2);
        assert_eq!(binary_search_tp(&single_infinterval, 10), 1);

        // greater
        assert_eq!(binary_search_tp(&single_literal, 100), 2);
        assert_eq!(binary_search_tp(&single_interval, 100), 4);
        assert_eq!(binary_search_tp(&single_interval, 150), 4);

        let mixed_interval = vec![
            (Interval(0, 10, 10, 100)),
            (Literal(11, 110)),
            (Literal(12, 120)),
            (Interval(13, 99, 130, 990)),
            (InfInterval(100, 1000)),
        ];

        assert_eq!(binary_search_tp(&mixed_interval, 0), 0);
        assert_eq!(binary_search_tp(&mixed_interval, 5), 0);
        assert_eq!(binary_search_tp(&mixed_interval, 10), 0);

        assert_eq!(binary_search_tp(&mixed_interval, 11), 1);
        assert_eq!(binary_search_tp(&mixed_interval, 12), 2);

        assert_eq!(binary_search_tp(&mixed_interval, 13), 3);
        assert_eq!(binary_search_tp(&mixed_interval, 50), 3);
        assert_eq!(binary_search_tp(&mixed_interval, 99), 3);

        assert_eq!(binary_search_tp(&mixed_interval, 100), 4);
        assert_eq!(binary_search_tp(&mixed_interval, 100000), 4);
        assert_eq!(binary_search_tp(&mixed_interval, 100000000), 4);
    }

    #[test]
    fn test_find_index() {
        let single_literal = vec![(Literal(10, 10))];
        let single_interval = vec![(Interval(10, 20, 10, 20))];
        let single_infinterval = vec![(InfInterval(10, 10))];

        // lesser
        assert_eq!(find_index_tp(&single_literal, 0), 0);
        assert_eq!(find_index_tp(&single_interval, 0), 0);
        assert_eq!(find_index_tp(&single_infinterval, 0), 0);

        // equal
        assert_eq!(find_index_tp(&single_literal, 10), 0);
        assert_eq!(find_index_tp(&single_interval, 10), 0);
        assert_eq!(find_index_tp(&single_interval, 15), 0);
        assert_eq!(find_index_tp(&single_infinterval, 10), 0);

        // greater
        assert_eq!(find_index_tp(&single_literal, 100), 1);
        assert_eq!(find_index_tp(&single_interval, 100), 1);
        assert_eq!(find_index_tp(&single_interval, 150), 1);

        let mixed_interval = vec![
            (Interval(0, 10, 10, 100)),
            (Literal(11, 110)),
            (Literal(12, 120)),
            (Interval(13, 99, 130, 990)),
            (InfInterval(100, 1000)),
        ];

        assert_eq!(find_index_tp(&mixed_interval, 0), 0);
        assert_eq!(find_index_tp(&mixed_interval, 5), 0);
        assert_eq!(find_index_tp(&mixed_interval, 10), 0);

        assert_eq!(find_index_tp(&mixed_interval, 11), 1);
        assert_eq!(find_index_tp(&mixed_interval, 12), 2);

        assert_eq!(find_index_tp(&mixed_interval, 13), 3);
        assert_eq!(find_index_tp(&mixed_interval, 50), 3);
        assert_eq!(find_index_tp(&mixed_interval, 99), 3);
        assert_eq!(find_index_tp(&mixed_interval, 100), 4);
        assert_eq!(find_index_tp(&mixed_interval, 100000), 4);
        assert_eq!(find_index_tp(&mixed_interval, 100000000), 4);
    }

    #[test]
    fn test_compare() {
        // less
        assert_eq!(compare(&Literal(1, 1), 0), -1);
        assert_eq!(compare(&Literal(100, 100), 99), -1);
        assert_eq!(compare(&Interval(10, 20, 10, 20), 9), -1);
        assert_eq!(compare(&Interval(102, 200, 102, 200), 21), -1);
        assert_eq!(compare(&InfInterval(1, 1), 0), -1);
        assert_eq!(compare(&InfInterval(10, 10), 9), -1);

        // equal
        assert_eq!(compare(&Literal(1, 1), 1), 0);
        assert_eq!(compare(&Literal(100, 100), 100), 0);
        assert_eq!(compare(&Interval(10, 20, 10, 20), 15), 0);
        assert_eq!(compare(&Interval(102, 200, 102, 200), 121), 0);
        assert_eq!(compare(&InfInterval(1, 1), 1), 0);
        assert_eq!(compare(&InfInterval(10, 10), 19), 0);

        // greater
        assert_eq!(compare(&Literal(1, 1), 2), 1);
        assert_eq!(compare(&Literal(100, 100), 101), 1);
        assert_eq!(compare(&Interval(10, 20, 10, 20), 115), 1);
        assert_eq!(compare(&Interval(102, 200, 102, 200), 1121), 1);
        // no InfInterval cases since there is no timestamp greater inf
    }

    #[test]
    fn test_inside() {
        // not cases
        assert_eq!(inside_tp(&Literal(1, 1), 0), false);
        assert_eq!(inside_tp(&Literal(100, 100), 101), false);
        assert_eq!(inside_tp(&Interval(10, 20, 10, 20), 21), false);
        assert_eq!(inside_tp(&Interval(102, 200, 102, 200), 21), false);
        assert_eq!(inside_tp(&InfInterval(1, 1), 0), false);
        assert_eq!(inside_tp(&InfInterval(10, 10), 9), false);

        // corner cases
        assert_eq!(inside_tp(&Literal(1, 1), 1), true);
        assert_eq!(inside_tp(&Literal(100, 100), 100), true);
        assert_eq!(inside_tp(&Interval(10, 20, 10, 20), 20), true);
        assert_eq!(inside_tp(&Interval(102, 200, 102, 200), 102), true);
        assert_eq!(inside_tp(&InfInterval(1, 1), 1), true);
        assert_eq!(inside_tp(&InfInterval(10, 10), 10), true);

        // inside cases
        assert_eq!(inside_tp(&Literal(10000, 10000), 10000), true);
        assert_eq!(inside_tp(&Literal(0, 0), 0), true);
        assert_eq!(inside_tp(&Interval(10, 20, 10, 20), 15), true);
        assert_eq!(inside_tp(&Interval(102, 200, 102, 200), 151), true);
        assert_eq!(inside_tp(&InfInterval(1, 1), 1), true);
        assert_eq!(inside_tp(&InfInterval(10, 10), 10), true);
    }

    #[test]
    fn assoc_lower_bound_crosses_pinned_gap_in_tied_run() {
        // Bug 3 Defect 1 (data/OpenBugs README, 2026-07-15): the equal-ts run
        // {14,15,17}@17 is split by the unresolved tp-16 gap pinned at
        // [17,17]; the smallest resolved tp with ts >= 17 is 14. The pre-fix
        // retreat loop stopped at the first gap Interval even when its low_ts
        // bound already pinned every tp inside it at >= the query — parked
        // betas then never revived (missing SINCE [a,*) verdicts).
        let intervals = vec![
            Literal(0, 0),
            Interval(1, 12, 0, 16),
            Literal(13, 16),
            Literal(14, 17),
            Literal(15, 17),
            Interval(16, 16, 17, 17),
            Literal(17, 17),
            InfInterval(18, 17),
        ];
        let mut obs = ObservationSequence::from_flat(intervals);
        // Pre-fix: 17 (retreat stopped at the pinned gap) or 15.
        assert_eq!(
            InfinityIntervalsReturn::Literal(14),
            obs.associated_lower_bound_ts(17)
        );
        // Below-the-run query is unaffected (gap low_ts 0 < 16: no crossing).
        assert_eq!(
            InfinityIntervalsReturn::Literal(13),
            obs.associated_lower_bound_ts(16)
        );
    }
}
