#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::future_temporal::future_operators::FutureOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        ArrivalOrder, test_seeds, run_scripted, run_scripted_by_step, came_by, sampled_perms, step_of, times,
        print_operator_result_t, sort_operator_result, ScriptedOperator, StreamData, NUMBER_OF_ROUNDS,
        NUM_WORKERS,
    };
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::types::DistributeOperator::Temporal;
    use crate::types::DistributeSide::LHS;
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
        TransmissionRange, TransmissionType, Valuation,
    };
    use crate::TS;
    use crate::TS::INFINITY;
    use timely::dataflow::operators::capture::Event;

    #[test]
    fn test_eventually_interval_one_inf() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(0, vec![1, 10]),
                StreamData::D(0, vec![3, 10]),
                StreamData::D(0, vec![4, 10]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![2, 100]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                    (0, vec![7, 7]),
                ],
            ),
            (
                1,
                vec![
                    (1, vec![2, 100]),
                    (1, vec![5, 5]),
                    (1, vec![6, 6]),
                    (1, vec![7, 7]),
                ],
            ),
            (2, vec![(2, vec![5, 5]), (2, vec![6, 6]), (2, vec![7, 7])]),
            (3, vec![(3, vec![6, 6]), (3, vec![7, 7])]),
            (4, vec![(4, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![1, 10]),
                    (0, vec![2, 100]),
                    (0, vec![3, 10]),
                    (0, vec![4, 10]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                    (0, vec![7, 7]),
                ],
            ),
            (
                1,
                vec![
                    (1, vec![2, 100]),
                    (1, vec![5, 5]),
                    (1, vec![6, 6]),
                    (1, vec![7, 7]),
                ],
            ),
            (
                2,
                vec![
                    (2, vec![2, 100]),
                    (2, vec![5, 5]),
                    (2, vec![6, 6]),
                    (2, vec![7, 7]),
                ],
            ),
            (3, vec![(3, vec![5, 5]), (3, vec![6, 6]), (3, vec![7, 7])]),
            (4, vec![(4, vec![6, 6]), (4, vec![7, 7])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (0, vec![(0, vec![6, 6]), (0, vec![7, 7])]),
            (1, vec![(1, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_inf_deduplication() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(0, vec![1, 10]),
                StreamData::D(0, vec![3, 10]),
                StreamData::D(0, vec![4, 10]),
                StreamData::D(0, vec![2, 100]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100]), StreamData::D(2, vec![5, 5])],
            vec![StreamData::D(3, vec![5, 5]), StreamData::D(3, vec![6, 6])],
            vec![StreamData::D(4, vec![6, 6])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![2, 100]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                    (0, vec![7, 7]),
                ],
            ),
            (
                1,
                vec![
                    (1, vec![2, 100]),
                    (1, vec![5, 5]),
                    (1, vec![6, 6]),
                    (1, vec![7, 7]),
                ],
            ),
            (2, vec![(2, vec![5, 5]), (2, vec![6, 6]), (2, vec![7, 7])]),
            (3, vec![(3, vec![6, 6]), (3, vec![7, 7])]),
            (4, vec![(4, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![1, 10]),
                    (0, vec![2, 100]),
                    (0, vec![3, 10]),
                    (0, vec![4, 10]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                    (0, vec![7, 7]),
                ],
            ),
            (
                1,
                vec![
                    (1, vec![2, 100]),
                    (1, vec![5, 5]),
                    (1, vec![6, 6]),
                    (1, vec![7, 7]),
                ],
            ),
            (
                2,
                vec![
                    (2, vec![2, 100]),
                    (2, vec![5, 5]),
                    (2, vec![6, 6]),
                    (2, vec![7, 7]),
                ],
            ),
            (3, vec![(3, vec![5, 5]), (3, vec![6, 6]), (3, vec![7, 7])]),
            (4, vec![(4, vec![6, 6]), (4, vec![7, 7])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (0, vec![(0, vec![6, 6]), (0, vec![7, 7])]),
            (1, vec![(1, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_one() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(0, vec![1, 10]),
                StreamData::D(0, vec![3, 10]),
                StreamData::D(0, vec![4, 10]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let expected = vec![
            (1, vec![(1, vec![2, 100])]),
            (2, vec![(2, vec![5, 5])]),
            (3, vec![(3, vec![6, 6])]),
            (4, vec![(4, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(0, vec![(0, vec![7, 7])])];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_one2() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(0, vec![1, 10]),
                StreamData::D(0, vec![3, 10]),
                StreamData::D(0, vec![4, 10]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let expected = vec![
            (1, vec![(1, vec![2, 100])]),
            (2, vec![(2, vec![5, 5])]),
            (3, vec![(3, vec![6, 6])]),
            (4, vec![(4, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(0, vec![(0, vec![7, 7])])];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_eventually_different_ts_tp() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(10, vec![1, 10]),
                StreamData::D(10, vec![3, 10]),
                StreamData::D(10, vec![4, 10]),
            ],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![2, 100])],
            vec![StreamData::D(13, vec![5, 5])],
            vec![StreamData::D(14, vec![6, 6])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (1, vec![(11, vec![2, 100])]),
            (2, vec![(12, vec![5, 5])]),
            (3, vec![(13, vec![6, 6])]),
            (4, vec![(14, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![(10, vec![1, 10]), (10, vec![3, 10]), (10, vec![4, 10])],
            ),
            (2, vec![(12, vec![2, 100])]),
            (3, vec![(13, vec![5, 5])]),
            (4, vec![(14, vec![6, 6])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(0, vec![(10, vec![7, 7])])];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_eventually_unary_different_ts_tp() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(10, vec![1, 10]),
                StreamData::D(10, vec![3, 10]),
                StreamData::D(10, vec![4, 10]),
            ],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![2, 100])],
            vec![StreamData::D(13, vec![5, 5])],
            vec![StreamData::D(14, vec![6, 6])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (1, vec![(11, vec![2, 100])]),
            (2, vec![(12, vec![5, 5])]),
            (3, vec![(13, vec![6, 6])]),
            (4, vec![(14, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (
                0,
                vec![(10, vec![1, 10]), (10, vec![3, 10]), (10, vec![4, 10])],
            ),
            (2, vec![(12, vec![2, 100])]),
            (3, vec![(13, vec![5, 5])]),
            (4, vec![(14, vec![6, 6])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(0, vec![(10, vec![7, 7])])];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn eventually_unary_test() {
        let seeds = test_seeds!();
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 1])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_eventually_unary_debug() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 2])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6, 6])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![1, 1]),
                    (0, vec![2, 2]),
                    (0, vec![3, 3]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                ],
            ),
            (1, vec![(1, vec![2, 2]), (1, vec![5, 5]), (1, vec![6, 6])]),
            (2, vec![(2, vec![2, 2]), (2, vec![5, 5]), (2, vec![6, 6])]),
            (3, vec![(3, vec![5, 5]), (3, vec![6, 6])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![6, 6])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..10 {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_eventually_unary() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 2])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6, 6])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![1, 1]),
                    (0, vec![2, 2]),
                    (0, vec![3, 3]),
                    (0, vec![5, 5]),
                    (0, vec![6, 6]),
                ],
            ),
            (1, vec![(1, vec![2, 2]), (1, vec![5, 5]), (1, vec![6, 6])]),
            (2, vec![(2, vec![2, 2]), (2, vec![5, 5]), (2, vec![6, 6])]),
            (3, vec![(3, vec![5, 5]), (3, vec![6, 6])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![6, 6])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (0, vec![(0, vec![2, 2]), (0, vec![5, 5]), (0, vec![6, 6])]),
            (1, vec![(1, vec![2, 2]), (1, vec![5, 5]), (1, vec![6, 6])]),
            (2, vec![(2, vec![5, 5]), (2, vec![6, 6])]),
            (3, vec![(3, vec![6, 6])]),
            (4, vec![(4, vec![6, 6])]),
        ];

        let time_interval = TimeInterval::new(1, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(0, vec![(0, vec![6, 6])]), (1, vec![(1, vec![6, 6])])];

        let time_interval = TimeInterval::new(4, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn property_eventually_special() {
        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(10, vec![1, 10]),
                StreamData::D(10, vec![3, 10]),
                StreamData::D(10, vec![4, 10]),
            ],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![2, 100])],
            vec![StreamData::D(13, vec![5, 5])],
            vec![StreamData::D(14, vec![6, 6])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (10, vec![1, 10]),
                    (10, vec![2, 100]),
                    (10, vec![3, 10]),
                    (10, vec![4, 10]),
                    (10, vec![5, 5]),
                    (10, vec![6, 6]),
                    (10, vec![7, 7]),
                ],
            ),
            (
                1,
                vec![
                    (11, vec![2, 100]),
                    (11, vec![5, 5]),
                    (11, vec![6, 6]),
                    (11, vec![7, 7]),
                ],
            ),
            (
                2,
                vec![
                    (12, vec![2, 100]),
                    (12, vec![5, 5]),
                    (12, vec![6, 6]),
                    (12, vec![7, 7]),
                ],
            ),
            (
                3,
                vec![(13, vec![5, 5]), (13, vec![6, 6]), (13, vec![7, 7])],
            ),
            (4, vec![(14, vec![6, 6]), (14, vec![7, 7])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::M(11, true)],
            vec![StreamData::M(12, true)],
            vec![StreamData::M(13, true)],
            vec![StreamData::M(14, true)],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (0, vec![(10, vec![7, 7])]),
            (1, vec![(11, vec![7, 7])]),
            (2, vec![(12, vec![7, 7])]),
            (3, vec![(13, vec![7, 7])]),
            (4, vec![(14, vec![7, 7])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::D(11, vec![7, 7])],
        ];

        let expected = vec![(0, vec![(10, vec![7, 7])]), (1, vec![(11, vec![7, 7])])];

        let times = vec![(0, 10), (1, 11)];

        let vecs = &[0, 1];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![vec![StreamData::D(10, vec![7, 7])]];

        let expected = vec![(0, vec![(10, vec![7, 7])])];

        let times = vec![(0, 10)];

        let vecs = &[0];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::M(11, true)],
            vec![StreamData::M(12, true)],
            vec![StreamData::M(13, true)],
            vec![StreamData::M(14, true)],
            vec![StreamData::M(15, true)],
        ];

        let expected = vec![];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::D(11, vec![7, 7])],
            vec![StreamData::M(12, true)],
            vec![StreamData::D(13, vec![7, 7])],
            vec![StreamData::M(14, true)],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (0, vec![(10, vec![7, 7])]),
            (1, vec![(11, vec![7, 7])]),
            (2, vec![(12, vec![7, 7])]),
            (3, vec![(13, vec![7, 7])]),
            (4, vec![(14, vec![7, 7])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::D(10, vec![7, 7])],
            vec![StreamData::D(11, vec![7, 7])],
            vec![StreamData::D(12, vec![7, 7])],
            vec![StreamData::D(13, vec![7, 7])],
            vec![StreamData::D(14, vec![7, 7])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (0, vec![(10, vec![7, 7])]),
            (1, vec![(11, vec![7, 7])]),
            (2, vec![(12, vec![7, 7])]),
            (3, vec![(13, vec![7, 7])]),
            (4, vec![(14, vec![7, 7])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }
    }

    #[test]
    fn cut_off() {
        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::D(11, vec![7, 7])],
            vec![StreamData::M(12, true)],
            vec![StreamData::D(13, vec![7, 7])],
            vec![StreamData::M(14, true)],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (0, vec![(0, vec![7, 7])]),
            (1, vec![(1, vec![7, 7])]),
            (2, vec![(2, vec![7, 7])]),
            (3, vec![(3, vec![7, 7])]),
            (4, vec![(4, vec![7, 7])]),
            (5, vec![(5, vec![7, 7])]),
            (6, vec![(6, vec![7, 7])]),
            (7, vec![(7, vec![7, 7])]),
            (8, vec![(8, vec![7, 7])]),
            (9, vec![(9, vec![7, 7])]),
            (10, vec![(10, vec![7, 7])]),
            (11, vec![(11, vec![7, 7])]),
            (12, vec![(12, vec![7, 7])]),
            (13, vec![(13, vec![7, 7])]),
            (14, vec![(14, vec![7, 7])]),
            (15, vec![(15, vec![7, 7])]),
        ];

        let times = vec![(10, 10), (11, 11), (12, 12), (13, 13), (14, 14), (15, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        for rhs in permuts1.clone() {
            test_unary_eventually_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }
    }

    #[test]
    fn eventually_unary_test_cut_off() {
        let seeds = test_seeds!();
        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![1, 1])],
        ];

        let expected = vec![
            (10, vec![(10, vec![1, 1])]),
            (11, vec![(11, vec![1, 1])]),
            (12, vec![(12, vec![1, 1])]),
        ];

        let times = vec![(10, 10), (11, 11), (12, 12)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    fn test_unary_eventually(
        data_lhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: ArrivalOrder,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();

                    let output = if time_interval.is_infinite() {
                        lhs_stream
                            .distribute(
                                LHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &vec![],
                            )
                            .eventually(
                                time_stream.broadcast(),
                                &lhs_attrs,
                                time_interval,
                                default_options(),
                            )
                            .1
                            .sink_costume(default_options())
                    } else {
                        lhs_stream
                            .distribute(
                                LHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &vec![],
                            )
                            .eventually(
                                time_stream.broadcast(),
                                &lhs_attrs,
                                time_interval,
                                default_options(),
                            )
                            .1
                            .sink_costume(default_options())
                    };

                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (lhs_input, time_input, probe)
                });

            if worker.index() == 0 {
                // New order
                let new_order_lhs = new_order.apply(0, data_lhs.len());

                // give a list of pairs tp -> ts
                let max_length = data_lhs.len();
                for round in 0usize..max_length {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index].0;
                        let org_ts = times[new_index].1;

                        let prod = org_tp.clone();
                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(org_tp)))
                            .give(org_ts);
                        let tmp_cap = cap_lhs.delayed(&TimePoint(prod));

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event: Vec<Constant> =
                                        data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                                    lhs_input
                                        .activate()
                                        .session(&tmp_cap.clone())
                                        .give((event, vec![TransmissionRange::Single(org_tp)]));
                                }
                                _ => {}
                            };
                        });
                    }
                    worker.step();
                }
            }
        })
        .unwrap();

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let mut actual_res = tmp_res
            .iter()
            .map(|(tp, val)| (TimePoint(*tp), val.clone()))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected
            .into_iter()
            .map(|(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (_ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Int(*t as i64))
                    }

                    tmp_vec_in.push(tmp_vec);
                }
                (TimePoint(timepoint), tmp_vec_in)
            })
            .collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result_t(&expected_res);
        println!("\nActual:");
        print_operator_result_t(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    fn test_unary_eventually_special(
        data_lhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: Vec<usize>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();
            let ((mut lhs_input, cap_lhs), (_time_input, _cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let output = lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &vec![],
                        )
                        .eventually(
                            time_stream.broadcast(),
                            &lhs_attrs,
                            TimeInterval::new(0, INFINITY),
                            default_options(),
                        )
                        .1
                        .sink_costume(default_options());
                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (lhs_input, time_input, probe)
                });

            // New order
            let new_order_lhs = new_order.clone();
            // give a list of pairs tp -> ts
            let max_length = data_lhs.len();
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index].0;
                        let prod = org_tp.clone();

                        let tmp_cap = cap_lhs.delayed(&TimePoint(prod));
                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event: Vec<Constant> =
                                        data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                                    lhs_input
                                        .activate()
                                        .session(&tmp_cap.clone())
                                        .give((event, vec![TransmissionRange::Single(org_tp)]));
                                }
                                _ => {}
                            };
                        });
                    }
                }
                worker.step();
            }
        })
        .unwrap();

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let mut actual_res = tmp_res
            .iter()
            .map(|(tp, val)| (TimePoint(*tp), val.clone()))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected
            .into_iter()
            .map(|(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (_ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Int(*t as i64))
                    }

                    tmp_vec_in.push(tmp_vec);
                }
                (TimePoint(timepoint), tmp_vec_in)
            })
            .collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        /*println!("\nExpected:");
        print_operator_result_t(&expected_res);
        println!("\nActual:");
        print_operator_result_t(&actual_res);*/
        assert_eq!(expected_res, actual_res);
    }

    // A debug lane (F02_ev_2_6_anti: 4 workers, trickled out-of-order input)
    // failed in about 1 of 800 runs: "due point too late: key [Int(3), Int(4)]
    // keeps the beta at Some(202), dead at 273, after the clean at 276 (pace
    // 3)". Across workers a fact can reach the operator before its time
    // point's timestamp. EVENTUALLY then parks the beta, and a key's death
    // does not count parked betas; the timestamp's arrival unparks it ahead of
    // the key's first run, while the key stayed filed under that run's later
    // death. The schedule is the failing run's, reduced to 8 steps (time
    // points shifted by 198, timestamps by 261), with the timestamps of the
    // time points it left without one (1 to 3 before their completion, 6 to
    // 8 at the end). The verdicts must not depend on whether the fact came
    // first.
    #[test]
    fn eventually_unparked_beta_moves_its_key() {
        use crate::operators::test_infrastructure::ScriptStep::{Complete, Fact, Time};
        let schedule = |fact_first: bool| {
            let (first, second) = if fact_first {
                (Fact(4, vec![3, 4]), Time(4, 5))
            } else {
                (Time(4, 5), Fact(4, vec![3, 4]))
            };
            vec![
                (Time(0, 0), 8),
                (Time(5, 9), 8),
                (Time(9, 14), 8),
                (Fact(9, vec![3, 4]), 8),
                (Time(1, 1), 0),
                (Time(2, 2), 0),
                (Time(3, 3), 8),
                (Complete(3), 0),
                (first, 0),
                (Time(10, 15), 8),
                (second, 0),
                (Time(6, 10), 0),
                (Time(7, 11), 0),
                (Time(8, 12), 8),
            ]
        };
        let op = ScriptedOperator::Eventually(TimeInterval::new(2, TS::FINITE(6)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let expected = run_scripted(op, attrs.clone(), schedule(false), 1).unwrap();
        let got = run_scripted(op, attrs, schedule(true), 1).unwrap();
        assert_eq!(expected, got);
    }

    // A differential-test case (EVENTUALLY [0,3], 8 lines): A(1,0) at
    // 48 and at 73, 73's fact before its timestamp; the time points the case
    // left without one get theirs, before their completion or after the steps
    // here. 72's timestamp (127) and 74's (129) bound 73 to [127, 129], so 72
    // lies in its window. 74's timestamp updated only the betas whose window
    // reaches 74, and the beta at 73 waited for an update that happened to
    // find its key: 70's timestamp did while the run at 48 kept the key's
    // band low, and none did once it was gone. The timestamp next to a beta
    // without one places it, before its own timestamp and whatever comes
    // after.
    #[test]
    fn eventually_a_timestamp_next_to_a_beta_without_one_places_it() {
        use crate::operators::test_infrastructure::ScriptStep::{Complete, Fact, Time};
        let schedule = |incidental: bool| {
            let mut steps = times((0..48).map(|tp| (tp, tp)), 8);
            steps.extend([(Fact(48, vec![1, 0]), 8), (Time(48, 86), 8), (Time(49, 87), 0), (Time(50, 88), 8)]);
            steps.extend(times([(51, 90), (52, 92), (53, 94)], 0));
            steps.extend([
                (Time(54, 96), 8),
                (Complete(54), 8),
                (Fact(73, vec![1, 0]), 8),
                (Time(72, 127), 8),
                (Time(74, 129), 8),
            ]);
            if incidental {
                steps.push((Time(70, 123), 8));
            }
            steps.push((Time(73, 128), 8));
            steps.extend(times((55..70).map(|tp| (tp, tp + 42)), 0));
            steps.extend(times([(70, 123), (71, 123)].into_iter().skip(incidental as usize), 8));
            steps
        };
        let op = ScriptedOperator::Eventually(TimeInterval::new(0, TS::FINITE(3)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let expected: Vec<(usize, Vec<Constant>)> =
            [48, 72, 73].into_iter().map(|tp| (tp, vec![Int(1), Int(0)])).collect();
        for incidental in [false, true] {
            let steps = schedule(incidental);
            let by = step_of(&steps, &Time(74, 129));
            let by_step = run_scripted_by_step(op, attrs.clone(), steps, 1).unwrap();
            let mut got: Vec<(usize, Vec<Constant>)> = by_step.iter().map(|(_, tp, val)| (*tp, val.clone())).collect();
            got.sort();
            assert_eq!(got, expected, "with 70's timestamp: {incidental}");
            came_by(&by_step, &expected[1..], by);
        }
    }

    // A timestamp above a beta without one extends that beta's run
    // (EVENTUALLY [0,2], 8 lines): B(1,3) at 72 arrives after 71 has its
    // timestamp (103) and before 73 has (104), which bounds it to [103, 104]:
    // 70 (102) and 71 lie in its window. The run at 60 goes once 0..=64 are
    // settled, and the timestamp of 73 must extend the run at 72 itself,
    // before 72's own; 66's later timestamp reached it only through the run
    // at 60. The time points the case left without a timestamp get theirs,
    // before their completion or at the end.
    #[test]
    fn eventually_a_timestamp_above_a_beta_without_one_extends_its_run() {
        use crate::operators::test_infrastructure::ScriptStep::{Complete, Fact, Time};
        let mut steps = times((0..60).map(|tp| (tp, tp)), 8);
        steps.extend([(Time(65, 96), 8), (Time(60, 89), 0), (Fact(60, vec![1, 3]), 8)]);
        steps.extend(times([(61, 90), (62, 91), (63, 92), (64, 93)], 8));
        steps.extend([
            (Time(71, 103), 8),
            (Complete(64), 8),
            (Fact(72, vec![1, 3]), 8),
            (Time(70, 102), 0),
            (Fact(70, vec![3, 2]), 8),
            (Time(73, 104), 8),
            (Time(66, 96), 8),
            (Time(72, 104), 8),
        ]);
        steps.extend(times([(67, 97), (68, 98), (69, 99)], 8));
        let by = step_of(&steps, &Time(73, 104));
        let op = ScriptedOperator::Eventually(TimeInterval::new(0, TS::FINITE(2)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let by_step = run_scripted_by_step(op, attrs, steps, 1).unwrap();
        let mut got: Vec<(usize, Vec<Constant>)> = by_step.iter().map(|(_, tp, val)| (*tp, val.clone())).collect();
        got.sort();
        let extended: Vec<(usize, Vec<Constant>)> = [70, 71, 72].into_iter().map(|tp| (tp, vec![Int(1), Int(3)])).collect();
        let mut expected = extended.clone();
        expected.extend([(60, vec![Int(1), Int(3)]), (70, vec![Int(3), Int(2)])]);
        expected.sort();
        assert_eq!(got, expected);
        came_by(&by_step, &extended, by);
    }

    // The verdict comes with the timestamp that places it (EVENTUALLY [0,2],
    // a differential-test case cut after its sixth line): A(2,0) at 30
    // arrives before its timestamp, after 29 has its own (63); 31's (64)
    // bounds 30 to [63, 64], so 29 lies in its window. The verdict at 29 must
    // come with that timestamp, not with a later one that happens to reach
    // the key (30's own, or 26's while an older run kept the key's band low).
    // The time points the case left without a timestamp get theirs, before
    // their completion or after the steps here.
    #[test]
    fn eventually_a_timestamp_above_a_beta_without_one_emits_with_it() {
        use crate::operators::test_infrastructure::ScriptStep::{Complete, Fact, Time};
        let mut steps = times((0..12).map(|tp| (tp, tp)), 8);
        steps.extend([(Time(12, 21), 0), (Fact(12, vec![2, 0]), 8)]);
        steps.extend(times((13..22).map(|tp| (tp, tp + 9)), 8));
        steps.push((Time(22, 38), 8));
        steps.extend(times([(23, 39), (24, 40), (25, 41)], 8));
        steps.extend([
            (Complete(25), 8),
            (Time(29, 63), 8),
            (Fact(30, vec![2, 0]), 8),
            (Time(31, 64), 8),
            (Time(30, 63), 8),
        ]);
        steps.extend(times([(26, 50), (27, 51), (28, 52)], 8));
        let by = step_of(&steps, &Time(31, 64));
        let op = ScriptedOperator::Eventually(TimeInterval::new(0, TS::FINITE(2)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let by_step = run_scripted_by_step(op, attrs, steps, 1).unwrap();
        let mut got: Vec<(usize, Vec<Constant>)> = by_step.iter().map(|(_, tp, val)| (*tp, val.clone())).collect();
        got.sort();
        let expected: Vec<(usize, Vec<Constant>)> =
            [12, 29, 30].into_iter().map(|tp| (tp, vec![Int(2), Int(0)])).collect();
        assert_eq!(got, expected);
        came_by(&by_step, &expected[1..2], by);
    }

    /// Where a time point stays live while everything above it streams
    /// through and settles: on the data input (its timestamp is known), on the
    /// time input (its facts arrived, its timestamp comes last) or on both.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Island {
        Data,
        Time,
        Both,
    }

    /// Runs EVENTUALLY `interval` (or the CNT aggregation over it, grouped by
    /// the second attribute) with time point `isl` live in an `island` until
    /// the end (tp = ts), the island's facts last: a key per time point, keys
    /// that come back every 7 and 21, and keys whose betas lie just above the
    /// island, within its reach or beyond it. Returns every verdict with the
    /// number of times it was emitted.
    fn run_island(
        interval: TimeInterval,
        isl: usize,
        island: Island,
        agg: bool,
    ) -> std::collections::BTreeMap<(usize, Vec<Constant>), usize> {
        use crate::parser::formula_syntax_tree::AggFunc;
        use crate::types::TransmissionRange::Single;

        let horizon = 150usize;
        let attrs: Vec<String> = vec!["x".into(), "y".into()];
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let attrs = attrs.clone();
            let ((mut data_in, cap_data), (mut time_in, cap_time)) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                let (data_input, data_stream) = scope.new_unordered_input::<TransmissionType>();
                let out = if agg {
                    data_stream
                        .distribute_agg(crate::types::DistributeSide::RHS, &vec![], &attrs, &vec!["y".to_string()])
                        .eventually_agg(
                            time_stream.broadcast(),
                            &attrs,
                            interval,
                            default_options(),
                            AggFunc::Cnt,
                            "z".into(),
                            "x".into(),
                            vec!["y".into()],
                        )
                        .1
                } else {
                    data_stream
                        .distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &vec![])
                        .eventually(time_stream.broadcast(), &attrs, interval, default_options())
                        .1
                };
                out.sink_costume(default_options()).capture_into(send);
                (data_input, time_input)
            });
            let mut tail = cap_data;
            let mut clock = cap_time;
            let mut data_island = None;
            let mut time_island = None;
            for tp in 0..horizon {
                if tp == isl && island != Island::Data {
                    time_island = Some(clock.delayed(&TimePoint(tp)));
                } else {
                    time_in.activate().session(&clock.delayed(&TimePoint(tp))).give(tp);
                }
                if tp == isl && island != Island::Time {
                    data_island = Some(tail.delayed(&TimePoint(tp)));
                } else {
                    let at = tail.delayed(&TimePoint(tp));
                    let mut session = data_in.activate();
                    let mut session = session.session(&at);
                    for f in island_facts(isl, tp) {
                        session.give((f.into_iter().map(Int).collect::<Vec<Constant>>(), vec![Single(tp)]));
                    }
                }
                clock.downgrade(&TDataTime::open(tp + 1));
                tail = tail.delayed(&TDataTime::open(tp + 1));
                worker.step();
                worker.step();
            }
            if let Some(at) = data_island.take() {
                {
                    let mut session = data_in.activate();
                    let mut session = session.session(&at);
                    for f in island_facts(isl, isl) {
                        session.give((f.into_iter().map(Int).collect::<Vec<Constant>>(), vec![Single(isl)]));
                    }
                }
                drop(at);
                for _ in 0..3 {
                    worker.step();
                }
            }
            if let Some(at) = time_island.take() {
                time_in.activate().session(&at).give(isl);
                drop(at);
                for _ in 0..3 {
                    worker.step();
                }
            }
            drop(tail);
            drop(clock);
            for _ in 0..4 {
                worker.step();
            }
        })
        .unwrap();

        let mut got = std::collections::BTreeMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        *got.entry((tp, val.clone())).or_insert(0) += 1;
                    }
                }
            }
        }
        got
    }

    /// The facts at `tp` of `run_island`'s trace with its island at `isl`.
    fn island_facts(isl: usize, tp: usize) -> Vec<Vec<i64>> {
        if tp == isl {
            let isl = isl as i64;
            return vec![
                vec![1_000 + isl, 0],
                vec![isl % 7, isl % 3],
                vec![1_000 + isl + 3, 0],
                vec![1_000 + isl + 5, 0],
                vec![1_000 + isl + 8, 0],
            ];
        }
        let mut f = vec![vec![1_000 + tp as i64, 0], vec![(tp % 7) as i64, (tp % 3) as i64]];
        if tp % 5 == 0 {
            f.push(vec![2_000 + (tp / 25) as i64, 1]);
        }
        f
    }

    /// A time point stays live in an island (data, time or both) while the
    /// facts above it stream through and settle, then its own facts and date
    /// arrive. Meanwhile the keys whose windows lie above the island are
    /// cleaned as those settle, and those within its reach are held. Every
    /// verdict appears once, at exactly the positions a beta within the window
    /// satisfies (tp = ts); for the CNT aggregation, with the number of
    /// tuples of its group there.
    #[test]
    fn eventually_verdicts_under_a_persistent_island() {
        use std::collections::{BTreeMap, BTreeSet};
        let horizon = 150usize;
        for interval in [TimeInterval::new(0, TS::new(5)), TimeInterval::new(2, TS::new(5))] {
            let (a, b) = (interval.get_start(), interval.get_raw_end());
            for (isl, island) in [(0, Island::Data), (40, Island::Data), (40, Island::Time), (40, Island::Both)] {
                let mut holds: BTreeMap<usize, BTreeSet<Vec<i64>>> = BTreeMap::new();
                for j in 0..horizon {
                    for f in island_facts(isl, j) {
                        for i in j.saturating_sub(b)..=j.saturating_sub(a) {
                            if i + a <= j {
                                holds.entry(i).or_default().insert(f.clone());
                            }
                        }
                    }
                }
                for agg in [false, true] {
                    let got = run_island(interval, isl, island, agg);
                    assert!(
                        got.values().all(|n| *n == 1),
                        "a verdict was emitted twice: {interval:?}, island {island:?} at {isl}, agg {agg}"
                    );
                    let mut expected: BTreeMap<(usize, Vec<Constant>), usize> = BTreeMap::new();
                    for (i, tuples) in holds.iter() {
                        if agg {
                            let mut groups: BTreeMap<i64, i64> = BTreeMap::new();
                            for f in tuples {
                                *groups.entry(f[1]).or_insert(0) += 1;
                            }
                            for (y, n) in groups {
                                expected.insert((*i, vec![Int(n), Int(y)]), 1);
                            }
                        } else {
                            for f in tuples {
                                expected.insert((*i, f.iter().copied().map(Int).collect()), 1);
                            }
                        }
                    }
                    assert_eq!(
                        got, expected,
                        "verdicts of EVENTUALLY {interval:?}, island {island:?} at {isl}, agg {agg}"
                    );
                }
            }
        }
    }

    // [a,*): a time message visits only the keys of the agenda, which leaves
    // out the complete ones (`WalkRule::Filed`); the aggregation does the same
    // (SUM walks every key in the map's order, passing over the complete
    // ones). Out of order: facts before their time points' timestamps, later
    // timestamps first. The verdicts of EVENTUALLY and of its aggregations
    // must equal those of the in-order run, at 1 and 2 workers. Test builds
    // check at every sweep that a complete key gives nothing
    // (`check_complete`).
    #[test]
    fn eventually_a_inf_sweeps_only_incomplete_keys() {
        use crate::operators::test_infrastructure::{run_scripted, ScriptStep::*, ScriptedOperator};
        use crate::parser::formula_syntax_tree::AggFunc::{Cnt, Sum};
        let ts = |tp: usize| 2 * tp;
        let facts = [(3, vec![1, 1]), (4, vec![2, 2]), (8, vec![2, 2]), (9, vec![3, 3]), (5, vec![3, 3])];
        let mut in_order = Vec::new();
        for tp in 0..12 {
            in_order.push((Time(tp, ts(tp)), 8));
            for (t, f) in facts.iter().filter(|(t, _)| *t == tp) {
                in_order.push((Fact(*t, f.clone()), 8));
            }
            in_order.push((Complete(tp), 8));
        }
        let late = vec![
            (Fact(4, vec![2, 2]), 8),
            (Time(0, 0), 8),
            (Time(9, 18), 8),
            (Fact(9, vec![3, 3]), 8),
            (Time(1, 2), 8),
            (Time(3, 6), 8),
            (Fact(3, vec![1, 1]), 8),
            (Complete(1), 8),
            (Time(2, 4), 8),
            (Time(5, 10), 8),
            (Fact(5, vec![3, 3]), 8),
            (Time(4, 8), 8),
            (Time(11, 22), 8),
            (Time(6, 12), 8),
            (Time(8, 16), 8),
            (Fact(8, vec![2, 2]), 8),
            (Time(7, 14), 8),
            (Time(10, 20), 8),
            (Complete(11), 8),
        ];
        let window = TimeInterval::new(5, TS::INFINITY);
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        for op in [
            ScriptedOperator::Eventually(window),
            ScriptedOperator::EventuallyAgg(window, Cnt),
            ScriptedOperator::EventuallyAgg(window, Sum),
        ] {
            let expected = run_scripted(op, attrs.clone(), in_order.clone(), 1).unwrap();
            assert!(!expected.is_empty(), "{op:?}: no verdicts");
            for workers in [1, 2] {
                assert_eq!(run_scripted(op, attrs.clone(), late.clone(), workers), Ok(expected.clone()), "{op:?} at {workers} workers");
            }
        }
    }

    // [a,*): the timestamp history goes below what the open keys and input
    // still to come read (`EventuallyDue::Open`), in strides of time points.
    // A long trace whose facts arrive six time points after their
    // timestamps, right above the settled stretch from time point 0: a beta
    // there reads timestamps a below its own, below that stretch's end. The
    // verdicts of EVENTUALLY and of CNT over it are those of the whole trace,
    // each once, at 1 and 2 workers.
    #[test]
    fn eventually_a_inf_history_cut_keeps_what_is_read() {
        use crate::operators::test_infrastructure::{run_scripted, ScriptStep, ScriptStep::*, ScriptedOperator};
        use crate::parser::formula_syntax_tree::AggFunc::Cnt;
        let (n, a, lag) = (300usize, 7usize, 6usize);
        let ts = |tp: usize| tp + tp / 3;
        // keys of one group (x1 = 9): keys 1 to 4 have one beta each, right
        // above the end of the settled stretch just after the cut moved (the
        // cut moves in strides of 64 time points, from the settled stretch's
        // end), and key 5 a beta every nine time points
        let mut betas: Vec<(usize, i32)> = (1..=4).map(|k| (64 * k as usize + 4, k)).collect();
        betas.extend((0..n).step_by(9).map(|tp| (tp, 5)));
        betas.sort();
        let keys = [1, 2, 3, 4, 5];
        let mut steps: Vec<(ScriptStep, usize)> = Vec::new();
        for tp in 0..n + lag {
            if tp >= lag {
                let late = tp - lag;
                for (_, x0) in betas.iter().filter(|(t, _)| *t == late) {
                    steps.push((Fact(late, vec![*x0, 9]), 1));
                }
            }
            if tp < n {
                steps.push((Time(tp, ts(tp)), 1));
            }
            if tp > lag {
                steps.push((Complete(tp - lag - 1), 1));
            }
        }
        steps.push((Complete(n - 1), 1));
        let holds = |x0: i32, i: usize| betas.iter().any(|(j, k)| *k == x0 && *j >= i && ts(*j) - ts(i) >= a);
        let mut expected: Vec<(usize, Vec<Constant>)> = (0..n)
            .flat_map(|i| keys.into_iter().filter(move |x0| holds(*x0, i)).map(move |x0| (i, vec![Int(x0 as i64), Int(9)])))
            .collect();
        expected.sort();
        let mut counts: Vec<(usize, Vec<Constant>)> = (0..n)
            .filter_map(|i| {
                let c = keys.into_iter().filter(|x0| holds(*x0, i)).count();
                (c > 0).then(|| (i, vec![Int(c as i64), Int(9)]))
            })
            .collect();
        counts.sort();
        let window = TimeInterval::new(a, TS::INFINITY);
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        for workers in [1, 2] {
            assert_eq!(run_scripted(ScriptedOperator::Eventually(window), attrs.clone(), steps.clone(), workers), Ok(expected.clone()), "EVENTUALLY at {workers} workers");
            assert_eq!(run_scripted(ScriptedOperator::EventuallyAgg(window, Cnt), attrs.clone(), steps.clone(), workers), Ok(counts.clone()), "CNT at {workers} workers");
        }
    }
}