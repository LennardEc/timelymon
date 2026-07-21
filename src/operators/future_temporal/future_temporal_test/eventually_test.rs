#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::future_temporal::future_operators::FutureOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        new_order_reverse, new_order_shuffle, permutations, sampled_perms, print_operator_result_t,
        sort_operator_result, StreamData, NUMBER_OF_ROUNDS, NUM_WORKERS,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_inf_deduplication() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_one() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_eventually_interval_one_one2() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_eventually_different_ts_tp() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_eventually_unary_different_ts_tp() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn eventually_unary_test() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_eventually_unary_debug() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_eventually_unary() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_eventually(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    fn test_unary_eventually(
        data_lhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: fn(Vec<usize>) -> Vec<usize>,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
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
                            .eventually_infinite(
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
                            .eventually_finite(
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
                let mut lhs_inds = Vec::new();
                for i in 0..data_lhs.len() {
                    lhs_inds.push(i);
                }

                let new_order_lhs = new_order(lhs_inds.clone());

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
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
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
                        .eventually_infinite(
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
}
