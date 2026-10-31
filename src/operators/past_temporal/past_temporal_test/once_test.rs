#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::past_temporal::past_operators::PastOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        ArrivalOrder, test_seeds, sampled_perms, print_operator_result_t,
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
        TransmissionRange, Valuation,
    };
    use crate::TS;
    use timely::dataflow::operators::capture::Event;

    #[test]
    fn special_test() {
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
            vec![StreamData::M(6, true)],
            vec![StreamData::M(7, true)],
            vec![StreamData::D(8, vec![1])],
            vec![StreamData::M(9, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::D(11, vec![1])],
            vec![StreamData::D(12, vec![1])],
            vec![StreamData::M(13, true)],
            vec![StreamData::D(14, vec![1])],
            vec![StreamData::M(15, true)],
            vec![StreamData::M(16, true)],
            vec![StreamData::M(17, true)],
            vec![StreamData::D(18, vec![1])],
            vec![StreamData::M(19, true)],
            vec![StreamData::M(20, true)],
            vec![StreamData::M(21, true)],
            vec![StreamData::M(22, true)],
            vec![StreamData::M(23, true)],
            vec![StreamData::M(24, true)],
            vec![StreamData::M(25, true)],
            vec![StreamData::M(26, true)],
            vec![StreamData::M(27, true)],
            vec![StreamData::M(28, true)],
            vec![StreamData::M(29, true)],
            vec![StreamData::M(30, true)],
            vec![StreamData::M(31, true)],
            vec![StreamData::M(32, true)],
            vec![StreamData::D(33, vec![1])],
            vec![StreamData::M(34, true)],
            vec![StreamData::D(35, vec![1])],
            vec![StreamData::M(36, true)],
            vec![StreamData::M(37, true)],
            vec![StreamData::M(38, true)],
            vec![StreamData::M(39, true)],
            vec![StreamData::M(40, true)],
            vec![StreamData::M(41, true)],
            vec![StreamData::M(42, true)],
            vec![StreamData::M(43, true)],
            vec![StreamData::M(44, true)],
            vec![StreamData::D(45, vec![1])],
            vec![StreamData::M(46, true)],
            vec![StreamData::M(47, true)],
            vec![StreamData::D(48, vec![1])],
            vec![StreamData::M(49, true)],
        ];

        let mut expected = vec![];
        for r in vec![(0..25), (33..42), (45..50)] {
            for x in r {
                expected.push((x, vec![(x, vec![1])]))
            }
        }

        let mut times: Vec<(usize, usize)> = vec![];
        for x in 0..50usize {
            times.push((x, x))
        }

        let attrs: Vec<String> = vec!["x".into()];
        let interval = TimeInterval::new(0, TS::FINITE(6));
        fn order(_x: Vec<usize>) -> Vec<usize> {
            vec![
                22, 45, 8, 47, 19, 44, 6, 5, 7, 36, 46, 28, 34, 17, 33, 25, 4, 16, 21, 38, 31, 48,
                10, 18, 11, 35, 40, 43, 24, 1, 20, 41, 3, 42, 39, 37, 15, 49, 32, 23, 9, 12, 30, 0,
                29, 27, 14, 26, 13, 2,
            ]
        }

        for _ in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Custom(order),
                interval,
            );
        }
    }

    #[test]
    fn property_once_special() {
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
                vec![(10, vec![1, 10]), (10, vec![3, 10]), (10, vec![4, 10])],
            ),
            (
                1,
                vec![(11, vec![1, 10]), (11, vec![3, 10]), (11, vec![4, 10])],
            ),
            (
                2,
                vec![
                    (12, vec![2, 100]),
                    (12, vec![1, 10]),
                    (12, vec![3, 10]),
                    (12, vec![4, 10]),
                ],
            ),
            (
                3,
                vec![
                    (13, vec![5, 5]),
                    (13, vec![2, 100]),
                    (13, vec![1, 10]),
                    (13, vec![3, 10]),
                    (13, vec![4, 10]),
                ],
            ),
            (
                4,
                vec![
                    (14, vec![6, 6]),
                    (14, vec![5, 5]),
                    (14, vec![2, 100]),
                    (14, vec![1, 10]),
                    (14, vec![3, 10]),
                    (14, vec![4, 10]),
                ],
            ),
            (
                5,
                vec![
                    (15, vec![7, 7]),
                    (15, vec![6, 6]),
                    (15, vec![5, 5]),
                    (15, vec![2, 100]),
                    (15, vec![1, 10]),
                    (15, vec![3, 10]),
                    (15, vec![4, 10]),
                ],
            ),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts.clone() {
            test_unary_once_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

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
            vec![StreamData::M(15, true)],
        ];

        let expected = vec![
            (
                0,
                vec![(10, vec![1, 10]), (10, vec![3, 10]), (10, vec![4, 10])],
            ),
            (
                1,
                vec![(11, vec![1, 10]), (11, vec![3, 10]), (11, vec![4, 10])],
            ),
            (
                2,
                vec![
                    (12, vec![2, 100]),
                    (12, vec![1, 10]),
                    (12, vec![3, 10]),
                    (12, vec![4, 10]),
                ],
            ),
            (
                3,
                vec![
                    (13, vec![5, 5]),
                    (13, vec![2, 100]),
                    (13, vec![1, 10]),
                    (13, vec![3, 10]),
                    (13, vec![4, 10]),
                ],
            ),
            (
                4,
                vec![
                    (14, vec![6, 6]),
                    (14, vec![5, 5]),
                    (14, vec![2, 100]),
                    (14, vec![1, 10]),
                    (14, vec![3, 10]),
                    (14, vec![4, 10]),
                ],
            ),
            (
                5,
                vec![
                    (15, vec![6, 6]),
                    (15, vec![5, 5]),
                    (15, vec![2, 100]),
                    (15, vec![1, 10]),
                    (15, vec![3, 10]),
                    (15, vec![4, 10]),
                ],
            ),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts.clone() {
            test_unary_once_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_rhs = vec![
            vec![StreamData::D(10, vec![1, 10])],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![1, 10])],
            vec![StreamData::D(13, vec![1, 10])],
            vec![StreamData::D(14, vec![1, 10])],
            vec![StreamData::M(15, true)],
        ];

        let expected = vec![
            (0, vec![(10, vec![1, 10])]),
            (1, vec![(11, vec![1, 10])]),
            (2, vec![(12, vec![1, 10])]),
            (3, vec![(13, vec![1, 10])]),
            (4, vec![(14, vec![1, 10])]),
            (5, vec![(15, vec![1, 10])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permuts.clone() {
            test_unary_once_special(
                data_rhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }
    }

    #[test]
    fn test_unary_once_interval_one_one() {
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
                1,
                vec![(1, vec![1, 10]), (1, vec![3, 10]), (1, vec![4, 10])],
            ),
            (3, vec![(3, vec![2, 100])]),
            (4, vec![(4, vec![5, 5])]),
            (5, vec![(5, vec![6, 6])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(
            5,
            vec![(5, vec![1, 10]), (5, vec![3, 10]), (5, vec![4, 10])],
        )];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_inf() {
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
                1,
                vec![(1, vec![1, 10]), (1, vec![3, 10]), (1, vec![4, 10])],
            ),
            (
                2,
                vec![(2, vec![1, 10]), (2, vec![3, 10]), (2, vec![4, 10])],
            ),
            (
                3,
                vec![
                    (3, vec![2, 100]),
                    (3, vec![1, 10]),
                    (3, vec![3, 10]),
                    (3, vec![4, 10]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![5, 5]),
                    (4, vec![2, 100]),
                    (4, vec![1, 10]),
                    (4, vec![3, 10]),
                    (4, vec![4, 10]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![6, 6]),
                    (5, vec![5, 5]),
                    (5, vec![2, 100]),
                    (5, vec![1, 10]),
                    (5, vec![3, 10]),
                    (5, vec![4, 10]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
            (
                1,
                vec![(1, vec![1, 10]), (1, vec![3, 10]), (1, vec![4, 10])],
            ),
            (
                2,
                vec![
                    (2, vec![2, 100]),
                    (2, vec![1, 10]),
                    (2, vec![3, 10]),
                    (2, vec![4, 10]),
                ],
            ),
            (
                3,
                vec![
                    (3, vec![5, 5]),
                    (3, vec![2, 100]),
                    (3, vec![1, 10]),
                    (3, vec![3, 10]),
                    (3, vec![4, 10]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![6, 6]),
                    (4, vec![5, 5]),
                    (4, vec![2, 100]),
                    (4, vec![1, 10]),
                    (4, vec![3, 10]),
                    (4, vec![4, 10]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![7, 7]),
                    (5, vec![6, 6]),
                    (5, vec![5, 5]),
                    (5, vec![2, 100]),
                    (5, vec![1, 10]),
                    (5, vec![3, 10]),
                    (5, vec![4, 10]),
                ],
            ),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
                4,
                vec![(4, vec![1, 10]), (4, vec![3, 10]), (4, vec![4, 10])],
            ),
            (
                5,
                vec![(5, vec![1, 10]), (5, vec![3, 10]), (5, vec![4, 10])],
            ),
        ];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_one_ts_equal_tp() {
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
            (
                1,
                vec![(11, vec![1, 10]), (11, vec![3, 10]), (11, vec![4, 10])],
            ),
            (3, vec![(13, vec![2, 100])]),
            (4, vec![(14, vec![5, 5])]),
            (5, vec![(15, vec![6, 6])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(
            5,
            vec![(15, vec![1, 10]), (15, vec![3, 10]), (15, vec![4, 10])],
        )];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_one_different_ts_tp1() {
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
            (
                1,
                vec![(11, vec![1, 10]), (11, vec![3, 10]), (11, vec![4, 10])],
            ),
            (3, vec![(13, vec![2, 100])]),
            (4, vec![(14, vec![5, 5])]),
            (5, vec![(15, vec![6, 6])]),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(
            5,
            vec![(15, vec![1, 10]), (15, vec![3, 10]), (15, vec![4, 10])],
        )];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_inf_different_ts_tp() {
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
            (
                1,
                vec![(1, vec![1, 10]), (1, vec![3, 10]), (1, vec![4, 10])],
            ),
            (
                2,
                vec![(2, vec![1, 10]), (2, vec![3, 10]), (2, vec![4, 10])],
            ),
            (
                3,
                vec![
                    (3, vec![2, 100]),
                    (3, vec![1, 10]),
                    (3, vec![3, 10]),
                    (3, vec![4, 10]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![5, 5]),
                    (4, vec![2, 100]),
                    (4, vec![1, 10]),
                    (4, vec![3, 10]),
                    (4, vec![4, 10]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![6, 6]),
                    (5, vec![5, 5]),
                    (5, vec![2, 100]),
                    (5, vec![1, 10]),
                    (5, vec![3, 10]),
                    (5, vec![4, 10]),
                ],
            ),
        ];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(
            5,
            vec![(15, vec![1, 10]), (15, vec![3, 10]), (15, vec![4, 10])],
        )];

        let time_interval = TimeInterval::new(5, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder() {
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
            (0, vec![(0, vec![1, 1]), (0, vec![3, 3])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![2, 2]), (2, vec![3, 3])]),
            (
                3,
                vec![
                    (3, vec![1, 1]),
                    (3, vec![2, 2]),
                    (3, vec![3, 3]),
                    (3, vec![5, 5]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                    (5, vec![6, 6]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3])]),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                ],
            ),
        ];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(1, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (4, vec![(4, vec![1, 1]), (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1]), (5, vec![3, 3])]),
        ];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(4, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder_duplicates() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 2]), StreamData::D(2, vec![1, 1])],
            vec![
                StreamData::D(3, vec![5, 5]),
                StreamData::D(3, vec![1, 1]),
                StreamData::D(3, vec![2, 2]),
            ],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6, 6])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![3, 3])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![2, 2]), (2, vec![3, 3])]),
            (
                3,
                vec![
                    (3, vec![1, 1]),
                    (3, vec![2, 2]),
                    (3, vec![3, 3]),
                    (3, vec![5, 5]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                    (5, vec![6, 6]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3])]),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                ],
            ),
        ];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(1, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (4, vec![(4, vec![1, 1]), (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1]), (5, vec![3, 3])]),
        ];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let time_interval = TimeInterval::new(4, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder_duplicates1() {
        let seeds = test_seeds!();
        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 1])],
            vec![StreamData::D(3, vec![1, 1])],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let expected = vec![
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(7));
        for _x in 0..1000 {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn reorder_once_unary() {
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
            (0, vec![(0, vec![1, 1]), (0, vec![3, 3])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![2, 2]), (2, vec![3, 3])]),
            (
                3,
                vec![
                    (3, vec![1, 1]),
                    (3, vec![2, 2]),
                    (3, vec![3, 3]),
                    (3, vec![5, 5]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                    (5, vec![6, 6]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3])]),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![2, 2]),
                    (4, vec![3, 3]),
                    (4, vec![5, 5]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![2, 2]),
                    (5, vec![3, 3]),
                    (5, vec![5, 5]),
                ],
            ),
        ];

        let time_interval = TimeInterval::new(1, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (4, vec![(4, vec![1, 1]), (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1]), (5, vec![3, 3])]),
        ];

        let time_interval = TimeInterval::new(4, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_t() {
        let seeds = test_seeds!();
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 1])],
        ];

        let expected = vec![(2, vec![(2, vec![1, 1])])];
        let times = vec![(0, 0), (1, 1), (2, 2)];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }
    }

    fn test_unary_once_special(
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
            let ((mut lhs_input, cap_lhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input();
                    let output = lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &vec![],
                        )
                        .once(
                            time_stream.broadcast(),
                            &lhs_attrs,
                            TimeInterval::new(0, TS::INFINITY),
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

                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(new_index)))
                            .give_container(&mut vec![times[new_index].1]);

                        let tmp_cap = cap_lhs.delayed(&TimePoint(org_tp));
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
        println!("\nExpected:");
        //print_operator_result_t(&expected_res);
        println!("\nActual:");
        //print_operator_result_t(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    fn test_unary_once(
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
                    let (time_input, time_stream) = scope.new_unordered_input();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input();

                    let output = if time_interval.is_infinite() {
                        lhs_stream
                            .distribute(
                                LHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &vec![],
                            )
                            .once(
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
                            .once(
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

            // New order
            let new_order_lhs = new_order.apply(0, data_lhs.len());

            // give a list of pairs tp -> ts
            let max_length = data_lhs.len();
            for round in 0usize..max_length {
                if worker.index() == 0 {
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
        println!("\nExpected:");
        print_operator_result_t(&expected_res);
        println!("\nActual:");
        print_operator_result_t(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    // ONCE parks a beta until a position reaches its window, and a key's death
    // does not count parked betas. Here the beta at 1 (ts 10) is parked while
    // the later beta at 4 (ts 17) is unparked first, and the clean at 11 files
    // the key under 4's death (24). Time point 3's timestamp arrives late (as
    // it can across workers) and unparks 1, dead at 17, ahead of the key's
    // first run: without moving the key, the clean at 20 finds it holding a
    // beta dead for a pace ("due point too late" in debug builds). The
    // verdicts must equal those of the in-order run.
    #[test]
    fn once_unparked_beta_moves_its_key() {
        use crate::operators::test_infrastructure::{run_scripted, ScriptStep::*, ScriptedOperator};
        let late = vec![
            (Time(0, 8), 8),
            (Complete(0), 8),
            (Time(1, 10), 8),
            (Fact(1, vec![3, 4]), 8),
            (Time(2, 11), 8),
            (Time(4, 17), 8),
            (Fact(4, vec![3, 4]), 8),
            (Time(5, 20), 8),
            (Complete(2), 8),
            (Time(3, 14), 8),
            (Complete(5), 8),
        ];
        let in_order = vec![
            (Time(0, 8), 8),
            (Time(1, 10), 8),
            (Fact(1, vec![3, 4]), 8),
            (Time(2, 11), 8),
            (Time(3, 14), 8),
            (Time(4, 17), 8),
            (Fact(4, vec![3, 4]), 8),
            (Time(5, 20), 8),
            (Complete(5), 8),
        ];
        let op = ScriptedOperator::Once(TimeInterval::new(2, TS::FINITE(6)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let expected = run_scripted(op, attrs.clone(), in_order, 1).unwrap();
        let got = run_scripted(op, attrs, late, 1).unwrap();
        assert_eq!(expected, got);
    }

    // A timestamp below a beta without one places it (ONCE [1,2], the first
    // 7 lines of a differential-test case): A(0,2) at 358 and A(2,1) at 357
    // arrive before their timestamps, 359 has 610. 357's timestamp (609)
    // bounds 358 to [609, 610], so 360 (611) lies in the window of the beta
    // at 358, and its verdict at 360 must come out by 357's step. The betas
    // whose window reaches 357's outputs do not include 358, so the sweep of
    // that timestamp must be widened to reach it; without a widening the
    // verdict comes out only with 358's own timestamp. What this pins is
    // that the sweep reaches the time point right above 357: the band a
    // sweep reads is closed at its upper end, so a sweep widened to 357
    // alone reaches 358 as well as one widened to the whole stretch without
    // timestamps next to 357. The time points the case left without a
    // timestamp get theirs: 0 to 356 first, 358 its own (610) right after
    // 357's.
    #[test]
    fn once_a_timestamp_below_a_beta_without_one_places_it() {
        use crate::operators::test_infrastructure::{came_by, run_scripted_by_step, step_of, times, ScriptStep::*, ScriptedOperator};
        let mut steps = times((0..357).map(|tp| (tp, tp)), 8);
        steps.extend([
            (Fact(358, vec![0, 2]), 8),
            (Fact(357, vec![2, 1]), 8),
            (Time(359, 610), 0),
            (Fact(359, vec![1, 1]), 8),
            (Time(360, 611), 8),
            (Time(357, 609), 8),
            (Time(358, 610), 8),
            (Time(361, 613), 8),
            (Complete(361), 8),
        ]);
        let by = step_of(&steps, &Time(357, 609));
        let op = ScriptedOperator::Once(TimeInterval::new(1, TS::FINITE(2)));
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let by_step = run_scripted_by_step(op, attrs, steps, 1).unwrap();
        let mut got: Vec<(usize, Vec<Constant>)> = by_step.iter().map(|(_, tp, val)| (*tp, val.clone())).collect();
        got.sort();
        let expected = vec![
            (358, vec![Int(2), Int(1)]),
            (359, vec![Int(2), Int(1)]),
            (360, vec![Int(0), Int(2)]),
            (360, vec![Int(1), Int(1)]),
            (360, vec![Int(2), Int(1)]),
        ];
        assert_eq!(got, expected);
        came_by(&by_step, &[(360, vec![Int(0), Int(2)])], by);
    }

    /// Time point 0 stays live in an island of the data input while the facts
    /// above it stream through and settle (its timestamp is known), then its
    /// own facts arrive. Meanwhile the keys whose due windows lie above the
    /// island are cleaned as those settle, and those a late beta at 0 can
    /// still reach are held: its facts merge into their runs. Every verdict
    /// appears once, at exactly the positions a beta within the window
    /// satisfies (tp = ts).
    #[test]
    fn once_verdicts_under_a_persistent_island() {
        use crate::types::TransmissionRange::Single;
        use crate::types::TransmissionType;
        use std::collections::BTreeMap;

        for interval in [TimeInterval::new(0, TS::new(5)), TimeInterval::new(2, TS::new(5))] {
            let horizon = 150usize;
            // a key per time point, keys that come back every 21, one that
            // comes back every 5, and the island's keys again just above it
            let facts = |tp: usize| -> Vec<Vec<i64>> {
                let mut f = vec![vec![1_000 + tp as i64, 0], vec![(tp % 7) as i64, (tp % 3) as i64]];
                if tp % 5 == 0 {
                    f.push(vec![2_000 + (tp / 25) as i64, 1]);
                }
                if tp == 4 {
                    f.push(vec![1_000, 0]);
                }
                f
            };
            let straggler: Vec<Vec<i64>> = vec![vec![1_000, 0], vec![0, 0], vec![1_005, 0]];
            let attrs: Vec<String> = vec!["x".into(), "y".into()];
            let (send, recv) = std::sync::mpsc::channel();
            let send = std::sync::Arc::new(std::sync::Mutex::new(send));
            let straggler_w = straggler.clone();
            let attrs_w = attrs.clone();
            timely::execute(crate::progress::timely_config(1), move |worker| {
                let send = send.lock().unwrap().clone();
                let ((mut data_in, cap_data), (mut time_in, cap_time)) =
                    worker.dataflow::<TDataTime, _, _>(|scope| {
                        let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                        let (data_input, data_stream) = scope.new_unordered_input::<TransmissionType>();
                        data_stream
                            .distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs_w, &vec![])
                            .once(time_stream.broadcast(), &attrs_w, interval, default_options())
                            .1
                            .sink_costume(default_options())
                            .capture_into(send);
                        (data_input, time_input)
                    });
                let island = cap_data.delayed(&TimePoint(0));
                let mut tail = cap_data.delayed(&TDataTime::open(1));
                drop(cap_data);
                let mut clock = cap_time;
                time_in.activate().session(&clock.delayed(&TimePoint(0))).give(0usize);
                for tp in 1..horizon {
                    time_in.activate().session(&clock.delayed(&TimePoint(tp))).give(tp);
                    {
                        let at = tail.delayed(&TimePoint(tp));
                        let mut session = data_in.activate();
                        let mut session = session.session(&at);
                        for f in facts(tp) {
                            session.give((f.into_iter().map(Int).collect::<Vec<Constant>>(), vec![Single(tp)]));
                        }
                    }
                    clock.downgrade(&TDataTime::open(tp + 1));
                    tail = tail.delayed(&TDataTime::open(tp + 1));
                    worker.step();
                    worker.step();
                }
                {
                    let mut session = data_in.activate();
                    let mut session = session.session(&island);
                    for f in straggler_w.iter() {
                        session.give((f.iter().copied().map(Int).collect::<Vec<Constant>>(), vec![Single(0)]));
                    }
                }
                for _ in 0..3 {
                    worker.step();
                }
                drop(island);
                drop(tail);
                drop(clock);
                for _ in 0..4 {
                    worker.step();
                }
            })
            .unwrap();

            let mut got: BTreeMap<(usize, Vec<Constant>), usize> = BTreeMap::new();
            for event in recv {
                if let Event::Messages(_time, data) = event {
                    for (val, tps) in data {
                        for tp in flatten_transmission_ranges(tps) {
                            *got.entry((tp, val.clone())).or_insert(0) += 1;
                        }
                    }
                }
            }
            assert!(got.values().all(|n| *n == 1), "a verdict was emitted twice for {interval:?}");
            let mut betas: Vec<(usize, Vec<i64>)> = straggler.iter().map(|f| (0, f.clone())).collect();
            for tp in 1..horizon {
                betas.extend(facts(tp).into_iter().map(|f| (tp, f)));
            }
            let (a, b) = (interval.get_start(), interval.get_raw_end());
            let mut expected: BTreeMap<(usize, Vec<Constant>), usize> = BTreeMap::new();
            for (j, f) in betas {
                for i in j + a..=(j + b).min(horizon - 1) {
                    expected.insert((i, f.iter().copied().map(Int).collect()), 1);
                }
            }
            assert_eq!(got, expected, "verdicts of ONCE {interval:?} under an island");
        }
    }

    /// A bounded ONCE that answers by arithmetic (tp = ts under a domain cut)
    /// answers for the time points after the trace too, but once the time
    /// domain is closed it gives no verdict above its last time point. Here
    /// the time input names 0..=35 and closes while the data input still
    /// holds 33, 34 and 35, whose betas arrive after that. ONCE [1,3] answers
    /// 34..=36, 35..=37 and 36..=38 for them by arithmetic: 34 and 35 are in
    /// the trace, the time points above it are not. Every verdict lies inside
    /// the trace, at the positions a beta within the window satisfies, under
    /// a capability that covers it, whether the data input's open element
    /// goes with the time domain (then nothing is owed above 35: debug builds
    /// reported "partitioned emission with no mintable cover", release builds
    /// dropped the verdicts above 35) or stays at 33 until the late betas are
    /// in (then the verdicts above 35 went out under it).
    #[test]
    fn once_by_arithmetic_gives_no_verdict_above_a_closed_time_domain() {
        use crate::operators::data_structures::observation_sequence::TimestampLookup;
        use crate::types::TransmissionRange::Single;
        use crate::types::TransmissionType;
        use std::collections::BTreeSet;

        let last = 35usize;
        let late = 33usize;
        let interval = TimeInterval::new(1, TS::new(3));
        // betas at every fifth time point below the late ones
        let early: Vec<usize> = (0..late).step_by(5).collect();
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let mut expected: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        for j in early.iter().copied() {
            for i in j + 1..=(j + 3).min(last) {
                expected.insert((i, vec![Int(j as i64), Int(1)]));
            }
        }
        expected.extend([
            (34, vec![Int(33), Int(0)]),
            (35, vec![Int(33), Int(0)]),
            (35, vec![Int(34), Int(0)]),
        ]);
        for keep_tail in [false, true] {
            let (send, recv) = std::sync::mpsc::channel();
            let send = std::sync::Arc::new(std::sync::Mutex::new(send));
            let (early_w, attrs_w) = (early.clone(), attrs.clone());
            timely::execute(crate::progress::timely_config(1), move |worker| {
                let send = send.lock().unwrap().clone();
                let mut options = default_options();
                options.set_lookup(TimestampLookup::Identity);
                let ((mut data_in, cap_data), (mut time_in, cap_time)) = worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (data_input, data_stream) = scope.new_unordered_input::<TransmissionType>();
                    data_stream
                        .distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs_w, &vec![])
                        .once(time_stream.broadcast(), &attrs_w, interval, options)
                        .1
                        .sink_costume(default_options())
                        .capture_into(send);
                    (data_input, time_input)
                });
                let held: Vec<_> = (late..=last).map(|tp| (tp, cap_data.delayed(&TimePoint(tp)))).collect();
                let mut tail = cap_data.delayed(&TDataTime::open(0));
                drop(cap_data);
                let tail_stop = if keep_tail { late } else { last + 1 };
                let mut clock = cap_time;
                for tp in 0..=last {
                    time_in.activate().session(&clock.delayed(&TimePoint(tp))).give(tp);
                    if early_w.contains(&tp) {
                        let at = tail.delayed(&TimePoint(tp));
                        data_in.activate().session(&at).give((vec![Int(tp as i64), Int(1)], vec![Single(tp)]));
                    }
                    clock.downgrade(&TDataTime::open(tp + 1));
                    tail = tail.delayed(&TDataTime::open((tp + 1).min(tail_stop)));
                    worker.step();
                }
                // The time domain closes at 35; the data input holds 33, 34
                // and 35, and its open element at 33 while `keep_tail`.
                drop(clock);
                let tail = keep_tail.then_some(tail);
                for _ in 0..3 {
                    worker.step();
                }
                for (tp, cap) in held {
                    data_in.activate().session(&cap).give((vec![Int(tp as i64), Int(0)], vec![Single(tp)]));
                }
                for _ in 0..3 {
                    worker.step();
                }
                drop(tail);
                for _ in 0..3 {
                    worker.step();
                }
            })
            .unwrap();

            let mut got: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
            for event in recv {
                if let Event::Messages(time, data) = event {
                    let (lo, hi) = time.bounds().expect("a batch under Top");
                    for (val, tps) in data {
                        for tp in flatten_transmission_ranges(tps) {
                            assert!(lo <= tp && tp <= hi, "the verdict at {tp} went out under {time:?}");
                            got.insert((tp, val.clone()));
                        }
                    }
                }
            }
            assert_eq!(
                got, expected,
                "verdicts of ONCE [1,3] by arithmetic over a trace ending at {last}, open element kept: {keep_tail}"
            );
        }
    }

    /// A window starting at 0 off the LETPAST cycle owes what its operand
    /// port still holds: the port joins the owed open tail, so a beta that
    /// arrives there goes out under a capability covering the time points it
    /// reaches. Here the time input has named and settled 0..=9 while the
    /// operand still holds every time point from 2 up, as a lagging operator
    /// upstream does (a future window waiting for its lookahead, an anti-join
    /// waiting for its negated side), and then gives its beta at 2: ONCE [0,3]
    /// gives verdicts at 2..=5, each in a batch whose time covers its own time
    /// point. Before, the port was left out of the owed tail and an arrival
    /// there minted only its own time point, so the verdicts at 3..=5 went
    /// out relabelled to the open capability at 10; above one worker a
    /// consumer could settle 3..=5 before that batch arrived.
    #[test]
    fn a_window_from_zero_owes_what_its_operand_port_holds() {
        use crate::types::TransmissionRange::Single;
        use crate::types::TransmissionType;
        use std::collections::BTreeSet;

        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let ((mut data_in, cap_data), (mut time_in, cap_time)) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                let (data_input, data_stream) = scope.new_unordered_input::<TransmissionType>();
                data_stream
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &vec![])
                    .once(time_stream.broadcast(), &attrs, TimeInterval::new(0, TS::new(3)), default_options())
                    .1
                    .capture_into(send);
                (data_input, time_input)
            });
            // The operand holds every time point from 2 up.
            let operand = cap_data.delayed(&TDataTime::open(2));
            drop(cap_data);
            let mut clock = cap_time;
            for tp in 0..10 {
                time_in.activate().session(&clock.delayed(&TimePoint(tp))).give(tp);
                clock.downgrade(&TDataTime::open(tp + 1));
                worker.step();
            }
            for _ in 0..3 {
                worker.step();
            }
            data_in.activate().session(&operand.delayed(&TimePoint(2))).give((vec![Int(2), Int(0)], vec![Single(2)]));
            for _ in 0..3 {
                worker.step();
            }
            drop(operand);
            drop(clock);
            for _ in 0..3 {
                worker.step();
            }
        })
        .unwrap();

        let mut got: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        for event in recv {
            if let Event::Messages(time, data) = event {
                let (lo, hi) = time.bounds().expect("a batch under Top");
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        assert!(lo <= tp && tp <= hi, "the verdict at {tp} went out under {time:?}");
                        got.insert((tp, val.clone()));
                    }
                }
            }
        }
        let expected: BTreeSet<(usize, Vec<Constant>)> = (2..=5).map(|tp| (tp, vec![Int(2), Int(0)])).collect();
        assert_eq!(got, expected, "verdicts of ONCE [0,3] over the late beta");
    }

    // [a,*): a key waits out of the agenda until a timestamp reaches its first
    // A's timestamp plus a (`once_family::OnceKeys::Waiting`). Out of order:
    // an A arrives before its own timestamp (its opening is not final until
    // it does), a later timestamp arrives before the ones between, and an
    // earlier A lowers a waiting key's opening. The verdicts of ONCE and of
    // its aggregations (SUM walks every key in the map's order) must equal
    // those of the in-order run, at 1 and 2 workers. Test builds check at
    // every timestamp that a waiting key emits nothing (`check_waiting`).
    #[test]
    fn once_a_inf_waiting_keys_wake_when_their_window_opens() {
        use crate::operators::test_infrastructure::{run_scripted, ScriptStep::*, ScriptedOperator};
        use crate::parser::formula_syntax_tree::AggFunc::{Cnt, Sum};
        let ts = |tp: usize| 2 * tp;
        let facts = [(0, vec![1, 1]), (2, vec![2, 2]), (5, vec![2, 2]), (6, vec![3, 3]), (1, vec![3, 3])];
        let mut in_order = Vec::new();
        for tp in 0..10 {
            in_order.push((Time(tp, ts(tp)), 8));
            for (t, f) in facts.iter().filter(|(t, _)| *t == tp) {
                in_order.push((Fact(*t, f.clone()), 8));
            }
            in_order.push((Complete(tp), 8));
        }
        let late = vec![
            (Fact(2, vec![2, 2]), 8),
            (Time(0, 0), 8),
            (Fact(0, vec![1, 1]), 8),
            (Time(6, 12), 8),
            (Fact(6, vec![3, 3]), 8),
            (Time(2, 4), 8),
            (Complete(0), 8),
            (Time(1, 2), 8),
            (Fact(1, vec![3, 3]), 8),
            (Time(5, 10), 8),
            (Fact(5, vec![2, 2]), 8),
            (Time(3, 6), 8),
            (Time(4, 8), 8),
            (Complete(6), 8),
            (Time(9, 18), 8),
            (Time(7, 14), 8),
            (Time(8, 16), 8),
            (Complete(9), 8),
        ];
        let window = TimeInterval::new(5, TS::INFINITY);
        let attrs: Vec<String> = vec!["x0".into(), "x1".into()];
        for op in [ScriptedOperator::Once(window), ScriptedOperator::OnceAgg(window, Cnt), ScriptedOperator::OnceAgg(window, Sum)] {
            let expected = run_scripted(op, attrs.clone(), in_order.clone(), 1).unwrap();
            assert!(!expected.is_empty(), "{op:?}: no verdicts");
            for workers in [1, 2] {
                assert_eq!(run_scripted(op, attrs.clone(), late.clone(), workers), Ok(expected.clone()), "{op:?} at {workers} workers");
            }
        }
    }
}