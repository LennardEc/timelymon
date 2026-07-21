#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::past_temporal::past_operators::PastOperators;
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
                order.clone(),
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_inf() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_one_ts_equal_tp() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_one_different_ts_tp1() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_interval_one_inf_different_ts_tp() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder_duplicates() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_reorder_duplicates1() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn reorder_once_unary() {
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
                data_rhs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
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
                new_order_shuffle,
                time_interval.clone(),
            );

            test_unary_once(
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
    fn test_unary_once_t() {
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
                new_order_shuffle,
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
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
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
                        .once_infinite(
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
        new_order: fn(Vec<usize>) -> Vec<usize>,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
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
                            .once_infinite(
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
                            .once_finite(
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
            let mut lhs_inds = Vec::new();
            for i in 0..data_lhs.len() {
                lhs_inds.push(i);
            }
            let new_order_lhs = new_order(lhs_inds.clone());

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
}
