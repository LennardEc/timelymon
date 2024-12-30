#[cfg(test)]
mod test {
    use std::cmp::max;
    use std::collections::HashMap;
    use timely::dataflow::operators::{Broadcast, Capture, Probe, UnorderedInput};
    use timely::dataflow::operators::capture::Extract;
    use crate::operators::future_temporal::future_operators::{FutureOperators, mem_until};
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{new_order_reverse, new_order_shuffle, NUM_WORKERS, NUMBER_OF_ROUNDS, permutations, print_operator_result_t, sort_operator_result, StreamData};
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::TS;
    use crate::types::{default_options, Valuation, TDataTime};
    use crate::types::TDataTime::{TimePoint};

    #[test]
    fn mem_until_inf_interval() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(0, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(1, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(1, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(3, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));


        assert!(!mem_until(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(2, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(3, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(6, 5, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(6, 6, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
    }

    #[test]
    fn mem_until_0_diff_interval() {
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(10, 9, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(mem_until(9, 9, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(9, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(10, 9, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(!mem_until(9, 9, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(9, 8, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
    }

    #[test]
    fn mem_until_t() {
        // tp == ts
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(1))
        ));
        assert!(mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(1))
        ));

        assert!(!mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(mem_until(
            4,
            2,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(!mem_until(
            4,
            1,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));

        assert!(mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            2,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            1,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(!mem_until(
            4,
            0,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
    }

    #[test]
    fn mem_until_test_inf_at_x() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(!mem_until(4, 6, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));


        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(8, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));


        assert!(mem_until(6, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(6, 4, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(6, 6, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(6, 8, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));


        assert!(mem_until(6, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(8, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(10, 6, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(12, 8, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));


        assert!(!mem_until(8, 8, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
        assert!(!mem_until(8, 10, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
        assert!(mem_until(12, 8, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
    }

    #[test]
    fn mem_until_test_eq_ts() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));


        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(11, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(12, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(13, 10, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));


        assert!(mem_until(12, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(4, 1, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(!mem_until(4, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));

        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(9, 8, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));

        assert!(mem_until(11, 8, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
    }

    #[test]
    fn mem_until_inf_test() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
    }

    #[test]
    fn mem_until_test_eq_ts_2() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));

        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));

        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
    }

    #[test]
    fn property_test_until() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 1])],
        ];

        let data_expected = vec![
            (0, vec![vec![1, 1]]),
            (1, vec![vec![1, 1]]),
            (2, vec![vec![1, 1]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    data_expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval.clone(),
                );
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_until_debug() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 2])],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 1])]
        ];

        let data_expected = vec![
            (0, vec![vec![1, 1], vec![1, 2]]),
            (1, vec![vec![1, 1], vec![1, 2]]),
            (2, vec![vec![1, 1], vec![1, 2]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let _permutations_lhs = permutations(vecs);

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for _x in 0..500 {
            for rhs in vec![vec![0, 1, 2, 3, 4, 5]] {
                for lhs in vec![vec![3, 1, 2, 4, 5, 0]] {
                    c += 1;
                    test_until_property(
                        data_lhs.clone(),
                        data_rhs.clone(),
                        lhs_attrs.clone(),
                        rhs_attrs.clone(),
                        times.clone(),
                        data_expected.clone(),
                        rhs.clone(),
                        lhs.clone(),
                        time_interval.clone(),
                    );
                }
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_until_1() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 2])],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 1])],
        ];

        let data_expected = vec![
            (0, vec![vec![1, 1], vec![1, 2]]),
            (1, vec![vec![1, 1], vec![1, 2]]),
            (2, vec![vec![1, 1], vec![1, 2]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = permutations(vecs);

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for rhs in &permutations_lhs[0..100] {
            for lhs in permutations_lhs.clone() {
                c += 1;

                test_until_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    data_expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval.clone(),
                );
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_until_2() {
        let data_lhs = vec![
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(6, vec![1])],
            vec![StreamData::D(8, vec![1])],
            vec![StreamData::D(10, vec![1])],
            vec![StreamData::D(12, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(2, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(6, true)],
            vec![StreamData::M(8, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::D(12, vec![1, 1])],
        ];

        let data_expected = vec![
            (0, vec![vec![1, 1]]),
            (1, vec![vec![1, 1]]),
            (2, vec![vec![1, 1]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,2), (1,4), (2,6), (3,8), (4,10), (5,12)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(12));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    data_expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval.clone(),
                );
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_until_3() {
        let data_lhs = vec![
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(6, vec![1])],
            vec![StreamData::D(8, vec![1])],
            vec![StreamData::D(10, vec![1])],
            vec![StreamData::D(12, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(2, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(6, true)],
            vec![StreamData::M(8, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::D(12, vec![1, 1])],
        ];

        let data_expected = vec![
            (2, vec![vec![1, 1]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,2), (1,4), (2,6), (3,8), (4,10), (5,12)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(6));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    data_expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval.clone(),
                );
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_until_4() {
        let data_lhs = vec![
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(6, vec![1])],
            vec![StreamData::D(8, vec![1])],
            vec![StreamData::D(10, vec![1])],
            vec![StreamData::D(12, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::M(2, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(6, true)],
            vec![StreamData::M(8, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::D(12, vec![1, 1])],
        ];

        let data_expected = vec![
            (1, vec![vec![1, 1]]),
            (2, vec![vec![1, 1]]),
            (3, vec![vec![1, 1]]),
            (4, vec![vec![1, 1]]),
            (5, vec![vec![1, 1]]),
        ];

        let times = vec![(0,2), (1,4), (2,6), (3,8), (4,10), (5,12)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(8));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    data_expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval.clone(),
                );
            }
        }

        println!("number of iterations: {}", c.clone());
    }


    #[test]
    fn test_until_1() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 10])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10])]),
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10])]),
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(3), TS::new(10));

        for _i in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_until_2() {
        /*
        Data set: {
        @0
        P(1)

        @1
        P(1)

        @2
        P(1)

        @3
        P(1)
        Q(1,20)

        @4
        P(1)

        @5
        Q(1,10)
    }

        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) UNTIL[3, 10] Q(a,b)

        @0 (time point 0): (1,10) (1,20)
        @1 (time point 1): (1,10)
        @2 (time point 2): (1,10)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![1, 20])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 10])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![1, 20])]),
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10])]),
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        //let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        let time_interval = TimeInterval::new(TS::new(3), TS::new(8));

        for _i in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn test_until_3() {
        let expected = vec![
            (0, vec![(0, vec![1, 20])]),
            (1, vec![(1, vec![1, 10]), (1, vec![1, 20])]),
            (2, vec![(2, vec![1, 10]), (2, vec![1, 20])]),
            (3, vec![(3, vec![1, 10]), (3, vec![1, 20])]),
            (4, vec![(4, vec![1, 10])]),
            (5, vec![(5, vec![1, 10])]),
        ];

        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::M(5, true)],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![1, 20])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 10])]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(TS::new(0), TS::new(4));

        for _i in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn t() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![])],
            vec![StreamData::D(1, vec![])],
            vec![StreamData::D(2, vec![])],
            vec![StreamData::D(3, vec![])],
            vec![StreamData::D(4, vec![])],
            vec![StreamData::D(5, vec![])]
        ];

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
            (4, vec![(4, vec![7, 7])])
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(1), TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_eventually() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![])],
            vec![StreamData::D(1, vec![])],
            vec![StreamData::D(2, vec![])],
            vec![StreamData::D(3, vec![])],
            vec![StreamData::D(4, vec![])],
            vec![StreamData::D(5, vec![])]
        ];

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
            (4, vec![(4, vec![7, 7])])
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5)];

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(1), TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }


        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])]),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])])
        ];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (0, vec![(0, vec![7, 7])])
        ];

        let time_interval = TimeInterval::new(TS::new(5), TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_shuffle,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                new_order_reverse,
                time_interval.clone(),
            );
        }
    }


    fn test_until_property(data_lhs: Vec<Vec<StreamData>>, data_rhs: Vec<Vec<StreamData>>, lhs_attrs: Vec<String>, rhs_attrs: Vec<String>, times: Vec<(usize, usize)>, expected: Vec<(usize, Vec<Vec<i32>>)>, new_order_lhs: Vec<usize>, new_order_rhs: Vec<usize>, time_interval: TimeInterval, ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Valuation>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<Valuation>();

                    let output = lhs_stream
                        .distribute(&mut 0, true, &lhs_attrs, &rhs_attrs)
                        .until_finite(&mut 0, rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                               time_stream.broadcast(), &lhs_attrs, &rhs_attrs, time_interval, default_options()).1
                        .exhaust(&mut 0, time_stream.broadcast(), default_options());

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, time_input, probe)
                });

            // give a list of pairs tp -> ts
            let max_length = max(max(data_rhs.len(), data_lhs.len()), times.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < times.len() {
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index].0;
                        let org_ts = times[new_index].1;

                        time_input.session(cap_time.delayed(&TimePoint(org_tp))).give(org_ts);
                    }

                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_lhs.delayed(&TimePoint(prod));

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                                    lhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_rhs.delayed(&TimePoint(prod));

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                                    rhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }
                }
                worker.step();
            }
            worker.step();
        }).unwrap();

        let mut actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected
            .into_iter()
            .map(|(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for tup in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Int(*t))
                    }

                    tmp_vec_in.push(tmp_vec);
                }
                (TimePoint(timepoint), tmp_vec_in)
            })
            .collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);
        assert_eq!(expected_res, actual_res);
    }

    fn test_temporal_reordered(data_lhs: Vec<Vec<StreamData>>, data_rhs: Vec<Vec<StreamData>>, lhs_attrs: Vec<String>, rhs_attrs: Vec<String>, times: Vec<(usize, usize)>, expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>, new_order: fn(Vec<usize>) -> Vec<usize>, time_interval: TimeInterval) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Valuation>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<Valuation>();

                    let output = lhs_stream
                            .distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).until_finite(
                            &mut 0,
                            rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                            time_stream.broadcast(), &lhs_attrs, &rhs_attrs, time_interval, default_options()
                        ).1.exhaust(&mut 0, time_stream.broadcast(), default_options());

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, time_input, probe)
                });

            // New order
            let mut lhs_inds = Vec::new();
            for i in 0..data_lhs.len() {
                lhs_inds.push(i);
            }
            let new_order_lhs = new_order(lhs_inds.clone());

            let mut rhs_inds = Vec::new();
            for i in 0..data_rhs.len() {
                rhs_inds.push(i);
            }
            let new_order_rhs = new_order(rhs_inds.clone());

            // give a list of pairs tp -> ts
            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < times.len() {
                        let org_tp = times[round].0;
                        let org_ts = times[round].1;
                        time_input.session(cap_time.delayed(&TimePoint(org_tp))).give(org_ts);
                    }

                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_lhs.delayed(&TimePoint(prod));

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                                    lhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_rhs.delayed(&TimePoint(prod));

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                                    rhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }
                }
                worker.step();
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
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
                        tmp_vec.push(Int(*t))
                    }

                    tmp_vec_in.push(tmp_vec);
                }
                (TimePoint(timepoint), tmp_vec_in)
            }).collect();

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

