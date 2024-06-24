#![allow(dead_code)]
#[cfg(test)]
mod test {
    use std::cmp::max;
    use std::collections::HashMap;
    use std::vec;
    use rand::prelude::SliceRandom;
    use {std, TS};


    use operators::data_structures::partial_sequence::Intervals;
    use parser::formula_syntax_tree::{Arg, Constant};
    use ::{timely};
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::operators::{UnorderedInput, Probe, Capture, Input, Broadcast};
    use operators::data_structures::partial_sequence::Intervals::{Interval, Literal};
    use operators::filter::filters::FilterOperators;
    use operators::future_temporal::future_operators::{FutureOperators, mem_until};
    use operators::non_temporal_shared_functions::{find_common_bound_variables, get_common_variables, get_wanted_indices, split_keys, split_keys_values};
    use operators::past_temporal::past_operators::{mem_since, PastOperators};
    use operators::quantifiers::quantifier_operator::QuantifierOperators;
    use operators::relational::relational_operators::RelationalOperators;
    use operators::support::support_operators::SupportOperators;
    use parser::formula_syntax_tree::Constant::{Int, Str};
    use timeunits::TimeInterval;
    use types::{default_options, Record, TDataTime};
    use types::TDataTime::{TimePoint, Top};


    #[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    pub enum StreamData {
        D(usize, Vec<i32>),
        M(usize, bool),
    }

    const NUM_WORKERS: usize = 2;
    const NUMBER_OF_ROUNDS: usize = 100;

    fn new_order_reverse(x: Vec<usize>) -> Vec<usize> {
        let mut tmp = x.clone();
        tmp.reverse();
        tmp
    }

    fn new_order_shuffle(x: Vec<usize>) -> Vec<usize> {
        let mut t = x.clone();
        let mut rng = rand::thread_rng();
        t.shuffle(&mut rng);
        t
    }

    fn old_order(x: Vec<usize>) -> Vec<usize> {
        return x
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
                1,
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
                1,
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
                1,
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
                1,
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
                1,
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
                1,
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
    fn property_eventually_special() {
        // betas
        let data_rhs = vec![
            vec![StreamData::D(10, vec![1, 10]), StreamData::D(10, vec![3, 10]), StreamData::D(10, vec![4, 10]), ],
            vec![StreamData::M(11, true)],
            vec![StreamData::D(12, vec![2, 100])],
            vec![StreamData::D(13, vec![5, 5])],
            vec![StreamData::D(14, vec![6, 6])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![
            (0, vec![(10, vec![1,10]), (10, vec![2,100]), (10, vec![3,10]), (10, vec![4,10]), (10, vec![5,5]), (10, vec![6,6]), (10, vec![7,7])]),
            (1, vec![(11, vec![2,100]), (11, vec![5,5]), (11, vec![6,6]), (11, vec![7,7])]),
            (2, vec![(12, vec![2,100]), (12, vec![5,5]), (12, vec![6,6]), (12, vec![7,7])]),
            (3, vec![(13, vec![5,5]), (13, vec![6,6]), (13, vec![7,7])]),
            (4, vec![(14, vec![6,6]), (14, vec![7,7])]),
            (5, vec![(15, vec![7, 7])])
        ];

        let times = vec![(0,10), (1,11), (2,12), (3,13), (4,14), (5,15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = permutations(vecs);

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
            (0, vec![(10, vec![7,7])]),
            (1, vec![(11, vec![7,7])]),
            (2, vec![(12, vec![7,7])]),
            (3, vec![(13, vec![7,7])]),
            (4, vec![(14, vec![7,7])]),
            (5, vec![(15, vec![7, 7])])
        ];

        let times = vec![(0,10), (1,11), (2,12), (3,13), (4,14), (5,15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = permutations(vecs);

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

        let expected = vec![
            (0, vec![(10, vec![7,7])]),
            (1, vec![(11, vec![7,7])]),
        ];

        let times = vec![(0,10), (1,11)];

        let vecs = &[0, 1];
        let permuts1 = permutations(vecs);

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
        ];

        let expected = vec![
            (0, vec![(10, vec![7,7])])
        ];

        let times = vec![(0,10)];

        let vecs = &[0];
        let permuts1 = permutations(vecs);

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

        let times = vec![(0,10), (1,11), (2,12), (3,13), (4,14), (5,15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = permutations(vecs);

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
            (0, vec![(10, vec![7,7])]),
            (1, vec![(11, vec![7,7])]),
            (2, vec![(12, vec![7,7])]),
            (3, vec![(13, vec![7,7])]),
            (4, vec![(14, vec![7,7])]),
            (5, vec![(15, vec![7, 7])])
        ];

        let times = vec![(0,10), (1,11), (2,12), (3,13), (4,14), (5,15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = permutations(vecs);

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
            (0, vec![(10, vec![7,7])]),
            (1, vec![(11, vec![7,7])]),
            (2, vec![(12, vec![7,7])]),
            (3, vec![(13, vec![7,7])]),
            (4, vec![(14, vec![7,7])]),
            (5, vec![(15, vec![7, 7])])
        ];

        let times = vec![(0,10), (1,11), (2,12), (3,13), (4,14), (5,15)];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts1 = permutations(vecs);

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


    // negative since tests ---------------------------------------------------------------------------------


    // negative until tests

    // -----------------------------------------------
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
            vec![StreamData::D(0, vec![])],
            vec![StreamData::D(1, vec![])],
            vec![StreamData::D(2, vec![])],
            vec![StreamData::D(3, vec![])],
            vec![StreamData::D(4, vec![])],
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
                1,
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                old_order,
                time_interval.clone(),
            );

            test_temporal_reordered(
                1,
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
            vec![StreamData::D(0, vec![])],
            vec![StreamData::D(1, vec![])],
            vec![StreamData::D(2, vec![])],
            vec![StreamData::D(3, vec![1, 20])],
            vec![StreamData::D(4, vec![])],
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
                1,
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
                1,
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
                1,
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
                1,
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
    fn get_common_variables_test() {
        let vs1 = vec!["a".into(), "b".into(), "c".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected = (vec!["a".into(), "b".into(), "c".into()], vec![3, 1, 0]);

        assert_eq!(expected, actual);

        let vs1 = vec!["a".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected = (vec!["a".into()], vec![3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_values_test() {
        let vs1 = vec!["a".into(), "b".into()];
        let _data1 = vec![
            Arg::Cst(Str("a".parse().unwrap())),
            Arg::Cst(Str("b".parse().unwrap())),
        ];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![
            (Str("c".parse().unwrap())),
            (Str("b".parse().unwrap())),
            (Str("w".parse().unwrap())),
            (Str("a".parse().unwrap())),
        ];

        let (_actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(
            vec![
                (Str("a".parse().unwrap())),
                (Str("b".parse().unwrap()))
            ],
            split_key_res
        );

        let vs1 = vec!["w".into(), "c".into()];
        let _data1 = vec![
            (Str("a".parse().unwrap())),
            (Str("b".parse().unwrap())),
        ];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![
            (Str("c".parse().unwrap())),
            (Str("b".parse().unwrap())),
            (Str("w".parse().unwrap())),
            (Str("a".parse().unwrap())),
        ];

        let (_actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(
            vec![
                (Str("w".parse().unwrap())),
                (Str("c".parse().unwrap()))
            ],
            split_key_res
        );
    }

    #[test]
    fn index_data_structure_test() {
        let alpha_1_keys = vec!["a".into(), "b".into(), "c".into()];
        let alpha_2_keys = vec!["t".into(), "d".into()];
        let alpha1 = vec![(Int(1)), (Str("b".into())), (Int(2))];
        let alpha2 = vec![(Str("test1".into())), (Str("test".into()))];

        let beta_1_keys = vec!["b".into(), "c".into(), "w".into(), "t".into(), "a".into()];
        let beta_2_keys = vec!["d".into(), "t".into()];
        let beta1 = vec![
            (Str("b".into())),
            (Int(2)),
            (Str("w".into())),
            (Str("t".into())),
            (Int(1)),
        ];
        let beta2 = vec![(Str("test".into())), (Str("test1".into()))];

        let (_common_1, order_1) = get_common_variables(alpha_1_keys.clone(), beta_1_keys.clone());
        let (_common_2, order_2) = get_common_variables(alpha_2_keys.clone(), beta_2_keys.clone());

        // check that beta and alpha hash to the same entry
        let mut index1: HashMap<Vec<Constant>, i32> = HashMap::new();
        // case 1 alpha then beta
        index1.insert(alpha1.clone(), 10);
        let key1 = split_keys_values(beta1, order_1);
        assert!(index1.contains_key(&*key1));
        assert_eq!(*index1.entry(key1.clone()).or_default(), 10);

        // check that beta and alpha hash to the same entry
        let mut index2: HashMap<Vec<Constant>, i32> = HashMap::new();
        // case 2 beta then alpha
        let key2 = split_keys_values(beta2, order_2);
        index2.insert(key2.clone(), 100);
        assert!(index2.contains_key(&*alpha2));
        assert_eq!(*index2.entry(alpha2.clone()).or_default(), 100);
    }

    #[test]
    fn find_common_vars() {
        let vs1 = vec!["x".into(), "y".into(), "s".into()];
        let vs2 = vec!["z".into(), "x".into(), "w".into(), "s".into()];

        let actual = find_common_bound_variables(vs1, vs2);

        let expected = (
            vec!["x".into(), "s".into(), "y".into(), "z".into(), "w".into()],
            vec![0, 2],
            vec![1, 3],
        );

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_test() {
        let tuple = vec![1, 2, 3];
        let key_indices = vec![1, 0];

        let expected = (vec![2, 1], vec![3]);
        let actual = split_keys(tuple, &key_indices);

        assert_eq!(expected, actual);
    }

    #[test]
    fn join_test() {
        let data_lhs = vec![
            vec![(0, vec![0]), (0, vec![1]), (0, vec![2])],
            vec![(1, vec![3]), (1, vec![4]), (1, vec![5])],
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])],
        ];

        let data_rhs = vec![
            vec![
                (0, vec![0, 10]),
                (0, vec![1, 100]),
                (0, vec![4, 10]),
                (0, vec![2, 10]),
            ],
            vec![(1, vec![1, 11]), (1, vec![7, 11]), (1, vec![5, 11])],
            vec![(2, vec![0, 12]), (2, vec![7, 12]), (2, vec![4, 12])],
        ];

        let expected = vec![
            (
                0,
                vec![(0, vec![0, 10]), (0, vec![1, 100]), (0, vec![2, 10])],
            ),
            (1, vec![(1, vec![5, 11])]),
            (2, vec![(2, vec![7, 12])]),
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];

        test_join(
            0,
            data_lhs.clone(),
            data_rhs.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
    }
    #[test]
    fn join_test1() {
        let data_lhs = vec![
            vec![(0, vec!["0".to_string()]), (0, vec!["1".to_string()]), (0, vec!["2".to_string()])],
            vec![(1, vec!["3".to_string()]), (1, vec!["4".to_string()]), (1, vec!["5".to_string()])],
            vec![(2, vec!["6".to_string()]), (2, vec!["7".to_string()]), (2, vec!["8".to_string()])],
        ];

        let data_rhs = vec![
            vec![
                (0, vec!["0".to_string(), "10".to_string()]),
                (0, vec!["1".to_string(), "100".to_string()]),
                (0, vec!["4".to_string(), "10".to_string()]),
                (0, vec!["2".to_string(), "10".to_string()]),
            ],
            vec![(1, vec!["1".to_string(), "11".to_string()]), (1, vec!["7".to_string(), "11".to_string()]), (1, vec!["5".to_string(), "11".to_string()])],
            vec![(2, vec!["0".to_string(), "12".to_string()]), (2, vec!["7".to_string(), "12".to_string()]), (2, vec!["4".to_string(), "12".to_string()])],
        ];

        let expected = vec![
            (
                0,
                vec![(0, vec!["0".to_string(), "10".to_string()]), (0, vec!["1".to_string(), "100".to_string()]), (0, vec!["2".to_string(), "10".to_string()])],
            ),
            (1, vec![(1, vec!["5".to_string(), "11".to_string()])]),
            (2, vec![(2, vec!["7".to_string(), "12".to_string()])]),
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];

        test_join1(
            0,
            data_lhs.clone(),
            data_rhs.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
    }

    #[test]
    fn sub_test() {
        let bot = "Ol";
        let key = vec![Arg::Cst(Str(bot.to_string()))];
        let key1 = vec![Arg::Cst(Str(bot.to_string()))];
        //let key1 = vec![Arg::Str(format!("Oly{}01", "ion"))];

        let mut tmp = HashMap::new();
        tmp.insert(key, true);

        if let Some(t) = tmp.get(&key1) {
            assert!(t);
        }
        else {
            assert!(false);
        }

    }

    #[test]
    fn join_test2() {
        let data_lhs = vec![
            vec![(0, vec!["Olyion01".to_string()]), (0, vec!["ABC ^%$%^$%&".to_string()]), (0, vec!["Aethelflæd".to_string()])],
            vec![(1, vec!["3".to_string()]), (1, vec!["4".to_string()]), (1, vec!["5".to_string()])],
            vec![(2, vec!["6".to_string()]), (2, vec!["Plaça de Maig".to_string()]), (2, vec!["8".to_string()])],
        ];

        let data_rhs = vec![
            vec![
                (0, vec![format!("Olyion01")]),
                (0, vec!["ABC ^%$%^$%&".to_string()]),
                (0, vec!["4".to_string()]),
                (0, vec!["Aethelflæd".to_string()]),
            ],
            vec![(1, vec!["1".to_string()]), (1, vec!["7".to_string()]), (1, vec!["5".to_string()])],
            vec![(2, vec!["0".to_string()]), (2, vec!["Plaça de Maig".to_string()]), (2, vec!["4".to_string()])],
        ];

        let expected = vec![
            (
                0,
                vec![(0, vec!["Olyion01".to_string()]), (0, vec!["ABC ^%$%^$%&".to_string()]), (0, vec!["Aethelflæd".to_string()])],
            ),
            (1, vec![(1, vec!["5".to_string()])]),
            (2, vec![(2, vec!["Plaça de Maig".to_string()])]),
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into()];

        test_join1(
            0,
            data_lhs.clone(),
            data_rhs.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
    }

    #[test]
    fn union_test() {
        let data_lhs = vec![
            vec![(0, vec![0, 20]), (0, vec![1, 20]), (0, vec![2, 20])],
            vec![(1, vec![3, 20]), (1, vec![4, 20]), (1, vec![5, 20])],
            vec![(2, vec![6, 20]), (2, vec![7, 20]), (2, vec![8, 20])],
        ];

        let data_rhs = vec![
            vec![(0, vec![10, 0]), (0, vec![10, 4]), (0, vec![10, 2])],
            vec![(1, vec![11, 1]), (1, vec![11, 7]), (1, vec![11, 5])],
            vec![(2, vec![12, 0]), (2, vec![12, 7]), (2, vec![12, 4])],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![0, 10]),
                    (0, vec![0, 20]),
                    (0, vec![1, 20]),
                    (0, vec![2, 10]),
                    (0, vec![2, 20]),
                    (0, vec![4, 10]),
                ],
            ),
            (
                1,
                vec![
                    (1, vec![1, 11]),
                    (1, vec![3, 20]),
                    (1, vec![4, 20]),
                    (1, vec![5, 11]),
                    (1, vec![5, 20]),
                    (1, vec![7, 11]),
                ],
            ),
            (
                2,
                vec![
                    (2, vec![0, 12]),
                    (2, vec![4, 12]),
                    (2, vec![6, 20]),
                    (2, vec![7, 12]),
                    (2, vec![7, 20]),
                    (2, vec![8, 20]),
                ],
            ),
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into(), "y".into()];
        let rhs_attrs = vec!["y".into(), "x".into()];

        test_join(
            1,
            data_lhs.clone(),
            data_rhs.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
    }

    #[test]
    fn anti_join_test() {
        let data_lhs = vec![
            vec![(0, vec![0]), (0, vec![1]), (0, vec![2])],
            vec![(1, vec![3]), (1, vec![4]), (1, vec![5])],
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])],
        ];
        let data_rhs = vec![
            vec![(0, vec![0]), (0, vec![3]), (0, vec![6])],
            vec![(1, vec![1]), (1, vec![4]), (1, vec![7])],
            vec![(2, vec![2]), (2, vec![5]), (2, vec![8])],
        ];

        let times = vec![(1), (2), (3), (4)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into()];

        let expected = vec![
            (0, vec![(0, vec![1]), (0, vec![2])]),
            (1, vec![(1, vec![3]), (1, vec![5])]),
            (2, vec![(2, vec![6]), (2, vec![7])]),
        ];

        test_join(
            2,
            data_lhs.clone(),
            data_rhs.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
    }

    #[test]
    fn get_wanted_indices_test() {
        let column_attrs = vec!["a".into(), "b".into(), "c".into()];
        let unwanted_column_attrs = vec!["c".into()];

        let (indices, new_attrs) = get_wanted_indices(&column_attrs, &unwanted_column_attrs);

        let expected_indices = vec![0, 1];

        assert_eq!(vec!["a".to_string(), "b".to_string()], new_attrs);
        assert_eq!(expected_indices, indices);
    }

    #[test]
    fn projection_test() {
        let data = vec![
            vec![(0, vec![0, 100]), (0, vec![1, 101]), (0, vec![2, 102])],
            vec![(1, vec![3, 113]), (1, vec![4, 114]), (1, vec![5, 115])],
            vec![(2, vec![6, 126]), (2, vec![7, 127]), (2, vec![8, 128])],
        ];

        let times = vec![(1, 1), (2, 2), (3, 3)];

        let attrs = vec!["x".into(), "y".into()];

        let mut unwanted_attrs = vec!["y".into()];

        let mut expected = vec![
            (0, vec![vec![0], vec![1], vec![2]]),
            (1, vec![vec![3], vec![4], vec![5]]),
            (2, vec![vec![6], vec![7], vec![8]]),
        ];

        test_projection(
            data.clone(),
            attrs.clone(),
            unwanted_attrs.clone(),
            times.clone(),
            expected.clone(),
        );

        unwanted_attrs = vec!["x".into()];

        expected = vec![
            (0, vec![vec![100], vec![101], vec![102]]),
            (1, vec![vec![113], vec![114], vec![115]]),
            (2, vec![vec![126], vec![127], vec![128]]),
        ];

        test_projection(
            data.clone(),
            attrs.clone(),
            unwanted_attrs.clone(),
            times.clone(),
            expected.clone(),
        );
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
    fn test_equality() {
        let schema = vec!["a".to_string(), "b".to_string()];
        let target = "b".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0, 0]), (0, vec![2, 2])],
            vec![(1, vec![1, 1]), (1, vec![3, 3])],
            vec![(2, vec![5, 5])]
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 0, 0]), (0, vec![2, 2, 2])]),
            (1, vec![(1, vec![1, 1, 1]), (1, vec![3, 3, 3])]),
            (2, vec![(2, vec![5, 5, 5])]),
        ];

        let times = vec![(0,1),(1,2),(2,3)];

        test_equal(data, schema, target, new_var, times,exp);
    }

    #[test]
    fn test_equality1() {
        let schema = vec!["a".to_string()];
        let target = "a".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0]), (0, vec![2])],
            vec![(1, vec![1]), (1, vec![3])],
            vec![(2, vec![5])]
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 0]), (0, vec![2, 2])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![5, 5])]),
        ];

        let times = vec![(0,1),(1,2),(2,3)];

        test_equal(data, schema, target, new_var, times,exp);
    }


    #[test]
    fn test_equality2() {
        let schema = vec!["a".to_string(), "b".to_string()];
        let target = "a".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0, 1]), (0, vec![2, 3])],
            vec![(1, vec![1, 2]), (1, vec![3, 4])],
            vec![(2, vec![5, 6])]
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 1, 0]), (0, vec![2, 3, 2])]),
            (1, vec![(1, vec![1, 2, 1]), (1, vec![3, 4, 3])]),
            (2, vec![(2, vec![5, 6, 5])]),
        ];

        let times = vec![(0,1),(1,2),(2,3)];

        test_equal(data, schema, target, new_var, times,exp);
    }




    fn test_negative_temporal_property(data_lhs: Vec<Vec<StreamData>>, data_rhs: Vec<Vec<StreamData>>, lhs_attrs: Vec<String>, rhs_attrs: Vec<String>, times: Vec<(usize, usize)>, expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>, new_order_lhs: Vec<usize>, new_order_rhs: Vec<usize>, time_interval: TimeInterval, ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Record>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<Record>();

                    let output = if mode {
                        lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).
                            neg_since(&mut 0, rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                                      time_stream.broadcast(), &lhs_attrs, &rhs_attrs, time_interval, false).1
                            .exhaust(&mut 0, time_stream.broadcast(),  default_options())
                    } else {
                        lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).
                            neg_until(&mut 0, rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                                      time_stream.broadcast(), &lhs_attrs, &rhs_attrs, time_interval, false).1
                            .exhaust(&mut 0, time_stream.broadcast(), default_options())
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, time_input, probe)
                });

            // give a list of pairs tp -> ts
            let max_length = max(max(data_rhs.len(), data_lhs.len()), times.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < times.len() {
                        time_input.session(cap_time.delayed(&TimePoint(times[round].0))).give(times[round].1);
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
                                    let event =
                                        data.iter().cloned().map(|arg| Int(arg)).collect();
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
                                    let event = data.iter().cloned().map(|arg| Int(arg)).collect();
                                    rhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }
                }
                worker.step();
            }

            let tmp_cap = cap_lhs.delayed(&Top);
            lhs_input.session(tmp_cap).give(vec![]);

            let tmp_cap1 = cap_rhs.delayed(&Top);
            rhs_input.session(tmp_cap1).give(vec![]);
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
        assert_eq!(expected_res, actual_res);
    }

    fn test_until_property(
        data_lhs: Vec<Vec<StreamData>>,
        data_rhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<Vec<i32>>)>,
        new_order_lhs: Vec<usize>,
        new_order_rhs: Vec<usize>,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Record>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<Record>();

                    let output = lhs_stream
                        .distribute(&mut 0, true, &lhs_attrs, &rhs_attrs)
                        .until(&mut 0, rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                            time_stream.broadcast(), &lhs_attrs, &rhs_attrs, time_interval, false).1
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

            let tmp_cap = cap_lhs.delayed(&Top);
            lhs_input.session(tmp_cap).give(vec![]);
            let tmp_cap1 = cap_rhs.delayed(&Top);
            rhs_input.session(tmp_cap1).give(vec![]);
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

    fn test_projection(
        data: Vec<Vec<(usize, Vec<i32>)>>,
        attrs: Vec<String>,
        unwanted_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<Vec<i32>>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (input, stream) = scope.new_input::<Record>();
                let (_attrs, output) = stream.projection(&mut 0, &attrs, &unwanted_attrs);

                let probe = output.probe();
                output.capture_into(send);

                (input, probe)
            });

            for round in 0usize..data.len() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|tuple| {
                        let (_ts, tup) = tuple.clone();
                        let event = tup.iter().cloned().map(|arg| (Int(arg))).collect();
                        input.send(event);
                    });
                }

                input.advance_to(TimePoint(times[round].0));
                worker.step_while(|| probe.less_than(input.time()));
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned().map(|(time, tuples)| (time, tuples)).collect();

        let mut expected_res = expected.into_iter().map(|(timepoint, tuples)| {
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

    fn test_temporal_reordered(
        join_var: i32,
        data_lhs: Vec<Vec<StreamData>>,
        data_rhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: fn(Vec<usize>) -> Vec<usize>,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, cap_lhs), (mut rhs_input, cap_rhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Record>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<Record>();

                    let output = match join_var {
                        0 => {
                            lhs_stream
                                .distribute(&mut 0, true, &lhs_attrs, &rhs_attrs)
                                .since(
                                    &mut 0,
                                    rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                                    time_stream.broadcast(),
                                    &lhs_attrs,
                                    &rhs_attrs,
                                    time_interval,
                                    false
                                )
                                .1
                                .exhaust(&mut 0, time_stream.broadcast(),default_options())
                        }
                        1 => lhs_stream
                            .distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).until(
                                &mut 0,
                                rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs),
                                time_stream.broadcast(),
                                &lhs_attrs,
                                &rhs_attrs,
                                time_interval,
                                false
                            ).1
                            .exhaust(&mut 0, time_stream.broadcast(),default_options()),
                        _ => panic!(),
                    };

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

            let tmp_cap = cap_lhs.delayed(&Top);
            lhs_input.session(tmp_cap).give(vec![]);

            let tmp_cap1 = cap_rhs.delayed(&Top);
            rhs_input.session(tmp_cap1).give(vec![]);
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

    fn test_join(
        join_var: i32,
        data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
        data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<usize>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (lhs_input, lhs_stream) = scope.new_input::<Record>();
                let (rhs_input, rhs_stream) = scope.new_input::<Record>();

                let (_attr, output) = match join_var {
                    0 => lhs_stream.join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    1 => lhs_stream.union(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    2 => lhs_stream.anti_join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    _ => panic!(),
                };

                let probe = output.probe();
                output.capture_into(send);
                (lhs_input, rhs_input, probe)
            });

            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(_t, data)| {
                            let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                            lhs_input.send(event);
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(_t, data)| {
                            let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                            rhs_input.send(event);
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(TimePoint(new_time));
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(TimePoint(new_time));
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                } else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }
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

    fn test_join1(
        join_var: i32,
        data_lhs: Vec<Vec<(usize, Vec<String>)>>,
        data_rhs: Vec<Vec<(usize, Vec<String>)>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<usize>,
        expected: Vec<(usize, Vec<(usize, Vec<String>)>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (lhs_input, lhs_stream) = scope.new_input::<Record>();
                let (rhs_input, rhs_stream) = scope.new_input::<Record>();

                let (_attr, output) = match join_var {
                    0 => lhs_stream.join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    1 => lhs_stream.union(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    2 => lhs_stream.anti_join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs),
                    _ => panic!(),
                };

                let probe = output.probe();
                output.capture_into(send);
                (lhs_input, rhs_input, probe)
            });

            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(_t, data)| {
                            let event = data.iter().cloned().map(|arg| (Str(arg))).collect();
                            lhs_input.send(event);
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(_t, data)| {
                            let event = data.iter().cloned().map(|arg| (Str(arg))).collect();
                            rhs_input.send(event);
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(TimePoint(new_time));
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(TimePoint(new_time));
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                } else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }
            }
        })
            .unwrap();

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
                        tmp_vec.push(Str(t.clone()))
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

    fn test_equal(
        data: Vec<Vec<(usize, Vec<i32>)>>,
        attrs: Vec<String>,
        target: String,
        new_attr: String,
        times : Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(1), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, _probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (input, stream) = scope.new_input::<Record>();

                let (_attr, output) = stream.equality(&mut 0, &attrs, &target, &new_attr);

                let probe = output.probe();
                output.capture_into(send);
                (input, probe)
            });

            //let max_length = max(data_rhs.len(), data_lhs.len());
            for (round, tp) in times.clone() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|(_, data)| {
                        let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                        input.send(event);
                    });
                }

                input.advance_to(TimePoint(tp));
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




    fn test_unary_eventually_special(data_lhs: Vec<Vec<StreamData>>, lhs_attrs: Vec<String>, times: Vec<(usize, usize)>, expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>, new_order: Vec<usize>) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();
            let ((mut lhs_input, cap_lhs), (mut time_input, cap_time), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<Record>();
                    let output = lhs_stream
                                .distribute(&mut 0, true, &lhs_attrs, &vec![])
                                .eventually_zero_inf(&mut 0, &lhs_attrs).1
                                .exhaust(&mut 0, time_stream.broadcast(),default_options());
                    let probe = output.probe();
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
                                    let event = data.iter().cloned().map(|arg| (Int(arg))).collect();
                                    lhs_input.session(tmp_cap.clone()).give(event);
                                }
                                _ => {}
                            };
                        });
                    }
                }
                worker.step();
            }

            let tmp_cap = cap_lhs.delayed(&Top);
            lhs_input.session(tmp_cap).give(vec![]);
            let time_cap = cap_time.delayed(&Top);
            time_input.session(time_cap).give(0);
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
            })
            .collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        //println!("\nExpected:");
        //print_operator_result_t(&expected_res);
        //println!("\nActual:");
        //print_operator_result_t(&actual_res);
        assert_eq!(expected_res, actual_res);
    }
}
