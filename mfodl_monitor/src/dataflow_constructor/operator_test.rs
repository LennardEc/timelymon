// todo but distribute before since and until
#[cfg(test)]
mod test {
    use super::*;
    use ::{std, TS};
    use std::cmp::max;
    use std::collections::HashMap;
    use std::hash::Hash;
    use std::vec;
    use rand::{Rng, StdRng};

    use timely;
    use timely::dataflow::operators::{Inspect, Probe, UnorderedInput};
    use timely::dataflow::operators::Input;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::channels::pact::Pipeline;
    use timely::dataflow::{InputHandle, ProbeHandle};
    use timely::progress::nested::product::Product;
    use dataflow_constructor::dataflow_constructor::Record;
    use dataflow_constructor::operators::{find_common_bound_variables, get_common_variables, Operators, split_keys, split_keys_values, process_alpha, process_beta, compute_beta_satisfaction, compute_alpha_satisfactions, mem_since, mem_until, get_wanted_indices};
    use dataflow_constructor::SatisfactionDs::{Intervals, NaiveSatisfactionDs, SatisfactionDs};
    use dataflow_constructor::SatisfactionDs::Intervals::{Interval, Literal};
    use parser::formula_syntax_tree::Arg;
    use timeunits::TimeInterval;

    #[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    pub enum StreamData {
        D(usize, Vec<i32>),
        M(usize, bool),
        F(usize, bool),
    }

    const NUM_WORKERS: usize = 4;
    const NUMBER_OF_ROUNDS: usize = 10;

    fn new_order_reverse(x : Vec<usize>) -> Vec<usize> {
        let mut tmp = x.clone();
        tmp.reverse();
        tmp
    }

    fn new_order_shuffle(x : Vec<usize>) -> Vec<usize> {
        let mut t = x.clone();
        let mut rng = StdRng::new().unwrap();
        rng.shuffle(&mut t);
        t
    }

    // since tests ---------------------------------------------------------------------------------

    #[test]
    fn reorder_once_since() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![])],
            vec![StreamData::D(1, vec![])],
            vec![StreamData::D(2, vec![])],
            vec![StreamData::D(3, vec![])],
            vec![StreamData::D(4, vec![])],
            vec![StreamData::D(5, vec![])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 2])],
            vec![StreamData::D(3, vec![5,5])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6,6])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![3, 3])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![2, 2]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3]), (3, vec![5, 5])]),
            (4, vec![(4, vec![1, 1]), (4, vec![2, 2]), (4, vec![3, 3]), (4, vec![5, 5])]),
            (5, vec![(5, vec![1, 1]), (5, vec![2, 2]), (5, vec![3, 3]), (5, vec![5, 5]), (5, vec![6, 6])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec![];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3])]),
            (4, vec![(4, vec![1, 1]), (4, vec![2, 2]), (4, vec![3, 3]), (4, vec![5, 5])]),
            (5, vec![(5, vec![1, 1]), (5, vec![2, 2]), (5, vec![3, 3]), (5, vec![5, 5])]),
        ];


        let time_interval = TimeInterval::new(TS::new(1), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (4, vec![(4, vec![1, 1]), (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1]), (5, vec![3, 3])]),
        ];


        let time_interval = TimeInterval::new(TS::new(4), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn reorder_once() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::F(0, true)],
            vec![StreamData::F(1, true)],
            vec![StreamData::F(2, true)],
            vec![StreamData::F(3, true)],
            vec![StreamData::F(4, true)],
            vec![StreamData::F(5, true)],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 2])],
            vec![StreamData::D(3, vec![5,5])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6,6])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![3, 3])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![2, 2]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3]), (3, vec![5, 5])]),
            (4, vec![(4, vec![1, 1]), (4, vec![2, 2]), (4, vec![3, 3]), (4, vec![5, 5])]),
            (5, vec![(5, vec![1, 1]), (5, vec![2, 2]), (5, vec![3, 3]), (5, vec![5, 5]), (5, vec![6, 6])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![1, 1]), (2, vec![3, 3])]),
            (3, vec![(3, vec![1, 1]), (3, vec![2, 2]), (3, vec![3, 3])]),
            (4, vec![(4, vec![1, 1]), (4, vec![2, 2]), (4, vec![3, 3]), (4, vec![5, 5])]),
            (5, vec![(5, vec![1, 1]), (5, vec![2, 2]), (5, vec![3, 3]), (5, vec![5, 5])]),
        ];


        let time_interval = TimeInterval::new(TS::new(1), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());

            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (4, vec![(4, vec![1, 1]), (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1]), (5, vec![3, 3])]),
        ];


        let time_interval = TimeInterval::new(TS::new(4), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }


    #[test]
    fn mult_worker_since() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1]), StreamData::D(0, vec![10]), StreamData::D(0, vec![100]), StreamData::D(0, vec![1000])],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![10]), StreamData::D(1, vec![100]), StreamData::D(1, vec![1000])],
            vec![StreamData::D(2, vec![1]), StreamData::D(2, vec![10]), StreamData::D(2, vec![100]), StreamData::D(2, vec![1000])],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![10]), StreamData::D(3, vec![100]), StreamData::D(3, vec![1000])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![10]), StreamData::D(4, vec![100]), StreamData::D(4, vec![1000])],
            vec![StreamData::D(5, vec![1]), StreamData::D(5, vec![10]), StreamData::D(5, vec![100]), StreamData::D(5, vec![1000])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![10, 10])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![100, 100])],
            vec![StreamData::D(3, vec![1000, 1000])],
            vec![StreamData::D(4, vec![666, 666])],
            vec![StreamData::D(5, vec![777, 777])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![10, 10])]),
            (1, vec![(1, vec![1, 1]), (1, vec![10, 10])]),
            (2, vec![(2, vec![1, 1]), (2, vec![10, 10]), (2, vec![100, 100])]),
            (3, vec![(3, vec![1, 1]), (3, vec![10, 10]), (3, vec![100, 100]), (3, vec![1000, 1000])]),
            (4, vec![(4, vec![1, 1]), (4, vec![10, 10]), (4, vec![100, 100]), (4, vec![666, 666]), (4, vec![1000, 1000])]),
            (5, vec![(5, vec![1, 1]), (5, vec![10, 10]), (5, vec![100, 100]), (5, vec![777, 777]), (5, vec![1000, 1000])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    /*
    Data set: {
    @0
    Q(1,10)
    Q(3,10)
    Q(4,10)

    @1
    P(1)
    P(3)

    @2
    P(1)
    P(2)
    P(3)
    Q(2,100)

    @3
    P(1)
    P(2)
    Q(5,5)

    @4
    P(1)
    P(2)
    Q(6,6)

    @5
    P(1)
    Q(7,7)
    }*/


    #[test]
    fn reorder_since() {
        /*
        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[0, *] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (2,100) (3,10)
        @3 (time point 3): (1,10) (2,100) (5,5)
        @4 (time point 4): (1,10) (2,100) (6,6)
        @5 (time point 5): (1,10) (7,7)

        P(a) SINCE[1, *] Q(a,b)

        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10) (2,100)
        @4 (time point 4): (1,10) (2,100)
        @5 (time point 5): (1,10)


        P(a) SINCE[2, 3] Q(a,b)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10)
        @4 (time point 4): (2,100)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![3])],
            vec![StreamData::D(2, vec![1]), StreamData::D(2, vec![2]), StreamData::D(2, vec![3])],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 10]), StreamData::D(0, vec![3, 10]), StreamData::D(0, vec![4, 10])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5,5])],
            vec![StreamData::D(4, vec![6,6])],
            vec![StreamData::D(5, vec![7,7])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])]),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![2, 100]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10]), (3, vec![2, 100]), (3, vec![5, 5])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100]), (4, vec![6, 6])]),
            (5, vec![(5, vec![1, 10]), (5, vec![7, 7])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10]), (3, vec![2, 100])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100])]),
            (5, vec![(5, vec![1, 10])]),
        ];


        let time_interval = TimeInterval::new(TS::new(1), TS::INFINITY);
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        let expected = vec![
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![2, 100])]),
        ];


        let time_interval = TimeInterval::new(TS::new(2), TS::new(3));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn reorder_since_1() {
        /*
        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[1, 2] Q(a,b)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (2,100)
        @4 (time point 4): (2,100)


        P(a) SINCE[2, 4] Q(a,b)
        @2 (time point 2): (1,10) (3,10)
        @3 (time point 3): (1,10)
        @4 (time point 4): (1,10) (2,100)

        P(a) SINCE[6, 7] Q(a,b)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![3])],
            vec![StreamData::D(2, vec![1]), StreamData::D(2, vec![2]), StreamData::D(2, vec![3])],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 10]), StreamData::D(0, vec![3, 10]), StreamData::D(0, vec![4, 10])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5,5])],
            vec![StreamData::D(4, vec![6,6])],
            vec![StreamData::D(5, vec![7,7])],
        ];


        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(1), TS::new(2));

        // P(a) SINCE[1, 2] Q(a,b)
        let expected = vec![
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![2, 100])]),
            (4, vec![(4, vec![2, 100])]),
        ];

        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());
        }

        // P(a) SINCE[2, 4] Q(a,b)
        let expected = vec![
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100])]),
        ];

        let time_interval = TimeInterval::new(TS::new(2), TS::new(4));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());
        }

        // P(a) SINCE[6, 7] Q(a,b)
        let expected = vec![];

        let time_interval = TimeInterval::new(TS::new(6), TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());
        }
    }

    #[test]
    fn reorder_since_2() {
        /*
        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) SINCE[0, 1] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @1 (time point 1): (1,10) (3,10)
        @2 (time point 2): (2,100)
        @3 (time point 3): (2,100) (5,5)
        @4 (time point 4): (6,6)
        @5 (time point 5): (7,7)


        P(a) SINCE[4, 4] Q(a,b)
        @4 (time point 4): (1,10)


        P(a) SINCE[0, 0] Q(a,b)
        @0 (time point 0): (1,10) (3,10) (4,10)
        @2 (time point 2): (2,100)
        @3 (time point 3): (5,5)
        @4 (time point 4): (6,6)
        @5 (time point 5): (7,7)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![3])],
            vec![StreamData::D(2, vec![1]), StreamData::D(2, vec![2]), StreamData::D(2, vec![3])],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 10]), StreamData::D(0, vec![3, 10]), StreamData::D(0, vec![4, 10])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::D(3, vec![5,5])],
            vec![StreamData::D(4, vec![6,6])],
            vec![StreamData::D(5, vec![7,7])],
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        // P(a) SINCE[0, 1] Q(a,b)
        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])]),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![2, 100]), (3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(1));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

        // P(a) SINCE[4, 4] Q(a,b)
        let expected = vec![
            (4, vec![(4, vec![1, 10])]),
        ];

        let time_interval = TimeInterval::new(TS::new(4), TS::new(4));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
        // P(a) SINCE[0, 0] Q(a,b)
        let expected = vec![
            (0, vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])]),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn reorder_since_3() {
        /*
        @0
        P(1)
        P(2)
        @1
        P(1)
        @2
        Q(1,2)
        @3
        P(1)
        @4
        P(1)
        @5
        P(1)
        @6
        P(1)
        Q(2,2)
        @7
        P(1)
        P(2)

        P(a) SINCE[0, 3] Q(a,b)

        @2 (time point 2): (1,2)
        @3 (time point 3): (1,2)
        @4 (time point 4): (1,2)
        @5 (time point 5): (1,2)
        @6 (time point 6): (2,2)
        @7 (time point 7): (2,2)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1]), StreamData::D(0, vec![2])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
            vec![StreamData::D(6, vec![1])],
            vec![StreamData::D(7, vec![1]), StreamData::D(7, vec![2])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1, 2])],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
            vec![StreamData::D(6, vec![2, 2])],
            vec![StreamData::M(7, true)],
        ];

        let times = vec![(0), (1), (2), (3), (4), (5), (6), (7)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        // P(a) SINCE[0, 3] Q(a,b)
        let expected = vec![
            (2, vec![(2, vec![1, 2])]),
            (3, vec![(3, vec![1, 2])]),
            (4, vec![(4, vec![1, 2])]),
            (5, vec![(5, vec![1, 2])]),
            (6, vec![(6, vec![2, 2])]),
            (7, vec![(7, vec![2, 2])]),
        ];

        let time_interval = TimeInterval::new(TS::new(0), TS::new(3));

        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }

    }

    #[test]
    fn reorder_since_4() {
        /*
        @0
        P(1)
        P(2)

        @1
        Q(1,10)

        @2
        P(1)
        Q(2, 10)

        @3
        P(2)


        P(a) SINCE[0, *] Q(a,b)
        @1 (time point 1): (1,10)
        @2 (time point 2): (1,10) (2,10)
        @3 (time point 3): (2,10)
         */

        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1]), StreamData::D(0, vec![2])],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![2])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1, 10])],
            vec![StreamData::D(2, vec![2, 10])],
        ];

        let times = vec![(0), (1), (2), (3)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let expected = vec![
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![2, 10])]),
            (3, vec![(3, vec![2, 10])]),
        ];

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn since_test_1() {
        /*
        @0 (time point 0): (1,1) (1,100) (2,100) (3,100)
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
        @4 (time point 4): (1,1) (1,100)
        @5 (time point 5): (1,1) (1,100)
         */

        let expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![1, 100]), (0, vec![2, 100]), (0, vec![3, 100])]),
            (1, vec![(1, vec![1, 1]), (1, vec![1, 100]), (1, vec![2, 100])]),
            (2, vec![(2, vec![1, 1]), (2, vec![1, 100])]),
            (3, vec![(3, vec![1, 1]), (3, vec![1, 100])]),
            (4, vec![(4, vec![1, 1]), (4, vec![1, 100])]),
            (5, vec![(5, vec![1, 1]), (5, vec![1, 100])]),
        ];

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![2])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![1, 100]), StreamData::D(0, vec![2, 100]), StreamData::D(0, vec![3, 100])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn since_test_2() {
        /*
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
         */

        let expected = vec![
            (1, vec![(1, vec![1, 1]), (1, vec![1, 100]), (1, vec![2, 100])]),
            (2, vec![(2, vec![1, 1]), (2, vec![1, 100])]),
            (3, vec![(3, vec![1, 1]), (3, vec![1, 100])]),
        ];

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![2])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1]), StreamData::D(0, vec![1, 100]), StreamData::D(0, vec![2, 100]), StreamData::D(0, vec![3, 100])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(TS::new(1), TS::new(3));
        for x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }
// since tests -------------------------------------------------------------------------------------

    #[test]
    fn process_alpha_test() {
        // alphas before beta

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::INFINITY);

        let mut res_1_1 = Vec::new();
        let mut res_1_3 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];
        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(1, time_table.len());
        assert_eq!(1, *time_table.entry(1).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));

        // index test
        assert_eq!(1, index.len());
        assert!(index.contains_key(&*rec_a_1));
        let rec_hash_test = vec![Arg::Int(1)];
        assert!(index.contains_key(&*rec_hash_test));

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(2, time_table.len());
        assert_eq!(2, *time_table.entry(2).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));

        // index test
        assert_eq!(1, index.len());
        assert!(index.contains_key(&*rec_a_1));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(3, time_table.len());
        assert_eq!(3, *time_table.entry(3).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));

        let res = process_alpha(5, 5, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        assert_eq!(4, time_table.len());
        assert_eq!(5, *time_table.entry(5).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3), Literal(5)], ds.copy_satisfactions()));

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 0, &mut time_table, vec![Arg::Int(1), Arg::Int(3)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_3.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let alpha_to_beta = index.entry(rec_a_1.clone()).or_default();
        assert!(record_eq(alpha_to_beta[0].clone(), vec![Arg::Int(1), Arg::Int(1)]));
        assert!(record_eq(alpha_to_beta[1].clone(), vec![Arg::Int(1), Arg::Int(3)]));

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        res_1_1.push(res[0].clone());
        res_1_1.push(res[1].clone());
        res_1_3.push(res[2].clone());
        res_1_3.push(res[3].clone());
        // no beta -> no output
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        assert_eq!(6, time_table.len());
        assert_eq!(4, *time_table.entry(4).or_default());

        assert_eq!(1, alphas.len());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 5)], ds.copy_satisfactions()));

        let expected_1_1 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(1)]), (1, 1, vec![Arg::Int(1), Arg::Int(1)]), (2, 2, vec![Arg::Int(1), Arg::Int(1)]), (3, 3, vec![Arg::Int(1), Arg::Int(1)]),
                                (4, 4, vec![Arg::Int(1), Arg::Int(1)]), (5, 5, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_3 = vec![(0, 0, vec![Arg::Int(1), Arg::Int(3)]), (1, 1, vec![Arg::Int(1), Arg::Int(3)]), (2, 2, vec![Arg::Int(1), Arg::Int(3)]), (3, 3, vec![Arg::Int(1), Arg::Int(3)]),
                                (4, 4, vec![Arg::Int(1), Arg::Int(3)]), (5, 5, vec![Arg::Int(1), Arg::Int(3)])];
        assert_eq!(expected_1_3, res_1_3);
    }

    #[test]
    fn process_alpha_test_tp_neq_ts() {
        // alphas before beta

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::INFINITY);

        let mut res_1_1 = Vec::new();
        let mut res_1_3 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];
        let res = process_alpha(1, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));

        let res = process_alpha(2, 6, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));


        let res = process_alpha(3, 8, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));

        let res = process_alpha(5, 12, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        // no beta -> no output
        assert!(res.is_empty());

        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3), Literal(5)], ds.copy_satisfactions()));

        let res = process_beta(0, 4, &mut time_table, vec![Arg::Int(1), Arg::Int(1)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_1.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());

        let res = process_beta(0, 4, &mut time_table, vec![Arg::Int(1), Arg::Int(3)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        for r in res.clone() {res_1_3.push(r)}
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let alpha_to_beta = index.entry(rec_a_1.clone()).or_default();
        assert!(record_eq(alpha_to_beta[0].clone(), vec![Arg::Int(1), Arg::Int(1)]));
        assert!(record_eq(alpha_to_beta[1].clone(), vec![Arg::Int(1), Arg::Int(3)]));

        let res = process_alpha(4, 10, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,true);
        res_1_1.push(res[0].clone());
        res_1_1.push(res[1].clone());
        res_1_3.push(res[2].clone());
        res_1_3.push(res[3].clone());
        // no beta -> no output
        assert_eq!(4, res.len());
        print_output_result(res.clone());


        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 5)], ds.copy_satisfactions()));

        let expected_1_1 = vec![(0, 4, vec![Arg::Int(1), Arg::Int(1)]), (1, 4, vec![Arg::Int(1), Arg::Int(1)]), (2, 6, vec![Arg::Int(1), Arg::Int(1)]), (3, 8, vec![Arg::Int(1), Arg::Int(1)]),
                                (4, 10, vec![Arg::Int(1), Arg::Int(1)]), (5, 12, vec![Arg::Int(1), Arg::Int(1)])];
        assert_eq!(expected_1_1, res_1_1);

        let expected_1_3 = vec![(0, 4, vec![Arg::Int(1), Arg::Int(3)]), (1, 4, vec![Arg::Int(1), Arg::Int(3)]), (2, 6, vec![Arg::Int(1), Arg::Int(3)]), (3, 8, vec![Arg::Int(1), Arg::Int(3)]),
                                (4, 10, vec![Arg::Int(1), Arg::Int(3)]), (5, 12, vec![Arg::Int(1), Arg::Int(3)])];
        assert_eq!(expected_1_3, res_1_3);
    }

    #[test]
    fn process_alpha_test_until() {
        // alphas before beta

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(0), TS::FINITE(4));

        let mut res_1_10 = Vec::new();
        let mut res_1_20 = Vec::new();

        // alpha keys 1 2
        // beta keys 1 1,  2 2,   3 3
        let rec_a_1 = vec![Arg::Int(1)];
        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));


        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 2)], ds.copy_satisfactions()));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(1, 3)], ds.copy_satisfactions()));


        let res = process_alpha(0, 0, &mut time_table, rec_a_1.clone(),
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 3)], ds.copy_satisfactions()));


        let res = process_beta(3, 3, &mut time_table, vec![Arg::Int(1), Arg::Int(20)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_20.push(r)}


        let res = process_beta(5, 5, &mut time_table, vec![Arg::Int(1), Arg::Int(10)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(),
                                &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}


        let expected_1_10 = vec![
                                 (5, 5, vec![Arg::Int(1), Arg::Int(10)]),
                                 (1, 1, vec![Arg::Int(1), Arg::Int(10)]),
                                 (2, 2, vec![Arg::Int(1), Arg::Int(10)]),
                                 (3, 3, vec![Arg::Int(1), Arg::Int(10)]),
                                 (4, 4, vec![Arg::Int(1), Arg::Int(10)]),
                                 ];
        assert_eq!(expected_1_10, res_1_10);

        let expected_1_20 = vec![
                                 (3, 3, vec![Arg::Int(1), Arg::Int(20)]),
                                 (0, 0, vec![Arg::Int(1), Arg::Int(20)]),
                                 (1, 1, vec![Arg::Int(1), Arg::Int(20)]),
                                 (2, 2, vec![Arg::Int(1), Arg::Int(20)])];
        assert_eq!(expected_1_20, res_1_20);
    }


    #[test]
    fn process_alpha_test_until_1() {
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(3), TS::FINITE(8));

        let mut res_1_10 = Vec::new();
        let mut res_1_20 = Vec::new();

        let rec_a_1 = vec![Arg::Int(1)];

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(2)], ds.copy_satisfactions()));

        let res = process_alpha(0, 0, &mut time_table, rec_a_1.clone(),
                                &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(0), Literal(2)], ds.copy_satisfactions()));

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(),
                                &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(0), Literal(2), Literal(4)], ds.copy_satisfactions()));

        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0,2), Literal(4)], ds.copy_satisfactions()));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 4)], ds.copy_satisfactions()));

        let res = process_beta(3, 3, &mut time_table, vec![Arg::Int(1), Arg::Int(20)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_20.push(r)}


        let res = process_beta(5, 5, &mut time_table, vec![Arg::Int(1), Arg::Int(10)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}


        let expected_1_10 = vec![
            (0, 0, vec![Arg::Int(1), Arg::Int(10)]),
            (1, 1, vec![Arg::Int(1), Arg::Int(10)]),
            (2, 2, vec![Arg::Int(1), Arg::Int(10)]),
        ];
        assert_eq!(expected_1_10, res_1_10);

        let expected_1_20 = vec![
            (0, 0, vec![Arg::Int(1), Arg::Int(20)]),
        ];
        assert_eq!(expected_1_20, res_1_20);
    }

    #[test]
    fn process_alpha_test_until_2() {
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(3), TS::FINITE(8));

        let mut res_1_10 = Vec::new();

        let rec_a_1 = vec![Arg::Int(1)];

        let res = process_beta(3, 3, &mut time_table, vec![Arg::Int(1), Arg::Int(20)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}

        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        print_vec(ds.copy_satisfactions());
        assert!(interval_vec_eq(vec![Literal(1)], ds.copy_satisfactions()));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        assert!(res.is_empty());
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1), Literal(3)], ds.copy_satisfactions()));

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(),
                                &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(1), Interval(3, 4)], ds.copy_satisfactions()));

        let res = process_alpha(0, 0, &mut time_table, rec_a_1.clone(),
                                &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 1), Interval(3, 4)], ds.copy_satisfactions()));

        let res = process_beta(5, 5, &mut time_table, vec![Arg::Int(1), Arg::Int(10)], vec![0],
                               &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 4)], ds.copy_satisfactions()));

        let expected_1_10 = vec![
            (0, 0, vec![Arg::Int(1), Arg::Int(20)]),
            (0, 0, vec![Arg::Int(1), Arg::Int(10)]),
            (1, 1, vec![Arg::Int(1), Arg::Int(10)]),
            (2, 2, vec![Arg::Int(1), Arg::Int(10)]),
        ];
        assert_eq!(expected_1_10, res_1_10);
    }

    #[test]
    fn process_alpha_test_until_3() {
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Vec<Arg>, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Arg>, NaiveSatisfactionDs> = HashMap::new();
        // alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Vec<Arg>, Vec<Vec<Arg>>> = HashMap::new();
        // tp -> ts mapping
        let mut time_table : HashMap<usize, usize> = HashMap::new();

        let time_interval = TimeInterval::new(TS::FINITE(3), TS::FINITE(8));

        let mut res_1_10 = Vec::new();

        let rec_a_1 = vec![Arg::Int(1)];

        let res = process_alpha(0, 0, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(0)], ds.copy_satisfactions()));

        let res = process_alpha(4, 4, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Literal(0), Literal(4)], ds.copy_satisfactions()));

        let res = process_beta(3, 3, &mut time_table, vec![Arg::Int(1), Arg::Int(20)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}

        let res = process_alpha(1, 1, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        print_vec(ds.copy_satisfactions());
        assert!(interval_vec_eq(vec![Interval(0, 1), Literal(4)], ds.copy_satisfactions()));

        let res = process_beta(5, 5, &mut time_table, vec![Arg::Int(1), Arg::Int(10)], vec![0], &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}

        let res = process_alpha(2, 2, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0,false);
        for r in res.clone() {res_1_10.push(r)}
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 2), Literal(4)], ds.copy_satisfactions()));

        let res = process_alpha(3, 3, &mut time_table, rec_a_1.clone(), &mut alphas, &mut betas, &mut index, time_interval, &mut 0, false);
        for r in res.clone() {res_1_10.push(r)}
        // no beta -> no output
        let ds = alphas.entry(rec_a_1.clone()).or_default();
        assert!(interval_vec_eq(vec![Interval(0, 4)], ds.copy_satisfactions()));

        let expected_1_10 = vec![
            (0, 0, vec![Arg::Int(1), Arg::Int(20)]),
            (0, 0, vec![Arg::Int(1), Arg::Int(10)]),
            (1, 1, vec![Arg::Int(1), Arg::Int(10)]),
            (2, 2, vec![Arg::Int(1), Arg::Int(10)]),
        ];
        assert_eq!(expected_1_10, res_1_10);
    }

    #[test]
    fn test_until_1() {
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

        @4
        P(1)

        @5
        Q(1,10)
        }

        alpha: P(x:int)
        beta:  Q(x:int, y:int)

        P(a) UNTIL[3, 10] Q(a,b)

        @0 (time point 0): (1,10)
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
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![1, 10])],
        ];

        let expected = vec![
            (0, vec![(0, vec![1, 10])]),
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10])]),
        ];


        let times = vec![(0), (1), (2), (3), (4), (5), (6)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        //let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        let time_interval = TimeInterval::new(TS::new(3), TS::new(10));

        for i in 0..NUMBER_OF_ROUNDS{
            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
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


        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        //let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        let time_interval = TimeInterval::new(TS::new(3), TS::new(8));

        for i in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());

            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }

    #[test]
    fn test_until_3() {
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

        P(a) UNTIL[0, 4] Q(a,b)

        @0 (time point 0): (1,20)
        @1 (time point 1): (1,10) (1,20)
        @2 (time point 2): (1,10) (1,20)
        @3 (time point 3): (1,10) (1,20)
        @4 (time point 4): (1,10)
        @5 (time point 5): (1,10)
         */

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
            vec![StreamData::D(5, vec![1, 10])],
        ];


        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        //let time_interval = TimeInterval::new(TS::new(0), TS::new(0));
        let time_interval = TimeInterval::new(TS::new(0), TS::new(4));

        for i in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_shuffle, time_interval.clone());
            test_temporal_reordered(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                                    rhs_attrs.clone(), times.clone(), expected.clone(), new_order_reverse, time_interval.clone());
        }
    }


    #[test]
    fn compute_satisfactions_since_test_1() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 16)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];

        let mut ds = NaiveSatisfactionDs::empty(true);

        let mut res = compute_beta_satisfaction(beta_rec.clone(), tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 0);
        let mut exc_res = vec![(0, 2, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 1,2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 4);
        let mut exc_res = vec![(1, 1, vec![Arg::Int(1), Arg::Int(2)]), (2, 2, vec![Arg::Int(1), Arg::Int(2)]), (3, 3, vec![Arg::Int(1), Arg::Int(2)]), (4, 4, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 6);
        let mut exc_res = vec![(5, 5, vec![Arg::Int(1), Arg::Int(2)]), (6, 6, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(0), TS::INFINITY), 7);
        let mut exc_res = vec![(7, 7, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn compute_satisfactions_since_test_2() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 16)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];
        let mut ds = NaiveSatisfactionDs::empty(true);

        let mut res = compute_beta_satisfaction(beta_rec.clone(), tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 0);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 1,2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![(1, 4, vec![Arg::Int(1), Arg::Int(2)])];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 6);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 7);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn compute_satisfactions_since_test_ts_equal() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 2), (2, 6), (3, 8), (4, 10), (5, 12), (6, 14), (7, 14)]);
        let beta_rec = vec![Arg::Int(1), Arg::Int(2)];
        let mut ds = NaiveSatisfactionDs::empty(true);
        ds.insert(1);
        ds.insert(2);
        ds.insert(3);
        ds.insert(4);

        // print satisfactions for tp 2,3,4
        let mut res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res.clone()));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(6);

        // inserting 6 and outputting returns empty set
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 4);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));

        ds.insert(5);
        // print satisfactions for tp 5, 6
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 6);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }

        ds.insert(7);
        // output single satisfaction tp 7
        let res = compute_alpha_satisfactions(beta_rec.clone(), &mut ds, tp_to_ts.clone(), TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), 7);
        let mut exc_res = vec![];
        assert!(ts_vec_eq(res.clone(), exc_res));
        for (tp_res, ts_res, tuple_res) in res {
            println!("Result TP {}\n  TS {}: {} {}", tp_res, ts_res, tuple_res[0], tuple_res[1])
        }
    }

    #[test]
    fn mem_since_test() {
        // tp == ts
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        // 2 [0,1]; 0 + 0 <= 1 left holds; 1 <= 0 + 1 right holds
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));
        // 2 [0,1] -> [1, 2]; 0 + 0 <= 2 left holds; 2 <= 0 + 1 is violated
        assert!(!mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));

        // 4 [1,2]; 0 + 1 <= 4 left holds;  4 <= 0 + 2 right holds
        assert!(!mem_since(0, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        // 4 [1,2]; 4 + 1 <= 4 doesn't left bound; 4 <= 4 + 2 right holds
        assert!(!mem_since(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        // 4 [1,2]; 3 + 1 <= 4 doesn't left bound; 4 <= 3 + 2 right holds
        assert!(mem_since(3, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));

        // 4 [0,3]; 2 + 0 <= 4 left holds; 4 <= 2 + 3 right holds
        assert!(mem_since(2, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        // 4 [0,3]; 1 + 0 <= 4 left holds; 4 <= 1 + 3 right holds
        assert!(mem_since(1, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_inf_at_0() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(mem_since(0, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(0, 0, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 1, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(0, 2, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 3, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(5), TS::INFINITY), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_inf_at_x() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(!mem_since(1, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(1, 0, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(1, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(2, 0, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 1, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 3, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(2, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(2, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 4, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(2, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(3, 3, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(!mem_since(3, 4, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(3, 5, TimeInterval::new(TS::FINITE(4), TS::INFINITY), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_test_eq_ts() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));


        assert!(!mem_since(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(0, 5, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(mem_since(0, 4, TimeInterval::new(TS::FINITE(2), TS::INFINITY), tp_to_ts.clone()));
        assert!(mem_since(1, 4, TimeInterval::new(TS::FINITE(3), TS::INFINITY), tp_to_ts.clone()));


        assert!(mem_since(0, 1, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_since(0, 2, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_since(0, 3, TimeInterval::new(TS::FINITE(2), TS::FINITE(3)), tp_to_ts.clone()));


        assert!(mem_since(1, 3, TimeInterval::new(TS::FINITE(3), TS::FINITE(4)), tp_to_ts.clone()));
        assert!(!mem_since(1, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(4)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_since_until() {
        // tp == ts
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(1)), tp_to_ts.clone()));

        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));
        assert!(!mem_until(4, 1, TimeInterval::new(TS::FINITE(1), TS::FINITE(2)), tp_to_ts.clone()));


        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(4, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_until(4, 0, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_until_test_eq_ts() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(0), TS::FINITE(8)), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(1), TS::FINITE(8)), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(2), TS::FINITE(8)), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 3, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(3), TS::FINITE(8)), tp_to_ts.clone()));
    }

    #[test]
    fn mem_until_test_eq_ts_2() {
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));
        assert!(!mem_until(5, 3, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));
        assert!(!mem_until(5, 0, TimeInterval::new(TS::FINITE(4), TS::FINITE(6)), tp_to_ts.clone()));

        assert!(!mem_until(5, 5, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 3, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 2, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(!mem_until(5, 1, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));
        assert!(mem_until(5, 0, TimeInterval::new(TS::FINITE(8), TS::FINITE(8)), tp_to_ts.clone()));

        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_until(5, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_until(5, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));
        assert!(!mem_until(5, 0, TimeInterval::new(TS::FINITE(0), TS::FINITE(3)), tp_to_ts.clone()));

        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
        assert!(mem_until(5, 3, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
        assert!(mem_until(5, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
        assert!(mem_until(5, 1, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
        assert!(!mem_until(5, 0, TimeInterval::new(TS::FINITE(0), TS::FINITE(7)), tp_to_ts.clone()));
    }

    #[test]
    fn get_common_variables_test() {
        let vs1 = vec!["a".into(), "b".into(), "c".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into(), "b".into(), "c".into()], vec![3, 1, 0]);

        assert_eq!(expected, actual);

        let vs1 = vec!["a".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into()], vec![3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_values_test() {
        let vs1 = vec!["a".into(), "b".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())], split_key_res);

        let vs1 = vec!["w".into(), "c".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("w".parse().unwrap()), Arg::Str("c".parse().unwrap())], split_key_res);
    }

    #[test]
    fn index_data_structure_test() {
        let alpha_1_keys = vec!["a".into(), "b".into(), "c".into()];
        let alpha_2_keys = vec!["t".into(), "d".into()];
        let alpha1 = vec![Arg::Int(1), Arg::Str("b".into()), Arg::Int(2)];
        let alpha2 = vec![Arg::Str("test1".into()), Arg::Str("test".into())];

        let beta_1_keys = vec!["b".into(), "c".into(), "w".into(), "t".into(), "a".into()];
        let beta_2_keys = vec!["d".into(), "t".into()];
        let beta1 = vec![Arg::Str("b".into()), Arg::Int(2), Arg::Str("w".into()), Arg::Str("t".into()), Arg::Int(1)];
        let beta2 = vec![Arg::Str("test".into()), Arg::Str("test1".into())];

        let (common_1, order_1) = get_common_variables(alpha_1_keys.clone(), beta_1_keys.clone());
        let (common_2, order_2) = get_common_variables(alpha_2_keys.clone(), beta_2_keys.clone());

        // check that beta and alpha hash to the same entry
        let mut index1: HashMap<Vec<Arg>, i32> = HashMap::new();
        // case 1 alpha then beta
        index1.insert(alpha1.clone(), 10);
        let key1 = split_keys_values(beta1, order_1);
        assert!(index1.contains_key(&*key1));
        assert_eq!(*index1.entry(key1.clone()).or_default(), 10);


        // check that beta and alpha hash to the same entry
        let mut index2: HashMap<Vec<Arg>, i32> = HashMap::new();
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

        let expected =
            (vec!["x".into(), "s".into(), "y".into(), "z".into(), "w".into()],
             vec![0, 2],
             vec![1, 3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn find_common_vars_empty() {
        let vs1 = vec![];
        let vs2 = vec!["z".into(), "x".into(), "w".into(), "s".into()];

        let actual = find_common_bound_variables(vs1, vs2);

        let expected =
            (vec![],
             vec![],
             vec![]);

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
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])]
        ];

        let data_rhs = vec![
            vec![(0, vec![0, 10]), (0, vec![1, 100]), (0, vec![4, 10]), (0, vec![2, 10])],
            vec![(1, vec![1, 11]), (1, vec![7, 11]), (1, vec![5, 11])],
            vec![(2, vec![0, 12]), (2, vec![7, 12]), (2, vec![4, 12])]
        ];

        let expected = vec![
            (0, vec![(0, vec![0, 10]), (0, vec![1, 100]), (0, vec![2, 10])]),
            (1, vec![(1, vec![5, 11])]),
            (2, vec![(2, vec![7, 12])])];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];

        test_join(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn union_test() {
        let data_lhs = vec![
            vec![(0, vec![0, 20]), (0, vec![1, 20]), (0, vec![2, 20])],
            vec![(1, vec![3, 20]), (1, vec![4, 20]), (1, vec![5, 20])],
            vec![(2, vec![6, 20]), (2, vec![7, 20]), (2, vec![8, 20])]
        ];

        let data_rhs = vec![
            vec![(0,vec![10, 0]), (0,vec![10, 4]), (0,vec![10, 2])],
            vec![(1,vec![11, 1]), (1,vec![11, 7]), (1,vec![11, 5])],
            vec![(2, vec![12, 0]), (2, vec![12, 7]), (2, vec![12, 4])]
        ];

        let expected = vec![
            (0, vec![(0, vec![0, 10]), (0, vec![0, 20]), (0, vec![1, 20]), (0, vec![2, 10]), (0, vec![2, 20]), (0, vec![4, 10])]),
            (1, vec![(1, vec![1, 11]), (1, vec![3, 20]), (1, vec![4, 20]), (1, vec![5, 11]), (1, vec![5, 20]), (1, vec![7, 11])]),
            (2, vec![(2, vec![0, 12]), (2, vec![4, 12]), (2, vec![6, 20]), (2, vec![7, 12]), (2, vec![7, 20]), (2, vec![8, 20])])
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into(), "y".into()];
        let rhs_attrs = vec!["y".into(), "x".into()];

        test_join(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn anti_join_test() {
        let data_lhs = vec![
            vec![(0, vec![0]), (0, vec![1]), (0, vec![2])],
            vec![(1, vec![3]), (1, vec![4]), (1, vec![5])],
            vec![(2, vec![6]), (2, vec![7]), (2, vec![8])]
        ];
        let data_rhs = vec![
            vec![(0, vec![0]), (0, vec![3]), (0, vec![6])],
            vec![(1, vec![1]), (1, vec![4]), (1, vec![7])],
            vec![(2, vec![2]), (2, vec![5]), (2, vec![8])]
        ];

        let times = vec![(1), (2), (3)];

        let lhs_attrs = vec!["x".into(), "y".into()];
        let rhs_attrs = vec!["x".into(), "y".into()];

        let mut expected = vec![
            (0, vec![(0, vec![1]), (0, vec![2])]),
            (1, vec![(1, vec![3]), (1, vec![5])]),
            (2, vec![(2, vec![6]), (2, vec![7])])
        ];

        test_join(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                  rhs_attrs.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn get_wanted_indices_test() {
        let column_attrs = vec!["a".into(), "b".into(), "c".into()];
        let unwanted_column_attrs = vec!["c".into()];

        let(indices, new_attrs)
            = get_wanted_indices(&column_attrs, &unwanted_column_attrs);

        let expected_indices = vec![0, 1];

        assert_eq!(vec!["a".to_string(), "b".to_string()], new_attrs);
        assert_eq!(expected_indices, indices);
    }

    #[test]
    fn projection_test() {
        let data = vec![
            vec![(0, vec![0, 100]), (0, vec![1, 101]), (0, vec![2, 102])],
            vec![(1, vec![3, 113]), (1, vec![4, 114]), (1, vec![5, 115])],
            vec![(2, vec![6, 126]), (2, vec![7, 127]), (2, vec![8, 128])]
        ];

        let times = vec![(1, 1), (2, 2), (3, 3)];

        let attrs = vec!["x".into(), "y".into()];

        let mut unwanted_attrs = vec!["y".into()];

        let mut expected = vec![
            (0, vec![(0, vec![0]), (0, vec![1]), (0, vec![2])]),
            (1, vec![(1, vec![3]), (1, vec![4]), (1, vec![5])]),
            (2, vec![(2, vec![6]), (2, vec![7]), (2, vec![8])])
        ];

        test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                        times.clone(), expected.clone());

        unwanted_attrs = vec!["x".into()];

        /*expected = vec![(0, vec![vec![100], vec![101], vec![102]]),
                        (1, vec![vec![113], vec![114], vec![115]]),
                        (2, vec![vec![126], vec![127], vec![128]])];*/

        expected = vec![
            (0, vec![(0, vec![100]), (0, vec![101]), (0, vec![102])]),
            (1, vec![(1, vec![113]), (1, vec![114]), (1, vec![115])]),
            (2, vec![(2, vec![126]), (2, vec![127]), (2, vec![128])])
        ];

        test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                        times.clone(), expected.clone());
    }

    #[test]
    fn property_test_since() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let mut data_expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),

        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
          vec![0,1,2,3,4,5],
          vec![1,0,2,3,4,5],
          vec![1,2,0,3,4,5],
          vec![1,2,3,0,4,5],
          vec![1,2,3,4,0,5],
          vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    #[test]
    fn property_test_since_1() {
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
            vec![StreamData::D(3, vec![1, 2])],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let mut data_expected = vec![
            (3, vec![(3, vec![1, 2])]),
            (4, vec![(4, vec![1, 2])]),
            (5, vec![(5, vec![1, 2])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        // zero and three all permutations
        let permutations_rhs = vec![
            vec![0,1,2,3,4,5],
            vec![1,0,2,3,4,5],
            vec![1,2,0,3,4,5],
            vec![1,2,3,0,4,5],
            vec![1,2,3,4,0,5],
            vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
            }
        }

        println!("number of iterations: {}", c.clone());
    }


    #[test]
    fn property_test_since_2() {
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        let data_rhs = vec![
            vec![StreamData::D(0, vec![1, 1])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![1, 2])],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let mut data_expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1]), (3, vec![1, 2])]),
            (4, vec![(4, vec![1, 1]), (4, vec![1, 2])]),
            (5, vec![(5, vec![1, 1]), (5, vec![1, 2])]),

        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let mut c = 0;
        let time_interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        for rhs in &permutations_lhs[0..100] {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
            }
        }

        println!("number of iterations: {}", c.clone());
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

        let mut data_expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0,1,2,3,4,5],
            vec![1,0,2,3,4,5],
            vec![1,2,0,3,4,5],
            vec![1,2,3,0,4,5],
            vec![1,2,3,4,0,5],
            vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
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
            vec![StreamData::D(5, vec![1, 1])],
        ];

        let mut data_expected = vec![
            (0, vec![(0, vec![1, 1]), (0, vec![1, 2])]),
            (1, vec![(1, vec![1, 1]), (1, vec![1, 2])]),
            (2, vec![(2, vec![1, 1]), (2, vec![1, 2])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),

        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for x in 0..500 {
            for rhs in vec![vec![0,1,2,3,4,5]] {
                for lhs in vec![vec![3,  1,  2,  4,  5,  0]] {
                    c += 1;
                    test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                        times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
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
            (0, vec![(0, vec![1, 1]), (0, vec![1, 2])]),
            (1, vec![(1, vec![1, 1]), (1, vec![1, 2])]),
            (2, vec![(2, vec![1, 1]), (2, vec![1, 2])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(10));
        for rhs in &permutations_lhs[0..100] {
            for lhs in permutations_lhs.clone() {
                c += 1;

                test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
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
            (0, vec![(2, vec![1, 1])]),
            (1, vec![(4, vec![1, 1])]),
            (2, vec![(6, vec![1, 1])]),
            (3, vec![(8, vec![1, 1])]),
            (4, vec![(10, vec![1, 1])]),
            (5, vec![(12, vec![1, 1])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0,1,2,3,4,5],
            vec![1,0,2,3,4,5],
            vec![1,2,0,3,4,5],
            vec![1,2,3,0,4,5],
            vec![1,2,3,4,0,5],
            vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(12));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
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
            (2, vec![(6, vec![1, 1])]),
            (3, vec![(8, vec![1, 1])]),
            (4, vec![(10, vec![1, 1])]),
            (5, vec![(12, vec![1, 1])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0,1,2,3,4,5],
            vec![1,0,2,3,4,5],
            vec![1,2,0,3,4,5],
            vec![1,2,3,0,4,5],
            vec![1,2,3,4,0,5],
            vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(6));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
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
            (1, vec![(4, vec![1, 1])]),
            (2, vec![(6, vec![1, 1])]),
            (3, vec![(8, vec![1, 1])]),
            (4, vec![(10, vec![1, 1])]),
            (5, vec![(12, vec![1, 1])]),
        ];

        let times = vec![(0), (1), (2), (3), (4), (5)];

        let lhs_attrs : Vec<String> = vec!["x".into()];
        let rhs_attrs : Vec<String> = vec!["x".into(), "y".into()];

        let mut vecs = &[0,1,2,3,4,5];
        let permutations_lhs = permutations(vecs);

        let permutations_rhs = vec![
            vec![0,1,2,3,4,5],
            vec![1,0,2,3,4,5],
            vec![1,2,0,3,4,5],
            vec![1,2,3,0,4,5],
            vec![1,2,3,4,0,5],
            vec![1,2,3,4,5,0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(TS::new(0), TS::new(8));
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_until_property(data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(), rhs_attrs.clone(),
                                    times.clone(), data_expected.clone(), rhs.clone(), lhs.clone(), time_interval.clone());
            }
        }

        println!("number of iterations: {}", c.clone());
    }

    // test functions ------------------------------------------------------------------------------
    fn permutations(v: &[usize]) -> Vec<Vec<usize>> {
        if v.len() == 0 {
            vec![]
        } else if v.len() == 1 {
            vec![v.to_vec()]
        } else {
            permutations(&v[1..])
                .iter()
                .map(|p| {
                    let mut perms = vec![];
                    for i in 0..p.len() + 1 {
                        let mut perm = p.clone();
                        perm.insert(i, v[0]);
                        perms.push(perm);
                    }
                    perms
                })
                .flatten()
                .collect()
        }
    }

    fn test_since_property(data_lhs: Vec<Vec<StreamData>>,
                           data_rhs: Vec<Vec<StreamData>>,
                           lhs_attrs: Vec<String>,
                           rhs_attrs: Vec<String>,
                           times: Vec<usize>,
                           mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                           new_order_lhs: Vec<usize>,
                           new_order_rhs: Vec<usize>,
                           time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, mut cap_lhs), (mut rhs_input, mut cap_rhs), probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<(usize, Record)>();

                    let (attr, output) = lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).1.
                        since(&mut 0,&rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs).1, &lhs_attrs, &rhs_attrs, time_interval).1.exhaust(&mut 0);

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });

            // give a list of pairs tp -> ts
            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_lhs.outer.clone(), org_tp);
                        let tmp_cap = cap_lhs.delayed(&prod);

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };

                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_rhs.outer.clone(), org_tp);
                        let tmp_cap = cap_rhs.delayed(&prod);

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };
                        });
                    }
                }
                worker.step();
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, Record::Data(true, tmp_vec)));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);
        assert_eq!(expected_res, actual_res);
    }

    fn test_until_property(data_lhs: Vec<Vec<StreamData>>,
                           data_rhs: Vec<Vec<StreamData>>,
                           lhs_attrs: Vec<String>,
                           rhs_attrs: Vec<String>,
                           times: Vec<usize>,
                           mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                           new_order_lhs: Vec<usize>,
                           new_order_rhs: Vec<usize>,
                           time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, mut cap_lhs), (mut rhs_input, mut cap_rhs), probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<(usize, Record)>();

                    let (attr, output) = lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).1.
                        until(&mut 0,&rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs).1, &lhs_attrs, &rhs_attrs, time_interval).1.exhaust(&mut 0);

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });

            // give a list of pairs tp -> ts
            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_lhs.outer.clone(), org_tp);
                        let tmp_cap = cap_lhs.delayed(&prod);

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };

                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_rhs.outer.clone(), org_tp);
                        let tmp_cap = cap_rhs.delayed(&prod);

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };
                        });
                    }
                }
                worker.step();
            }

            let prod = Product::new(cap_lhs.outer.clone(), max_length);
            let tmp_cap = cap_lhs.delayed(&prod);
            lhs_input.session(tmp_cap).give((max_length, Record::MetaData(false)));

            let prod = Product::new(cap_rhs.outer.clone(), max_length);
            let tmp_cap1 = cap_rhs.delayed(&prod);
            rhs_input.session(tmp_cap1).give((max_length, Record::MetaData(false)));
            worker.step();
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, Record::Data(true, tmp_vec)));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);
        assert_eq!(expected_res, actual_res);
    }



    fn test_projection(data: Vec<Vec<(usize, Vec<i32>)>>,
                       attrs: Vec<String>,
                       unwanted_attrs: Vec<String>,
                       times: Vec<(usize, usize)>,
                       mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) =
                worker.dataflow::<usize,_,_>(|scope| {
                    let (input, stream) = scope.new_input::<(usize, Record)>();

                    let (attrs, output) = stream.projection(&mut 0, &attrs, &unwanted_attrs);

                    let probe = output.probe();
                    output.capture_into(send);

                    (input, probe)
                });

            for round in 0usize..data.len() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|tuple| {
                        let (ts, tup) = tuple.clone();
                        let event = Record::Data(true, tup.iter().cloned().map(|arg| {
                            Arg::Int(arg)
                        }).collect());
                        input.send((ts, event));
                    });
                }

                let new_time = times[round].0;
                input.advance_to(new_time);

                worker.step_while(|| probe.less_than(input.time()));
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }
                    tmp_vec_in.push((*ts, Record::Data(true, tmp_vec)));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    fn test_temporal_reordered(join_var: i32,
                               data_lhs: Vec<Vec<StreamData>>,
                               data_rhs: Vec<Vec<StreamData>>,
                               lhs_attrs: Vec<String>,
                               rhs_attrs: Vec<String>,
                               times: Vec<usize>,
                               mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
                               new_order: fn(Vec<usize>) -> Vec<usize>,
                               time_interval : TimeInterval) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let ((mut lhs_input, mut cap_lhs), (mut rhs_input, mut cap_rhs), probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            //lhs_stream.since(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, time_interval)
                            lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).1.
                                since(&mut 0,&rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs).1, &lhs_attrs, &rhs_attrs, time_interval).1.exhaust(&mut 0)

                        },
                        1 => {
                            lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).1.
                                until(&mut 0,&rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs).1, &lhs_attrs, &rhs_attrs, time_interval).1.exhaust(&mut 0)
                        },
                        2 => {
                            lhs_stream.distribute(&mut 0, true, &lhs_attrs, &rhs_attrs).1.
                                once(&mut 0,&rhs_stream.distribute(&mut 0, false, &lhs_attrs, &rhs_attrs).1, &lhs_attrs, &rhs_attrs, time_interval).1.exhaust(&mut 0)
                        },
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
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
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order_lhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_lhs.outer.clone(), org_tp);
                        let tmp_cap = cap_lhs.delayed(&prod);

                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };

                        });
                    }

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index];

                        let prod = Product::new(cap_rhs.outer.clone(), org_tp);
                        let tmp_cap = cap_rhs.delayed(&prod);

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(ts, data) => {
                                    let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::M(ts, bool) => {
                                    let event = Record::MetaData(bool.clone());
                                    rhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                },
                                StreamData::F(ts, bool) => {
                                    let event = Record::FullTable(bool.clone());
                                    lhs_input.session(tmp_cap.clone()).give((ts.clone(), event));
                                }
                            };
                        });
                    }
                }
                worker.step();
            }

            // if until send end-of-stream
            if join_var == 1 {
                let prod = Product::new(cap_lhs.outer.clone(), max_length);
                let tmp_cap = cap_lhs.delayed(&prod);
                lhs_input.session(tmp_cap).give((max_length, Record::MetaData(false)));

                let prod = Product::new(cap_rhs.outer.clone(), max_length);
                let tmp_cap1 = cap_rhs.delayed(&prod);
                rhs_input.session(tmp_cap1).give((max_length, Record::MetaData(false)));
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, Record::Data(true, tmp_vec)));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    fn test_join(join_var: i32,
                 data_lhs: Vec<Vec<(usize, Vec<i32>)>>,
                 data_rhs: Vec<Vec<(usize, Vec<i32>)>>,
                 lhs_attrs: Vec<String>,
                 rhs_attrs: Vec<String>,
                 times: Vec<usize>,
                 mut expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) =
                worker.dataflow::<usize, _, _>(|scope| {
                    let (lhs_input, lhs_stream) = scope.new_input::<(usize, Record)>();
                    let (rhs_input, rhs_stream) = scope.new_input::<(usize, Record)>();

                    let (attr, output) = match join_var {
                        0 => {
                            lhs_stream.join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        1 => {
                            lhs_stream.union(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        2 => {
                            lhs_stream.anti_join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                        },
                        _ => panic!()
                    };

                    let probe = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });


            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                            lhs_input.send((t.clone(), event));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event = Record::Data(true, data.iter().cloned().map(|arg| { Arg::Int(arg) }).collect());
                            rhs_input.send((t.clone(), event));
                        });
                    }
                }

                let new_time = times[round];
                if round < data_rhs.len() {
                    lhs_input.advance_to(new_time);
                }

                if round < data_rhs.len() {
                    rhs_input.advance_to(new_time);
                }

                if data_rhs.len() <= data_lhs.len() {
                    worker.step_while(|| probe.less_than(rhs_input.time()));
                }else {
                    worker.step_while(|| probe.less_than(lhs_input.time()));
                }

            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //Vector of (timepoint, Vector of (timestamp, data))
        let mut expected_res = expected.into_iter().map(
            |(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for (ts, tup) in tuples.iter() {
                    let mut tmp_vec = vec![];
                    for t in tup {
                        tmp_vec.push(Arg::Int(*t))
                    }

                    tmp_vec_in.push((*ts, Record::Data(true, tmp_vec)));
                }
                (timepoint, tmp_vec_in)
            }).collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected_res);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected_res);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert_eq!(expected_res, actual_res);
    }



    // helper functions ----------------------------------------------------------------------------
    fn print_output_result(res: Vec<(usize, usize, Vec<Arg>)>) {
        println!("Output: ");
        for (tp, ts, rs) in res.clone() {
            print!("TP: {}  ", tp);
            print_rec(rs.clone());
        }
        println!();
    }

    fn print_rec(rec : Vec<Arg>) {
        for r in rec.clone()  {
            print!("{}  ", r);
        }
        println!("")
    }

    fn record_eq(rec1 : Vec<Arg>, rec2 : Vec<Arg>) -> bool {
        if rec1.len() != rec2.len() { return false }
        for i in 0..rec1.len() {
            if rec1[i] != rec2[i] { return false; }
        }
        return true
    }

    fn ts_vec_eq( res: Vec<(usize, usize, Vec<Arg>)>, expected : Vec<(usize, usize, Vec<Arg>)>) -> bool {
        if res.len() != expected.len() { return false }

        for i in 0..res.len() {
            if res[i].0 != res[i].0 { return false }
            if res[i].1 != res[i].1 { return false }
            if !record_eq(res[i].2.clone(), res[i].2.clone()) { return false }
        }
        return true
    }

    fn print_vec(vec1 : Vec<Intervals>) {
        print!("[");
        for v in vec1.iter() {
            print!("{} ", v);
        }
        println!("]")
    }

    fn sort_operator_result(res: &mut Vec<(usize, Vec<(usize, Record)>)>) {
        res.sort();
        for (ts, tuples) in res.iter_mut() {
            tuples.sort();
        };
    }

    fn print_operator_result(res: &Vec<(usize, Vec<(usize, Record)>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for (ts, tuple) in tuples {
                print!("    Ts {}:", ts);
                match tuple {
                    Record::Data(_, rec) => {
                        rec.into_iter().for_each(|d| {
                            print!(" {}", d.to_string());
                        });
                    },
                    _ => {}
                };
                println!();
            }
        });
    }

    fn interval_eq(int1 : Intervals, int2 : Intervals) -> bool {
        let res = match int1 {
            Literal(a) => match int2 {
                Literal(a_) => a == a_,
                Interval(_, _) => false
            },
            Interval(a, b) => match int2 {
                Literal(_) => false,
                Interval(a_, b_) => a == a_ && b == b_
            }
        };

        return res;
    }

    fn interval_vec_eq(vec1 : Vec<Intervals>, vec2 : Vec<Intervals>) -> bool {
        let l1 = vec1.len();
        let l2 = vec2.len();

        if l1 != l2 { return false };

        for i in 0..l1 {
            if !interval_eq(vec1[i].clone(), vec2[i].clone()) {
                return false
            }
        }

        return true;
    }
}
