#[cfg(test)]
mod test {
    use std::cmp::max;
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::past_temporal::past_operators::PastOperators;
    use crate::operators::past_temporal::past_shared_functionalities::mem_since;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        ArrivalOrder, test_seeds, sampled_perms, print_operator_result_t,
        sort_operator_result, StreamData, NUMBER_OF_ROUNDS, NUM_WORKERS,
    };
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::types::DistributeOperator::Temporal;
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
        TransmissionRange, TransmissionType, Valuation,
    };
    use crate::TS;
    use timely::dataflow::operators::capture::Event;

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

        let data_expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1])]),
            (4, vec![(4, vec![1, 1])]),
            (5, vec![(5, vec![1, 1])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = sampled_perms(vecs);

        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(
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

        let data_expected = vec![
            (3, vec![(3, vec![1, 2])]),
            (4, vec![(4, vec![1, 2])]),
            (5, vec![(5, vec![1, 2])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = sampled_perms(vecs);

        // zero and three all permutations
        let permutations_rhs = vec![
            vec![0, 1, 2, 3, 4, 5],
            vec![1, 0, 2, 3, 4, 5],
            vec![1, 2, 0, 3, 4, 5],
            vec![1, 2, 3, 0, 4, 5],
            vec![1, 2, 3, 4, 0, 5],
            vec![1, 2, 3, 4, 5, 0],
        ];

        let mut c = 0;

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in permutations_rhs.clone() {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(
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

        let data_expected = vec![
            (0, vec![(0, vec![1, 1])]),
            (1, vec![(1, vec![1, 1])]),
            (2, vec![(2, vec![1, 1])]),
            (3, vec![(3, vec![1, 1]), (3, vec![1, 2])]),
            (4, vec![(4, vec![1, 1]), (4, vec![1, 2])]),
            (5, vec![(5, vec![1, 1]), (5, vec![1, 2])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permutations_lhs = sampled_perms(vecs);

        let mut c = 0;
        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in &permutations_lhs {
            for lhs in permutations_lhs.clone() {
                c += 1;
                test_since_property(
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

    fn test_since_property(
        data_lhs: Vec<Vec<StreamData>>,
        data_rhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order_lhs: Vec<usize>,
        new_order_rhs: Vec<usize>,
        time_interval: TimeInterval,
    ) {
        let lhs = new_order_lhs.clone();
        let rhs = new_order_rhs.clone();
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (
                (mut lhs_input, cap_lhs),
                (mut rhs_input, cap_rhs),
                (mut time_input, cap_time),
                _probe,
            ) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                let (rhs_input, rhs_stream) = scope.new_unordered_input::<TransmissionType>();

                let output = if time_interval.is_infinite() {
                    lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &rhs_attrs,
                        )
                        .since_infinite(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            ),
                            time_stream.broadcast(),
                            &lhs_attrs,
                            &rhs_attrs,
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
                            &rhs_attrs,
                        )
                        .since_finite(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            ),
                            time_stream.broadcast(),
                            &lhs_attrs,
                            &rhs_attrs,
                            time_interval,
                            default_options(),
                        )
                        .1
                        .sink_costume(default_options())
                };

                let (probe, output) = output.probe();
                output.capture_into(send);
                (lhs_input, rhs_input, time_input, probe)
            });

            // give a list of pairs tp -> ts
            let max_length = max(max(data_rhs.len(), data_lhs.len()), times.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < times.len() {
                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(times[round].0)))
                            .give(times[round].1);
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

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_rhs.delayed(&TimePoint(prod));

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event: Vec<Constant> =
                                        data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                                    rhs_input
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
            worker.step();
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
        assert_eq!(
            expected_res,
            actual_res,
            "{}",
            format!("{:?}, {:?}", lhs, rhs)
        );
    }

    #[test]
    fn one_one_interval_once_different_ts_tp() {
        let seeds = test_seeds!();
        let data_lhs = vec![
            vec![StreamData::D(10, vec![])],
            vec![StreamData::D(11, vec![])],
            vec![StreamData::D(12, vec![])],
            vec![StreamData::D(13, vec![])],
            vec![StreamData::D(14, vec![])],
            vec![StreamData::D(15, vec![])],
        ];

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

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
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
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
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
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn one_one_interval_once_different_ts_tp1() {
        let seeds = test_seeds!();
        let data_lhs = vec![
            vec![StreamData::D(10, vec![])],
            vec![StreamData::D(11, vec![])],
            vec![StreamData::D(12, vec![])],
            vec![StreamData::D(13, vec![])],
            vec![StreamData::D(14, vec![])],
            vec![StreamData::D(15, vec![])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(10, true)],
            vec![StreamData::M(11, true)],
            vec![StreamData::M(12, true)],
            vec![StreamData::D(13, vec![5, 5])],
            vec![StreamData::D(14, vec![6, 6])],
            vec![StreamData::D(15, vec![7, 7])],
        ];

        let expected = vec![(4, vec![(14, vec![5, 5])]), (5, vec![(15, vec![6, 6])])];

        let times = vec![(0, 10), (1, 11), (2, 12), (3, 13), (4, 14), (5, 15)];

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (3, vec![(13, vec![5, 5])]),
            (4, vec![(14, vec![6, 6])]),
            (5, vec![(15, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![];

        let time_interval = TimeInterval::new(5, TS::new(5));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_once_since() {
        let seeds = test_seeds!();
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

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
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
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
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
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_once_since1() {
        let seeds = test_seeds!();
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
            vec![StreamData::D(0, vec![1, 1])], //, StreamData::D(0, vec![3, 3])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
            /*vec![StreamData::D(2, vec![2, 2])],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::M(4, true)],
            vec![StreamData::D(5, vec![6, 6])],*/
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec![];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let expected = vec![
            (4, vec![(4, vec![1, 1])]), //, (4, vec![3, 3])]),
            (5, vec![(5, vec![1, 1])]), //, (5, vec![3, 3])]),
        ];

        let time_interval = TimeInterval::new(4, TS::new(7));
        for x in 0..NUMBER_OF_ROUNDS {
            println!("                {x}");
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn mult_worker_since() {
        let seeds = test_seeds!();
        //alphas
        let data_lhs = vec![
            vec![
                StreamData::D(0, vec![1]),
                StreamData::D(0, vec![10]),
                StreamData::D(0, vec![100]),
                StreamData::D(0, vec![1000]),
            ],
            vec![
                StreamData::D(1, vec![1]),
                StreamData::D(1, vec![10]),
                StreamData::D(1, vec![100]),
                StreamData::D(1, vec![1000]),
            ],
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![10]),
                StreamData::D(2, vec![100]),
                StreamData::D(2, vec![1000]),
            ],
            vec![
                StreamData::D(3, vec![1]),
                StreamData::D(3, vec![10]),
                StreamData::D(3, vec![100]),
                StreamData::D(3, vec![1000]),
            ],
            vec![
                StreamData::D(4, vec![1]),
                StreamData::D(4, vec![10]),
                StreamData::D(4, vec![100]),
                StreamData::D(4, vec![1000]),
            ],
            vec![
                StreamData::D(5, vec![1]),
                StreamData::D(5, vec![10]),
                StreamData::D(5, vec![100]),
                StreamData::D(5, vec![1000]),
            ],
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
            (
                2,
                vec![(2, vec![1, 1]), (2, vec![10, 10]), (2, vec![100, 100])],
            ),
            (
                3,
                vec![
                    (3, vec![1, 1]),
                    (3, vec![10, 10]),
                    (3, vec![100, 100]),
                    (3, vec![1000, 1000]),
                ],
            ),
            (
                4,
                vec![
                    (4, vec![1, 1]),
                    (4, vec![10, 10]),
                    (4, vec![100, 100]),
                    (4, vec![666, 666]),
                    (4, vec![1000, 1000]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![1, 1]),
                    (5, vec![10, 10]),
                    (5, vec![100, 100]),
                    (5, vec![777, 777]),
                    (5, vec![1000, 1000]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since() {
        let seeds = test_seeds!();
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
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![2]),
                StreamData::D(2, vec![3]),
            ],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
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
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (
                2,
                vec![(2, vec![1, 10]), (2, vec![2, 100]), (2, vec![3, 10])],
            ),
            (
                3,
                vec![(3, vec![1, 10]), (3, vec![2, 100]), (3, vec![5, 5])],
            ),
            (
                4,
                vec![(4, vec![1, 10]), (4, vec![2, 100]), (4, vec![6, 6])],
            ),
            (5, vec![(5, vec![1, 10]), (5, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1]), StreamData::D(1, vec![3])],
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![2]),
                StreamData::D(2, vec![3]),
            ],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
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
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100])]),
            (5, vec![(5, vec![1, 10])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(2, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10]), (3, vec![2, 100])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100])]),
            (5, vec![(5, vec![1, 10])]),
        ];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![2, 100])]),
        ];

        let time_interval = TimeInterval::new(2, TS::new(3));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_clean() {
        let seeds = test_seeds!();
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
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![2]),
                StreamData::D(2, vec![3]),
            ],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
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
            vec![StreamData::D(4, vec![2, 100]), StreamData::D(4, vec![6, 6])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let expected = vec![
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (
                2,
                vec![(2, vec![1, 10]), (2, vec![2, 100]), (2, vec![3, 10])],
            ),
            (
                3,
                vec![(3, vec![1, 10]), (3, vec![2, 100]), (3, vec![5, 5])],
            ),
            (
                4,
                vec![(4, vec![1, 10]), (4, vec![2, 100]), (4, vec![6, 6])],
            ),
            (5, vec![(5, vec![1, 10]), (5, vec![7, 7])]),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::new(10));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_iso() {
        let seeds = test_seeds!();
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
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2])],
            vec![StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![2])],
            vec![StreamData::M(5, true)],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(1, true)],
            vec![StreamData::D(2, vec![2, 100])],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        // P(a) SINCE[2, 4] Q(a,b)
        let expected = vec![(4, vec![(4, vec![2, 100])])];

        let time_interval = TimeInterval::new(2, TS::new(4));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }

        // P(a) SINCE[6, 7] Q(a,b)
        let expected = vec![];

        let time_interval = TimeInterval::new(6, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_1() {
        let seeds = test_seeds!();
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
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![2]),
                StreamData::D(2, vec![3]),
            ],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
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

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(2));

        // P(a) SINCE[1, 2] Q(a,b)
        let expected = vec![
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![2, 100])]),
            (4, vec![(4, vec![2, 100])]),
        ];

        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }

        // P(a) SINCE[2, 4] Q(a,b)
        let expected = vec![
            (2, vec![(2, vec![1, 10]), (2, vec![3, 10])]),
            (3, vec![(3, vec![1, 10])]),
            (4, vec![(4, vec![1, 10]), (4, vec![2, 100])]),
        ];

        let time_interval = TimeInterval::new(2, TS::new(4));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }

        // P(a) SINCE[6, 7] Q(a,b)
        let expected = vec![];

        let time_interval = TimeInterval::new(6, TS::new(7));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_2() {
        let seeds = test_seeds!();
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
            vec![
                StreamData::D(2, vec![1]),
                StreamData::D(2, vec![2]),
                StreamData::D(2, vec![3]),
            ],
            vec![StreamData::D(3, vec![1]), StreamData::D(3, vec![2])],
            vec![StreamData::D(4, vec![1]), StreamData::D(4, vec![2])],
            vec![StreamData::D(5, vec![1])],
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

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        // P(a) SINCE[0, 1] Q(a,b)
        let expected = vec![
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (1, vec![(1, vec![1, 10]), (1, vec![3, 10])]),
            (2, vec![(2, vec![2, 100])]),
            (3, vec![(3, vec![2, 100]), (3, vec![5, 5])]),
            (4, vec![(4, vec![6, 6])]),
            (5, vec![(5, vec![7, 7])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(1));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(4, vec![(4, vec![1, 10])]), (5, vec![(5, vec![1, 10])])];

        let time_interval = TimeInterval::new(4, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        // P(a) SINCE[4, 4] Q(a,b)
        let expected = vec![(4, vec![(4, vec![1, 10])])];

        let time_interval = TimeInterval::new(4, TS::new(4));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
        // P(a) SINCE[0, 0] Q(a,b)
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
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_3() {
        let seeds = test_seeds!();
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

        let times = vec![
            (0, 0),
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (5, 5),
            (6, 6),
            (7, 7),
        ];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        // P(a) SINCE[0, 3] Q(a,b)
        let expected = vec![
            (2, vec![(2, vec![1, 2])]),
            (3, vec![(3, vec![1, 2])]),
            (4, vec![(4, vec![1, 2])]),
            (5, vec![(5, vec![1, 2])]),
            (6, vec![(6, vec![2, 2])]),
            (7, vec![(7, vec![2, 2])]),
        ];

        let time_interval = TimeInterval::new(0, TS::new(3));

        for _x in 0..NUMBER_OF_ROUNDS {
            //println!("===========================");
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn reorder_since_4() {
        let seeds = test_seeds!();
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

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let expected = vec![
            (1, vec![(1, vec![1, 10])]),
            (2, vec![(2, vec![1, 10]), (2, vec![2, 10])]),
            (3, vec![(3, vec![2, 10])]),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn since_test_1() {
        let seeds = test_seeds!();
        /*
        @0 (time point 0): (1,1) (1,100) (2,100) (3,100)
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
        @4 (time point 4): (1,1) (1,100)
        @5 (time point 5): (1,1) (1,100)
         */

        let expected = vec![
            (
                0,
                vec![
                    (0, vec![1, 1]),
                    (0, vec![1, 100]),
                    (0, vec![2, 100]),
                    (0, vec![3, 100]),
                ],
            ),
            (
                1,
                vec![(1, vec![1, 1]), (1, vec![1, 100]), (1, vec![2, 100])],
            ),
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
            vec![
                StreamData::D(0, vec![1, 1]),
                StreamData::D(0, vec![1, 100]),
                StreamData::D(0, vec![2, 100]),
                StreamData::D(0, vec![3, 100]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn since_test_2() {
        let seeds = test_seeds!();
        /*
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
         */

        let expected = vec![
            (
                1,
                vec![(1, vec![1, 1]), (1, vec![1, 100]), (1, vec![2, 100])],
            ),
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
            vec![
                StreamData::D(0, vec![1, 1]),
                StreamData::D(0, vec![1, 100]),
                StreamData::D(0, vec![2, 100]),
                StreamData::D(0, vec![3, 100]),
            ],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
            vec![StreamData::M(3, true)],
            vec![StreamData::M(4, true)],
            vec![StreamData::M(5, true)],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(3));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn since_test_2_1() {
        let seeds = test_seeds!();
        /*
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
         */

        let expected = vec![(1, vec![(1, vec![2, 100])])];

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![2])],
            vec![StreamData::M(2, true)],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![2, 100])],
            vec![StreamData::M(1, true)],
            vec![StreamData::M(2, true)],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(3));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn since_test_3() {
        let seeds = test_seeds!();
        /*
        @1 (time point 1): (1,1) (1,100) (2,100)
        @2 (time point 2): (1,1) (1,100)
        @3 (time point 3): (1,1) (1,100)
         */

        let expected = vec![
            (
                1,
                vec![(1, vec![1, 1]), (1, vec![1, 100]), (1, vec![2, 100])],
            ),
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
        let data_rhs = vec![vec![
            StreamData::D(0, vec![1, 1]),
            StreamData::D(0, vec![1, 100]),
            StreamData::D(0, vec![2, 100]),
            StreamData::D(0, vec![3, 100]),
        ]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(1, TS::new(3));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_temporal_reordered(
                data_lhs.clone(),
                data_rhs.clone(),
                lhs_attrs.clone(),
                rhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn mem_since_test_inf_at_0() {
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(mem_since(2, 2, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(2, 6, TimeInterval::new(0, TS::INFINITY)));

        assert!(!mem_since(2, 2, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(2, 6, TimeInterval::new(1, TS::INFINITY)));

        assert!(!mem_since(2, 2, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(2, 6, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(2, 8, TimeInterval::new(2, TS::INFINITY)));

        assert!(!mem_since(2, 2, TimeInterval::new(3, TS::INFINITY)));
        assert!(!mem_since(2, 4, TimeInterval::new(3, TS::INFINITY)));
        assert!(mem_since(2, 6, TimeInterval::new(3, TS::INFINITY)));
        assert!(mem_since(2, 8, TimeInterval::new(3, TS::INFINITY)));

        assert!(!mem_since(2, 2, TimeInterval::new(4, TS::INFINITY)));
        assert!(!mem_since(2, 4, TimeInterval::new(4, TS::INFINITY)));
        assert!(mem_since(2, 6, TimeInterval::new(4, TS::INFINITY)));
        assert!(mem_since(2, 8, TimeInterval::new(4, TS::INFINITY)));
        assert!(mem_since(2, 10, TimeInterval::new(4, TS::INFINITY)));

        assert!(!mem_since(2, 2, TimeInterval::new(5, TS::INFINITY)));
        assert!(!mem_since(2, 4, TimeInterval::new(5, TS::INFINITY)));
        assert!(!mem_since(2, 6, TimeInterval::new(5, TS::INFINITY)));
        assert!(mem_since(2, 8, TimeInterval::new(5, TS::INFINITY)));
        assert!(mem_since(2, 10, TimeInterval::new(5, TS::INFINITY)));
    }

    #[test]
    fn mem_since_test_inf_at_x() {
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(!mem_since(4, 2, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(4, 4, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(4, 6, TimeInterval::new(0, TS::INFINITY)));

        assert!(!mem_since(4, 2, TimeInterval::new(1, TS::INFINITY)));
        assert!(!mem_since(4, 4, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(4, 6, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(4, 8, TimeInterval::new(1, TS::INFINITY)));

        assert!(!mem_since(6, 2, TimeInterval::new(2, TS::INFINITY)));
        assert!(!mem_since(6, 4, TimeInterval::new(2, TS::INFINITY)));
        assert!(!mem_since(6, 6, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(6, 8, TimeInterval::new(2, TS::INFINITY)));

        assert!(!mem_since(6, 6, TimeInterval::new(3, TS::INFINITY)));
        assert!(!mem_since(6, 8, TimeInterval::new(3, TS::INFINITY)));
        assert!(mem_since(6, 10, TimeInterval::new(3, TS::INFINITY)));
        assert!(mem_since(6, 12, TimeInterval::new(3, TS::INFINITY)));

        assert!(!mem_since(8, 8, TimeInterval::new(4, TS::INFINITY)));
        assert!(!mem_since(8, 10, TimeInterval::new(4, TS::INFINITY)));
        assert!(mem_since(8, 12, TimeInterval::new(4, TS::INFINITY)));
    }

    #[test]
    fn mem_since_test() {
        // tp == ts
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        // 2 [0,1]; 0 + 0 <= 1 left holds; 1 <= 0 + 1 right holds
        assert!(mem_since(0, 1, TimeInterval::new(0, TS::FINITE(1))));
        // 2 [0,1] -> [1, 2]; 0 + 0 <= 2 left holds; 2 <= 0 + 1 is violated
        assert!(!mem_since(0, 2, TimeInterval::new(0, TS::FINITE(1))));

        // 4 [1,2]; 0 + 1 <= 4 left holds;  4 <= 0 + 2 right holds
        assert!(!mem_since(0, 4, TimeInterval::new(1, TS::FINITE(2))));
        // 4 [1,2]; 4 + 1 <= 4 doesn't left bound; 4 <= 4 + 2 right holds
        assert!(!mem_since(4, 4, TimeInterval::new(1, TS::FINITE(2))));
        // 4 [1,2]; 3 + 1 <= 4 doesn't left bound; 4 <= 3 + 2 right holds
        assert!(mem_since(3, 4, TimeInterval::new(1, TS::FINITE(2))));

        // 4 [0,3]; 2 + 0 <= 4 left holds; 4 <= 2 + 3 right holds
        assert!(mem_since(2, 4, TimeInterval::new(0, TS::FINITE(3))));
        // 4 [0,3]; 1 + 0 <= 4 left holds; 4 <= 1 + 3 right holds
        assert!(mem_since(1, 4, TimeInterval::new(0, TS::FINITE(3))));
    }

    #[test]
    fn mem_since_test_eq_ts() {
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_since(2, 4, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(0, TS::INFINITY)));
        assert!(mem_since(2, 4, TimeInterval::new(1, TS::INFINITY)));

        assert!(!mem_since(4, 4, TimeInterval::new(1, TS::INFINITY)));
        assert!(mem_since(2, 10, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(4, 10, TimeInterval::new(3, TS::INFINITY)));

        assert!(mem_since(2, 10, TimeInterval::new(2, TS::INFINITY)));
        assert!(mem_since(4, 10, TimeInterval::new(3, TS::INFINITY)));

        assert!(mem_since(2, 4, TimeInterval::new(2, TS::FINITE(3))));
        assert!(mem_since(2, 4, TimeInterval::new(2, TS::FINITE(3))));
        assert!(!mem_since(2, 8, TimeInterval::new(2, TS::FINITE(3))));

        assert!(mem_since(4, 8, TimeInterval::new(3, TS::FINITE(4))));
        assert!(!mem_since(4, 10, TimeInterval::new(3, TS::FINITE(4))));
    }

    #[test]
    fn mem_since_0_diff_interval() {
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_since(0, 0, TimeInterval::new(0, TS::FINITE(0))));
        assert!(!mem_since(0, 1, TimeInterval::new(0, TS::FINITE(0))));
        assert!(mem_since(1, 1, TimeInterval::new(0, TS::FINITE(0))));
        assert!(!mem_since(2, 3, TimeInterval::new(0, TS::FINITE(0))));
        assert!(!mem_since(4, 5, TimeInterval::new(0, TS::FINITE(0))));
        assert!(mem_since(5, 5, TimeInterval::new(0, TS::FINITE(0))));

        assert!(mem_since(1, 2, TimeInterval::new(1, TS::FINITE(1))));
        assert!(!mem_since(2, 2, TimeInterval::new(1, TS::FINITE(1))));
        assert!(!mem_since(1, 3, TimeInterval::new(1, TS::FINITE(1))));
        assert!(mem_since(5, 6, TimeInterval::new(1, TS::FINITE(1))));
        assert!(!mem_since(6, 6, TimeInterval::new(1, TS::FINITE(1))));
    }

    fn test_temporal_reordered(
        data_lhs: Vec<Vec<StreamData>>,
        data_rhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        rhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: ArrivalOrder,
        time_interval: TimeInterval,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (
                (mut lhs_input, cap_lhs),
                (mut rhs_input, cap_rhs),
                (mut time_input, cap_time),
                _probe,
            ) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                let (rhs_input, rhs_stream) = scope.new_unordered_input::<TransmissionType>();

                let output = if time_interval.is_infinite() {
                    lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &rhs_attrs,
                        )
                        .since_infinite(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            ),
                            time_stream.broadcast(),
                            &lhs_attrs,
                            &rhs_attrs,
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
                            &rhs_attrs,
                        )
                        .since_finite(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            ),
                            time_stream.broadcast(),
                            &lhs_attrs,
                            &rhs_attrs,
                            time_interval,
                            default_options(),
                        )
                        .1
                        .sink_costume(default_options())
                };

                let (probe, output) = output.probe();
                output.capture_into(send);
                (lhs_input, rhs_input, time_input, probe)
            });

            if worker.index() == 0 {
                // New order
                let new_order_lhs = new_order.apply(0, data_lhs.len());

                let new_order_rhs = new_order.apply(1, data_rhs.len());

                // give a list of pairs tp -> ts
                let max_length = max(data_rhs.len(), data_lhs.len());
                for round in 0usize..max_length {
                    if round < times.len() {
                        let org_tp = times[round].0;
                        let org_ts = times[round].1;
                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(org_tp)))
                            .give(org_ts);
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

                    if round < data_rhs.len() {
                        let new_index = new_order_rhs[round];
                        let org_tp = times[new_index].0;

                        let prod = org_tp.clone();
                        let tmp_cap = cap_rhs.delayed(&TimePoint(prod));

                        data_rhs.get(new_index).unwrap().iter().for_each(|data| {
                            match data.clone() {
                                StreamData::D(_ts, data) => {
                                    let event: Vec<Constant> =
                                        data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                                    rhs_input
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

        // Printing results
        println!("\nExpected:");
        print_operator_result_t(&expected_res);
        println!("\nActual:");
        print_operator_result_t(&actual_res);

        assert_eq!(expected_res, actual_res);
    }
}
