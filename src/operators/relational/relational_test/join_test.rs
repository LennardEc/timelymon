#[cfg(test)]
mod test {
    use crate::core::projection::{OutOfRange, Projection};
    use crate::operators::non_temporal_shared_functions::{
        find_common_bound_variables, get_common_variables, split_keys,
    };
    use crate::operators::relational::relational_operators::RelationalOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        print_operator_result_t, sort_operator_result, NUM_WORKERS,
    };
    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::parser::formula_syntax_tree::{Arg, Constant};
    use crate::types::DistributeOperator::Relational;
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::TransmissionRange::Single;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
        TransmissionType, Valuation,
    };
    use std::cmp::max;
    use std::collections::HashMap;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::{Capture, Probe};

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
            vec![
                (0, vec!["0".to_string()]),
                (0, vec!["1".to_string()]),
                (0, vec!["2".to_string()]),
            ],
            vec![
                (1, vec!["3".to_string()]),
                (1, vec!["4".to_string()]),
                (1, vec!["5".to_string()]),
            ],
            vec![
                (2, vec!["6".to_string()]),
                (2, vec!["7".to_string()]),
                (2, vec!["8".to_string()]),
            ],
        ];

        let data_rhs = vec![
            vec![
                (0, vec!["0".to_string(), "10".to_string()]),
                (0, vec!["1".to_string(), "100".to_string()]),
                (0, vec!["4".to_string(), "10".to_string()]),
                (0, vec!["2".to_string(), "10".to_string()]),
            ],
            vec![
                (1, vec!["1".to_string(), "11".to_string()]),
                (1, vec!["7".to_string(), "11".to_string()]),
                (1, vec!["5".to_string(), "11".to_string()]),
            ],
            vec![
                (2, vec!["0".to_string(), "12".to_string()]),
                (2, vec!["7".to_string(), "12".to_string()]),
                (2, vec!["4".to_string(), "12".to_string()]),
            ],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec!["0".to_string(), "10".to_string()]),
                    (0, vec!["1".to_string(), "100".to_string()]),
                    (0, vec!["2".to_string(), "10".to_string()]),
                ],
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
    fn join_test2() {
        let data_lhs = vec![
            vec![
                (0, vec!["Olyion01".to_string()]),
                (0, vec!["ABC ^%$%^$%&".to_string()]),
                (0, vec!["Aethelflæd".to_string()]),
            ],
            vec![
                (1, vec!["3".to_string()]),
                (1, vec!["4".to_string()]),
                (1, vec!["5".to_string()]),
            ],
            vec![
                (2, vec!["6".to_string()]),
                (2, vec!["Plaça de Maig".to_string()]),
                (2, vec!["8".to_string()]),
            ],
        ];

        let data_rhs = vec![
            vec![
                (0, vec![format!("Olyion01")]),
                (0, vec!["ABC ^%$%^$%&".to_string()]),
                (0, vec!["4".to_string()]),
                (0, vec!["Aethelflæd".to_string()]),
            ],
            vec![
                (1, vec!["1".to_string()]),
                (1, vec!["7".to_string()]),
                (1, vec!["5".to_string()]),
            ],
            vec![
                (2, vec!["0".to_string()]),
                (2, vec!["Plaça de Maig".to_string()]),
                (2, vec!["4".to_string()]),
            ],
        ];

        let expected = vec![
            (
                0,
                vec![
                    (0, vec!["Olyion01".to_string()]),
                    (0, vec!["ABC ^%$%^$%&".to_string()]),
                    (0, vec!["Aethelflæd".to_string()]),
                ],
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

    /// The common variables' positions in the second tuple gather its key
    /// columns in the first tuple's order.
    #[test]
    fn common_variable_positions_gather_the_key_columns() {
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

        let split_key_res = Projection::new(order, data2.len(), OutOfRange::Skip).gather(&data2);

        assert_eq!(
            vec![(Str("a".parse().unwrap())), (Str("b".parse().unwrap()))],
            split_key_res
        );

        let vs1 = vec!["w".into(), "c".into()];
        let _data1 = vec![(Str("a".parse().unwrap())), (Str("b".parse().unwrap()))];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![
            (Str("c".parse().unwrap())),
            (Str("b".parse().unwrap())),
            (Str("w".parse().unwrap())),
            (Str("a".parse().unwrap())),
        ];

        let (_actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = Projection::new(order, data2.len(), OutOfRange::Skip).gather(&data2);

        assert_eq!(
            vec![(Str("w".parse().unwrap())), (Str("c".parse().unwrap()))],
            split_key_res
        );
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
        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, time_input, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, _time_stream) = crate::operators::test_infrastructure::new_test_input::<usize>(&scope);
                    let (lhs_input, lhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                    let (rhs_input, rhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);

                    let (_attr, output) = match join_var {
                        0 => lhs_stream
                            .distribute(
                                LHS,
                                Relational,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            )
                            .join(
                                rhs_stream.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &lhs_attrs,
                                    &rhs_attrs,
                                ),
                                &lhs_attrs,
                                &rhs_attrs,
                                default_options(),
                            ),
                        1 => lhs_stream
                            .distribute(
                                LHS,
                                Relational,
                                DistributeOperatorType::Other,
                                &lhs_attrs,
                                &rhs_attrs,
                            )
                            .union(
                                rhs_stream.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &lhs_attrs,
                                    &rhs_attrs,
                                ),
                                &lhs_attrs,
                                &rhs_attrs,
                                default_options(),
                            ),
                        2 => lhs_stream
                            .distribute(
                                LHS,
                                Relational,
                                DistributeOperatorType::AntiJoin,
                                &lhs_attrs,
                                &rhs_attrs,
                            )
                            .anti_join(
                                rhs_stream.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::AntiJoin,
                                    &lhs_attrs,
                                    &rhs_attrs,
                                ),
                                &lhs_attrs,
                                &rhs_attrs,
                                default_options(),
                            ),
                        _ => panic!(),
                    };

                    let output = output.sink_costume(default_options());

                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, time_input, probe)
                });

            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event: Vec<Constant> =
                                data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                            lhs_input.send((event, vec![Single(*t)]));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event: Vec<Constant> =
                                data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                            rhs_input.send((event, vec![Single(*t)]));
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
            }

            rhs_input.close();
            lhs_input.close();
            time_input.close();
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
        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut lhs_input, mut rhs_input, probe) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (_time_input, _time_stream) = crate::operators::test_infrastructure::new_test_input::<usize>(&scope);
                    let (lhs_input, lhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                    let (rhs_input, rhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);

                    let (_attr, output) = match join_var {
                        0 => {
                            println!("lhs {:?} == rhs {:?}", lhs_attrs, rhs_attrs);
                            if lhs_attrs == rhs_attrs {
                                println!("join with equal");
                                lhs_stream
                                    .distribute(
                                        LHS,
                                        Relational,
                                        DistributeOperatorType::Other,
                                        &lhs_attrs,
                                        &rhs_attrs,
                                    )
                                    .join(
                                        rhs_stream.distribute(
                                            RHS,
                                            Relational,
                                            DistributeOperatorType::Other,
                                            &lhs_attrs,
                                            &rhs_attrs,
                                        ),
                                        &lhs_attrs,
                                        &rhs_attrs,
                                        default_options(),
                                    )
                            } else {
                                lhs_stream
                                    .distribute(
                                        LHS,
                                        Relational,
                                        DistributeOperatorType::Other,
                                        &lhs_attrs,
                                        &rhs_attrs,
                                    )
                                    .join(
                                        rhs_stream.distribute(
                                            RHS,
                                            Relational,
                                            DistributeOperatorType::Other,
                                            &lhs_attrs,
                                            &rhs_attrs,
                                        ),
                                        &lhs_attrs,
                                        &rhs_attrs,
                                        default_options(),
                                    )
                            }
                        }
                        1 => {
                            if lhs_attrs == rhs_attrs {
                                lhs_stream
                                    .distribute(
                                        LHS,
                                        Relational,
                                        DistributeOperatorType::Other,
                                        &lhs_attrs,
                                        &rhs_attrs,
                                    )
                                    .union(
                                        rhs_stream.distribute(
                                            LHS,
                                            Relational,
                                            DistributeOperatorType::Other,
                                            &lhs_attrs,
                                            &rhs_attrs,
                                        ),
                                        &lhs_attrs,
                                        &rhs_attrs,
                                        default_options(),
                                    )
                            } else {
                                lhs_stream
                                    .distribute(
                                        LHS,
                                        Relational,
                                        DistributeOperatorType::Other,
                                        &lhs_attrs,
                                        &rhs_attrs,
                                    )
                                    .union(
                                        rhs_stream.distribute(
                                            RHS,
                                            Relational,
                                            DistributeOperatorType::Other,
                                            &lhs_attrs,
                                            &rhs_attrs,
                                        ),
                                        &lhs_attrs,
                                        &rhs_attrs,
                                        default_options(),
                                    )
                            }
                        }
                        2 => lhs_stream
                            .distribute(
                                LHS,
                                Relational,
                                DistributeOperatorType::AntiJoin,
                                &lhs_attrs,
                                &rhs_attrs,
                            )
                            .anti_join(
                                rhs_stream.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::AntiJoin,
                                    &lhs_attrs,
                                    &rhs_attrs,
                                ),
                                &lhs_attrs,
                                &rhs_attrs,
                                default_options(),
                            ),
                        _ => panic!(),
                    };

                    let output = output.sink_costume(default_options());

                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (lhs_input, rhs_input, probe)
                });

            let max_length = max(data_rhs.len(), data_lhs.len());
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        data_lhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event: Vec<Constant> =
                                data.iter().cloned().map(|arg| Str(arg)).collect();
                            lhs_input.send((event, vec![Single(*t)]));
                        });
                    }

                    if round < data_rhs.len() {
                        data_rhs.get(round).unwrap().iter().for_each(|(t, data)| {
                            let event: Vec<Constant> =
                                data.iter().cloned().map(|arg| Str(arg)).collect();
                            rhs_input.send((event, vec![Single(*t)]));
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
                    worker.step_while(|| crate::operators::test_infrastructure::probe_live_below(&probe, rhs_input.tp()));
                } else {
                    worker.step_while(|| crate::operators::test_infrastructure::probe_live_below(&probe, lhs_input.tp()));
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
}
