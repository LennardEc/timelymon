#[cfg(test)]
mod test {
    use std::cmp::max;
    use std::collections::HashMap;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::{Capture, Probe};

    use crate::operators::past_temporal::past_operators::PastOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        permutations, sampled_perms, sort_operator_result, StreamData, NUM_WORKERS,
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
    fn test_neg_since_property() {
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
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![2, 100]), (2, vec![4, 10])]),
            (3, vec![(3, vec![5, 5]), (3, vec![4, 10])]),
            (4, vec![(4, vec![5, 5]), (4, vec![6, 6]), (4, vec![4, 10])]),
            (
                5,
                vec![
                    (5, vec![4, 10]),
                    (5, vec![5, 5]),
                    (5, vec![6, 6]),
                    (5, vec![7, 7]),
                ],
            ),
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let time_interval = TimeInterval::new(0, TS::INFINITY);

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    #[test]
    fn test_neg_since_property1() {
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

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10])]),
            (4, vec![(4, vec![5, 5]), (4, vec![4, 10])]),
            (5, vec![(5, vec![4, 10]), (5, vec![5, 5]), (5, vec![6, 6])]),
        ];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for rhs in permuts.clone() {
            for lhs in &permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
                println!("\n\n");
            }
            println!("\n\n");
        }
    }

    #[test]
    fn test_neg_since_property2() {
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
            vec![
                StreamData::D(2, vec![2, 100]),
                StreamData::D(2, vec![4, 10]),
            ],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6]), StreamData::D(4, vec![1, 10])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10])]),
            (4, vec![(4, vec![5, 5]), (4, vec![4, 10])]),
            (5, vec![(5, vec![4, 10]), (5, vec![5, 5]), (5, vec![6, 6])]),
        ];

        let time_interval = TimeInterval::new(1, TS::INFINITY);
        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    #[test]
    fn test_neg_since_property3() {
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
            vec![
                StreamData::D(2, vec![2, 100]),
                StreamData::D(2, vec![4, 10]),
            ],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6]), StreamData::D(4, vec![1, 10])],
            vec![StreamData::D(5, vec![7, 7])],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (
                0,
                vec![(0, vec![1, 10]), (0, vec![3, 10]), (0, vec![4, 10])],
            ),
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![2, 100]), (2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10]), (3, vec![5, 5])]),
            (
                4,
                vec![
                    (4, vec![1, 10]),
                    (4, vec![4, 10]),
                    (4, vec![5, 5]),
                    (4, vec![6, 6]),
                ],
            ),
            (
                5,
                vec![
                    (5, vec![4, 10]),
                    (5, vec![5, 5]),
                    (5, vec![6, 6]),
                    (5, vec![7, 7]),
                ],
            ),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    #[test]
    fn test_neg_since_multiple_subs() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![1])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![1])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![4, 10])],
            vec![StreamData::D(1, vec![4, 10])],
            vec![StreamData::D(2, vec![4, 10])],
            vec![StreamData::D(3, vec![4, 10])],
            vec![StreamData::D(4, vec![4, 10])],
            vec![StreamData::D(5, vec![4, 10])],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (0, vec![(0, vec![4, 10])]),
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10])]),
            (4, vec![(4, vec![4, 10])]),
            (5, vec![(5, vec![4, 10])]),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    #[test]
    fn test_neg_since_multiple_subs1() {
        //alphas
        let data_lhs = vec![
            vec![StreamData::D(0, vec![1])],
            vec![StreamData::D(1, vec![1])],
            vec![StreamData::D(2, vec![4])],
            vec![StreamData::D(3, vec![1])],
            vec![StreamData::D(4, vec![4])],
            vec![StreamData::D(5, vec![1])],
        ];

        // betas
        let data_rhs = vec![
            vec![StreamData::D(0, vec![4, 10])],
            vec![StreamData::D(1, vec![4, 10])],
            vec![StreamData::D(2, vec![4, 10])],
            vec![StreamData::D(3, vec![4, 10])],
            vec![StreamData::D(4, vec![4, 10])],
            vec![StreamData::D(5, vec![4, 10])],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4, 5];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (0, vec![(0, vec![4, 10])]),
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10])]),
            (4, vec![(4, vec![4, 10])]),
            (5, vec![(5, vec![4, 10])]),
        ];

        let time_interval = TimeInterval::new(0, TS::INFINITY);
        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    #[test]
    fn test_neg_since_property4() {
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
        ];

        // betas
        let data_rhs = vec![
            vec![
                StreamData::D(0, vec![1, 10]),
                StreamData::D(0, vec![3, 10]),
                StreamData::D(0, vec![4, 10]),
            ],
            vec![StreamData::M(1, true)],
            vec![
                StreamData::D(2, vec![2, 100]),
                StreamData::D(2, vec![4, 10]),
            ],
            vec![StreamData::D(3, vec![5, 5])],
            vec![StreamData::D(4, vec![6, 6]), StreamData::D(4, vec![1, 10])],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let lhs_attrs: Vec<String> = vec!["x".into()];
        let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];

        let vecs = &[0, 1, 2, 3, 4];
        let permuts = sampled_perms(vecs);

        let expected = vec![
            (1, vec![(1, vec![4, 10])]),
            (2, vec![(2, vec![4, 10])]),
            (3, vec![(3, vec![4, 10])]),
            (4, vec![(4, vec![4, 10]), (4, vec![5, 5])]),
        ];

        let time_interval = TimeInterval::new(1, TS::new(2));
        for rhs in permuts.clone() {
            for lhs in permuts.clone() {
                test_negative_since_property(
                    data_lhs.clone(),
                    data_rhs.clone(),
                    lhs_attrs.clone(),
                    rhs_attrs.clone(),
                    times.clone(),
                    expected.clone(),
                    rhs.clone(),
                    lhs.clone(),
                    time_interval,
                );
            }
        }
    }

    fn test_negative_since_property(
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
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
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

                let output = lhs_stream
                    .distribute(
                        LHS,
                        Temporal,
                        DistributeOperatorType::Other,
                        &lhs_attrs,
                        &rhs_attrs,
                    )
                    .neg_since(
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
                    .sink_costume(default_options());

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
        assert_eq!(expected_res, actual_res);
    }

    /// NOT SINCE [a,*): a key whose betas all wait for their window leaves the
    /// agenda once two visits in a row found it so, and returns when a
    /// timestamp reaches the opening (`state::wake`). A completion after each
    /// time point makes the activations follow the input. Keys: (1,10) holds
    /// from 4 until the A at 7; (2,20) is killed by the A at 3 before its
    /// window opens; (3,30) holds from 4 on, (3,31) from 9 on; (4,40)'s window
    /// opens after the trace. Late timestamps, facts before their timestamps
    /// and two workers give the same verdicts. Test builds check after every
    /// activation that a waiting key would place nothing (`check_waiting`).
    #[test]
    fn neg_since_a_inf_waiting_keys_return_when_their_window_opens() {
        use crate::operators::test_infrastructure::{run_scripted, ScriptStep, ScriptStep::*, ScriptedOperator};
        let facts = |tp: usize| -> Vec<ScriptStep> {
            match tp {
                0 => vec![Fact(0, vec![1, 10]), Fact(0, vec![2, 20]), Fact(0, vec![3, 30])],
                3 => vec![Left(3, vec![2, 20])],
                5 => vec![Fact(5, vec![3, 31])],
                7 => vec![Left(7, vec![1, 10])],
                8 => vec![Fact(8, vec![4, 40])],
                _ => vec![],
            }
        };
        let at = |tp: usize| [vec![Time(tp, tp)], facts(tp)].concat();
        let in_order: Vec<(ScriptStep, usize)> =
            (0..12).flat_map(|tp| [at(tp), vec![Complete(tp)]].concat()).map(|step| (step, 1)).collect();
        let late: Vec<(ScriptStep, usize)> = [0, 1, 2]
            .into_iter()
            .flat_map(at)
            .chain([Complete(2)])
            .chain([4, 3].into_iter().flat_map(at))
            .chain([Complete(4)])
            .chain([6, 8, 5].into_iter().flat_map(at))
            .chain([Complete(5), Complete(6)])
            .chain([10, 7, 9, 11].into_iter().flat_map(at))
            .chain([Complete(11)])
            .map(|step| (step, 1))
            .collect();
        // every fact before its time point's timestamp
        let facts_first: Vec<(ScriptStep, usize)> = (0..12)
            .flat_map(|tp| [facts(tp), vec![Time(tp, tp), Complete(tp)]].concat())
            .map(|step| (step, 1))
            .collect();
        let op = ScriptedOperator::NotSince(TimeInterval::new(4, TS::INFINITY));
        let attrs: Vec<String> = vec!["x".into(), "y".into()];
        let tuple = |x: i64, y: i64| vec![Int(x), Int(y)];
        let mut expected: Vec<(usize, Vec<Constant>)> = (4..7)
            .map(|tp| (tp, tuple(1, 10)))
            .chain((4..12).map(|tp| (tp, tuple(3, 30))))
            .chain((9..12).map(|tp| (tp, tuple(3, 31))))
            .collect();
        expected.sort();
        assert_eq!(run_scripted(op, attrs.clone(), in_order, 1).unwrap(), expected, "in order");
        for workers in [1, 2] {
            assert_eq!(run_scripted(op, attrs.clone(), late.clone(), workers).unwrap(), expected, "late, {workers} workers");
            assert_eq!(run_scripted(op, attrs.clone(), facts_first.clone(), workers).unwrap(), expected, "facts first, {workers} workers");
        }
    }
}
