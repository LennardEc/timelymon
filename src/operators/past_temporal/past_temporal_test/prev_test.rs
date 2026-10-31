#[cfg(test)]
mod test {
    use std::collections::HashMap;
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
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
        TransmissionRange, TransmissionType, Valuation,
    };
    use crate::TS;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};

    #[test]
    fn prev_test_property_special() {
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(10, vec![1, 2])],
            vec![StreamData::M(20, true)],
            vec![StreamData::D(30, vec![2, 3])],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40)];

        let vecs = &[0, 1, 2, 3, 4];
        let permutations = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permutations.clone() {
            test_prev_special_case(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::M(20, true)],
            vec![StreamData::M(30, true)],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![];

        for rhs in permutations.clone() {
            test_prev_special_case(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::M(10, true)],
            vec![StreamData::D(20, vec![1, 2])],
            vec![StreamData::M(30, true)],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![(3, vec![(30, vec![1, 2])])];

        for rhs in permutations.clone() {
            test_prev_special_case(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::D(0, vec![1, 2])],
            vec![StreamData::M(10, true)],
            vec![StreamData::M(20, true)],
            vec![StreamData::M(30, true)],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![(1, vec![(10, vec![1, 2])])];

        for rhs in permutations.clone() {
            test_prev_special_case(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }
    }

    #[test]
    fn make_prev_special_fail() {
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(10, vec![1, 2])],
            vec![StreamData::M(20, true)],
            vec![StreamData::D(30, vec![2, 3])],
            vec![StreamData::M(40, true)],
        ];

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40)];

        let vecs = &[0, 1, 2, 3, 4];
        let permutations = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        for rhs in permutations.clone() {
            test_prev_special_case(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
            );
        }
    }

    #[test]
    fn prev_test() {
        let seeds = test_seeds!();
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(10, vec![1, 2])],
            vec![StreamData::M(20, true)],
            vec![StreamData::D(30, vec![2, 3])],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(10));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];
        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(10, TS::new(10));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let expected = vec![];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];
        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(0));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1, 2])],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![2, 3])],
            vec![StreamData::D(4, vec![2, 3])],
        ];

        let expected = vec![(2, vec![(2, vec![1, 2])]), (4, vec![(4, vec![2, 3])])];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(40));
        for _x in 0..NUMBER_OF_ROUNDS {
            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                seeds.shuffled(),
                time_interval.clone(),
            );

            test_prev_reordered(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                ArrivalOrder::Reverse,
                time_interval.clone(),
            );
        }
    }

    #[test]
    fn prev_test_property() {
        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(10, vec![1, 2])],
            vec![StreamData::M(20, true)],
            vec![StreamData::D(30, vec![2, 3])],
            vec![StreamData::D(40, vec![2, 3])],
        ];

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];

        let vecs = &[0, 1, 2, 3, 4];
        let permutations = sampled_perms(vecs);

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(10));
        for rhs in permutations.clone() {
            test_prev_property(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
                time_interval.clone(),
            );
        }

        let expected = vec![(2, vec![(20, vec![1, 2])]), (4, vec![(40, vec![2, 3])])];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(10));
        for rhs in permutations.clone() {
            test_prev_property(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
                time_interval.clone(),
            );
        }

        let expected = vec![];

        let times = vec![(0, 0), (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)];

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(0));
        for rhs in permutations.clone() {
            test_prev_property(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
                time_interval.clone(),
            );
        }

        let data_lhs = vec![
            vec![StreamData::M(0, true)],
            vec![StreamData::D(1, vec![1, 2])],
            vec![StreamData::M(2, true)],
            vec![StreamData::D(3, vec![2, 3])],
            vec![StreamData::D(4, vec![2, 3])],
        ];

        let expected = vec![(2, vec![(2, vec![1, 2])]), (4, vec![(4, vec![2, 3])])];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let lhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
        let time_interval = TimeInterval::new(0, TS::new(40));
        for rhs in permutations.clone() {
            test_prev_property(
                data_lhs.clone(),
                lhs_attrs.clone(),
                times.clone(),
                expected.clone(),
                rhs.clone(),
                time_interval.clone(),
            );
        }
    }

    fn test_prev_special_case(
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
            let ((mut lhs_input, cap_lhs), (mut time_input, time_cap), _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input();

                    let output = lhs_stream
                        .distribute(
                            RHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &vec![],
                        )
                        .prev(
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

            for round in 0usize..data_lhs.len() {
                if worker.index() == 0 {
                    let new_index = new_order[round];
                    let org_tp = times[new_index].0;

                    time_input
                        .activate()
                        .session(&time_cap.delayed(&TimePoint(new_index)))
                        .give_container(&mut vec![times[new_index].1]);

                    let tmp_cap = cap_lhs.delayed(&TimePoint(org_tp));
                    if let Some(x) = data_lhs.get(new_index) {
                        x.iter().for_each(|data| {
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

    fn test_prev_reordered(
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

                    let output = lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &vec![],
                        )
                        .prev(
                            time_stream.broadcast(),
                            &lhs_attrs,
                            time_interval,
                            default_options(),
                        )
                        .1
                        .sink_costume(default_options());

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
                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(new_index)))
                            .give(times[new_index].1);
                        let prod = org_tp.clone();
                        let tmp_cap = cap_lhs.delayed(&TimePoint(prod));
                        data_lhs.get(new_index).unwrap().iter().for_each(|data| {
                            if let StreamData::D(_ts, data) = data {
                                let event: Vec<Constant> =
                                    data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                                lhs_input
                                    .activate()
                                    .session(&tmp_cap.clone())
                                    .give((event, vec![TransmissionRange::Single(org_tp)]));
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

    fn test_prev_property(
        data_lhs: Vec<Vec<StreamData>>,
        lhs_attrs: Vec<String>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
        new_order: Vec<usize>,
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

                    let output = lhs_stream
                        .distribute(
                            LHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &lhs_attrs,
                            &vec![],
                        )
                        .prev(
                            time_stream.broadcast(),
                            &lhs_attrs,
                            time_interval,
                            default_options(),
                        )
                        .1
                        .sink_costume(default_options());

                    let (probe, output) = output.probe();
                    output.capture_into(send);
                    (lhs_input, time_input, probe)
                });

            // give a list of pairs tp -> ts
            let max_length = data_lhs.len();
            for round in 0usize..max_length {
                if worker.index() == 0 {
                    if round < data_lhs.len() {
                        // let get new index and original time point
                        let new_index = new_order[round];
                        let org_tp = times[new_index].0;

                        time_input
                            .activate()
                            .session(&cap_time.delayed(&TimePoint(new_index)))
                            .give(times[new_index].1);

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
        print_operator_result_t(&expected_res);
        println!("\nActual:");
        print_operator_result_t(&actual_res);

        assert_eq!(expected_res, actual_res);
    }

    /// PREVIOUS off the LETPAST cycle gives up its output at t only once the
    /// input is settled at t - 1 and the time input at t, which gives t its
    /// timestamp or settles it without one. Here 0 is settled, with A at 0,
    /// while 1 is still live on the time input; then 1's timestamp arrives and
    /// PREVIOUS [0,2] gives its verdict at 1, in a batch whose time covers 1.
    /// Before, the owed set gave up 1 as soon as 0 was settled, and the
    /// verdict went out relabelled to 2; above one worker a consumer could
    /// settle 1 before it arrived.
    #[test]
    fn previous_owes_a_time_point_until_the_time_input_settles_it() {
        use crate::types::TransmissionRange::Single;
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
                    .prev(time_stream.broadcast(), &attrs, TimeInterval::new(0, TS::new(2)), default_options())
                    .1
                    .capture_into(send);
                (data_input, time_input)
            });
            let mut data = cap_data;
            let mut clock = cap_time;
            time_in.activate().session(&clock.delayed(&TimePoint(0))).give(0usize);
            data_in.activate().session(&data.delayed(&TimePoint(0))).give((vec![Int(1), Int(2)], vec![Single(0)]));
            // 0 is settled on both inputs; 1 is live on the time input.
            clock.downgrade(&TDataTime::open(1));
            data.downgrade(&TDataTime::open(1));
            for _ in 0..3 {
                worker.step();
            }
            time_in.activate().session(&clock.delayed(&TimePoint(1))).give(1usize);
            clock.downgrade(&TDataTime::open(2));
            for _ in 0..3 {
                worker.step();
            }
            drop(data);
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
        assert_eq!(got, BTreeSet::from([(1, vec![Int(1), Int(2)])]), "verdicts of PREVIOUS [0,2]");
    }
}
