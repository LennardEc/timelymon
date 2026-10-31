#[cfg(test)]
mod test {
    use crate::operators::filter::filters::FilterOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{print_operator_result_t, sort_operator_result};
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, TDataTime, TransmissionRange,
        TransmissionType, Valuation,
    };
    use std::collections::HashMap;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::{Capture, Probe};

    #[test]
    fn test_equality() {
        let schema = vec!["a".to_string(), "b".to_string()];
        let target = "b".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0, 0]), (0, vec![2, 2])],
            vec![(1, vec![1, 1]), (1, vec![3, 3])],
            vec![(2, vec![5, 5])],
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 0, 0]), (0, vec![2, 2, 2])]),
            (1, vec![(1, vec![1, 1, 1]), (1, vec![3, 3, 3])]),
            (2, vec![(2, vec![5, 5, 5])]),
        ];

        let times = vec![(0, 1), (1, 2), (2, 3)];

        test_equal(data, schema, target, new_var, times, exp);
    }

    #[test]
    fn test_equality1() {
        let schema = vec!["a".to_string()];
        let target = "a".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0]), (0, vec![2])],
            vec![(1, vec![1]), (1, vec![3])],
            vec![(2, vec![5])],
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 0]), (0, vec![2, 2])]),
            (1, vec![(1, vec![1, 1]), (1, vec![3, 3])]),
            (2, vec![(2, vec![5, 5])]),
        ];

        let times = vec![(0, 1), (1, 2), (2, 3)];

        test_equal(data, schema, target, new_var, times, exp);
    }

    #[test]
    fn test_equality2() {
        let schema = vec!["a".to_string(), "b".to_string()];
        let target = "a".to_string();
        let new_var = "c".to_string();

        let data = vec![
            vec![(0, vec![0, 1]), (0, vec![2, 3])],
            vec![(1, vec![1, 2]), (1, vec![3, 4])],
            vec![(2, vec![5, 6])],
        ];

        let exp = vec![
            (0, vec![(0, vec![0, 1, 0]), (0, vec![2, 3, 2])]),
            (1, vec![(1, vec![1, 2, 1]), (1, vec![3, 4, 3])]),
            (2, vec![(2, vec![5, 6, 5])]),
        ];

        let times = vec![(0, 1), (1, 2), (2, 3)];

        test_equal(data, schema, target, new_var, times, exp);
    }

    fn test_equal(
        data: Vec<Vec<(usize, Vec<i32>)>>,
        attrs: Vec<String>,
        target: String,
        new_attr: String,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<(usize, Vec<i32>)>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, _probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (_time_input, _time_stream) = crate::operators::test_infrastructure::new_test_input::<usize>(&scope);
                let (input, stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let output = stream
                    .equality(&attrs, &target, &new_attr)
                    .1
                    .sink_costume(default_options());

                let (probe, output) = output.probe();
                output.capture_into(send);
                (input, probe)
            });

            //let max_length = max(data_rhs.len(), data_lhs.len());
            for (round, _ts) in times.clone() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|(_, data)| {
                        let event: Vec<Constant> =
                            data.iter().cloned().map(|arg| Int(arg as i64)).collect();
                        input.send((event, vec![TransmissionRange::Single(round)]));
                    });
                }

                input.advance_to(TimePoint(round));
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
