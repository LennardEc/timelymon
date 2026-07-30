#[cfg(test)]
mod test {
    use crate::operators::non_temporal_shared_functions::get_wanted_indices;
    use crate::operators::quantifiers::quantifier_operator::QuantifierOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::operators::test_infrastructure::{
        print_operator_result_t, sort_operator_result, NUM_WORKERS,
    };
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TDataTime::TimePoint;
    use crate::types::TransmissionRange::Single;
    use crate::types::{
        default_options, flatten_transmission_ranges, TDataTime, TransmissionType, Valuation,
    };
    use std::collections::HashMap;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::{Capture, Probe};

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
                let (_time_input, _time_stream) = crate::operators::test_infrastructure::new_test_input::<usize>(&scope);
                let (input, stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let output = stream
                    .projection(&attrs, &unwanted_attrs)
                    .1
                    .sink_costume(default_options());

                let (probe, output) = output.probe();
                output.capture_into(send);

                (input, probe)
            });

            for round in 0usize..data.len() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|tuple| {
                        let (ts, tup) = tuple.clone();
                        let event: Vec<Constant> =
                            tup.iter().cloned().map(|arg| Int(arg as i64)).collect();
                        input.send((event, vec![Single(ts)]));
                    });
                }

                input.advance_to(TimePoint(times[round].0));
                worker.step_while(|| crate::operators::test_infrastructure::probe_live_below(&probe, input.tp()));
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

        let mut expected_res = expected
            .into_iter()
            .map(|(timepoint, tuples)| {
                // process tuples
                let mut tmp_vec_in = vec![];
                for tup in tuples.iter() {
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
