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

    /// An input frontier from its live bounds: `(lo, usize::MAX)` is the open
    /// tail at `lo`, `(t, t)` the single live time point `t`.
    fn frontier(live: &[(usize, usize)]) -> timely::progress::Antichain<TDataTime> {
        let mut a = timely::progress::Antichain::new();
        for &(lo, hi) in live {
            a.insert(TDataTime::covering(lo, hi));
        }
        a
    }

    /// The store's clean-up under a straggler: time point 0 stays live in an
    /// island while 1, 2, ... settle. The keys whose history lies above the
    /// island are cleaned as their intervals settle, so the store stays
    /// bounded, and every output equals the one of a store that never
    /// forgets, including the straggler's own facts when they arrive.
    #[test]
    fn projection_store_cleans_above_a_live_island() {
        use crate::operators::quantifiers::quantifier_operator::ProjectionStore;
        use crate::types::TransmissionRange::Single;
        use std::collections::{BTreeMap, BTreeSet};

        let mut store = ProjectionStore::new();
        let mut seen: BTreeMap<Valuation, BTreeSet<usize>> = BTreeMap::new();
        let mut check = |store: &mut ProjectionStore, key: i64, ranges: Vec<crate::types::TransmissionRange>| {
            let key = vec![Int(key)];
            let tps: BTreeSet<usize> = ranges.iter().cloned().flat_map(|r| r.into_iter()).collect();
            let got: BTreeSet<usize> = flatten_transmission_ranges(store.dedup(&key, ranges)).into_iter().collect();
            let known = seen.entry(key).or_default();
            let novel: BTreeSet<usize> = tps.difference(known).copied().collect();
            known.extend(tps);
            assert_eq!(got, novel);
        };
        let mut most = 0;
        for tp in 1..3_000usize {
            store.register_time(&TimePoint(tp));
            // a hot key at every time point, a fresh one sent twice, and one
            // that comes back after 5 time points
            check(&mut store, -1, vec![Single(tp)]);
            check(&mut store, tp as i64, vec![Single(tp)]);
            check(&mut store, tp as i64, vec![Single(tp)]);
            check(&mut store, 100_000 + (tp / 5) as i64, vec![Single(tp)]);
            store.clean(&[frontier(&[(0, 0), (tp + 1, usize::MAX)]).borrow()]);
            most = most.max(store.len());
        }
        assert!(most <= 4, "the store reached {most} keys");
        // the straggler's facts arrive, twice, among the history above it
        store.register_time(&TimePoint(0));
        for _ in 0..2 {
            check(&mut store, -1, vec![Single(0)]);
            check(&mut store, 7, vec![Single(0)]);
        }
        store.clean(&[frontier(&[(0, 0), (3_000, usize::MAX)]).borrow()]);
        assert!(store.len() <= 2);
        store.clean(&[frontier(&[]).borrow()]);
        assert_eq!(store.len(), 0);
    }

    /// A visit forgets only settled history: a value recorded at an island
    /// that settles and at a live time point keeps the live one, so a second
    /// fact there is no second verdict.
    #[test]
    fn projection_store_keeps_the_history_of_live_time_points() {
        use crate::operators::quantifiers::quantifier_operator::ProjectionStore;
        use crate::types::TransmissionRange::Single;

        let mut store = ProjectionStore::new();
        let key = vec![Int(9)];
        for tp in 1..=5 {
            store.register_time(&TimePoint(tp));
        }
        // 1 is an island, 5 lies under the tail
        assert_eq!(flatten_transmission_ranges(store.dedup(&key, vec![Single(1)])), vec![1]);
        assert_eq!(flatten_transmission_ranges(store.dedup(&key, vec![Single(5)])), vec![5]);
        store.clean(&[frontier(&[(1, 1), (5, usize::MAX)]).borrow()]);
        // the island settles: the key's first interval is due
        store.clean(&[frontier(&[(5, usize::MAX)]).borrow()]);
        assert_eq!(store.len(), 1);
        assert!(store.dedup(&key, vec![Single(5)]).is_empty());
        store.clean(&[frontier(&[(6, usize::MAX)]).borrow()]);
        assert_eq!(store.len(), 0);
    }

    /// The same through the operator: time point 0 is held live by a
    /// capability while the data above it streams through and settles, then
    /// the straggler's facts arrive. Every value appears once per time point,
    /// at exactly the time points of its facts.
    #[test]
    fn projection_verdicts_under_a_persistent_island() {
        use crate::types::TransmissionRange::Single;
        use std::collections::BTreeSet;
        use timely::dataflow::operators::vec::UnorderedInput;

        let horizon = 200usize;
        let straggler: Vec<(i64, i64)> = vec![(1, 7), (2, 9), (1, 8), (2, 10), (1, 7)];
        // two facts per projected value and time point
        let fact = |tp: usize, j: i64| -> (i64, i64) { ((tp as i64 + j / 2) % 7, j) };
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let straggler_w = straggler.clone();
        timely::execute(timely::Config::process(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (input, stream) = scope.new_unordered_input::<TransmissionType>();
                stream
                    .projection(&vec!["x".into(), "y".into()], &vec!["y".into()])
                    .1
                    .capture_into(send);
                (input.0, input.1)
            });
            let island = cap.delayed(&TimePoint(0));
            let mut tail = cap.delayed(&TDataTime::open(1));
            drop(cap);
            for tp in 1..horizon {
                // each value's two facts in separate batches, a step apart
                for half in 0..2 {
                    {
                        let at = tail.delayed(&TimePoint(tp));
                        let mut session = input.activate();
                        let mut session = session.session(&at);
                        for j in (0..4).filter(|j| j % 2 == half) {
                            let (x, y) = fact(tp, j);
                            session.give((vec![Int(x), Int(y)], vec![Single(tp)]));
                        }
                    }
                    worker.step();
                }
                tail = tail.delayed(&TDataTime::open(tp + 1));
                worker.step();
            }
            // in batches of two, with the island still live in between
            for part in straggler_w.chunks(2) {
                {
                    let mut session = input.activate();
                    let mut session = session.session(&island);
                    for (x, y) in part.iter() {
                        session.give((vec![Int(*x), Int(*y)], vec![Single(0)]));
                    }
                }
                for _ in 0..3 {
                    worker.step();
                }
            }
            drop(island);
            drop(tail);
            for _ in 0..4 {
                worker.step();
            }
        })
        .unwrap();

        let mut got: Vec<(usize, Valuation)> = Vec::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        got.push((tp, val.clone()));
                    }
                }
            }
        }
        let distinct: BTreeSet<(usize, Valuation)> = got.iter().cloned().collect();
        assert_eq!(got.len(), distinct.len(), "a value was projected twice at one time point");
        let mut expected: BTreeSet<(usize, Valuation)> = BTreeSet::new();
        for tp in 1..horizon {
            for j in 0..4 {
                expected.insert((tp, vec![Int(fact(tp, j).0)]));
            }
        }
        for (x, _) in straggler {
            expected.insert((0, vec![Int(x)]));
        }
        assert_eq!(distinct, expected);
    }
}
