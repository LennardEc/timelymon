#[cfg(test)]
mod gc_and_emit_test {
    use crate::operators::relational::relational_operators::RelationalOperators;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TDataTime::TimePoint;
    use crate::types::TransmissionRange::Single;
    use crate::types::{default_options, flatten_transmission_ranges, TDataTime, TransmissionType};
    use std::collections::HashMap;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::{Capture};

    // R10 guard: verdicts released by the beta-frontier unpark path of
    // anti_join over the paired store must be timestamped at the minimal time-point of
    // their payload (the sibling anti_join convention, capability.delayed),
    // not at the operator capability's current time. Downstream per-tp GC
    // (e.g. cross_product's) reasons from the invariant "a message's timely
    // time is the minimum tp of its payload"; emitting at the raw capability
    // keeps the invariant only accidentally and stamps verdicts with an
    // unrelated earlier time.
    #[test]
    fn anti_join_paired_unparked_verdicts_carry_min_tp_time() {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut lhs_input, mut rhs_input) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (lhs_input, lhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let (rhs_input, rhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let (_, output) = lhs_stream.anti_join(
                    rhs_stream,
                    &vec!["x".into(), "y".into()],
                    &vec!["x".into(), "y".into()],
                    default_options(),
                );
                output.capture_into(send);
                (lhs_input, rhs_input)
            });

            // Alphas at tps 5 and 9 arrive while the rhs frontier is still at
            // 0: both are parked awaiting beta knowledge.
            lhs_input.advance_to(TimePoint(5));
            lhs_input.send((vec![Int(2), Int(2)], vec![Single(5), Single(9)]));
            lhs_input.advance_to(TimePoint(10));
            for _ in 0..8 {
                worker.step();
            }

            // First unpark wave: the rhs frontier passes tp 5 only.
            rhs_input.advance_to(TimePoint(7));
            for _ in 0..8 {
                worker.step();
            }

            // Second unpark wave: the rhs frontier passes tp 9.
            rhs_input.advance_to(TimePoint(12));
            for _ in 0..8 {
                worker.step();
            }

            lhs_input.close();
            rhs_input.close();
        })
        .unwrap();

        let mut emitted_tps = Vec::new();
        for event in recv {
            if let Event::Messages(time, data) = event {
                for (val, ranges) in data {
                    assert_eq!(val, vec![Int(2), Int(2)]);
                    let minimal = ranges.iter().map(|r| r.start()).min().unwrap();
                    assert_eq!(
                        time,
                        TimePoint(minimal),
                        "unparked verdict batch {:?} must be timestamped at its minimal tp, got {:?}",
                        ranges,
                        time
                    );
                    emitted_tps.extend(flatten_transmission_ranges(ranges));
                }
            }
        }
        emitted_tps.sort_unstable();
        emitted_tps.dedup();
        assert_eq!(emitted_tps, vec![5, 9]);
    }

    // cross_product GC regression: the per-tp stashes are collected strictly
    // below min(lhs frontier, rhs frontier); the entry AT that bound must
    // survive, because the other side can still deliver data at exactly the
    // frontier. An off-by-one (retain `> bound`) or a wrong bound (max, or
    // a single frontier) silently loses the tp-3 verdict here.
    #[test]
    fn cross_product_gc_keeps_boundary_tp_alive() {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut lhs_input, mut rhs_input) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (lhs_input, lhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let (rhs_input, rhs_stream) = crate::operators::test_infrastructure::new_test_input::<TransmissionType>(&scope);
                let (_, output) = lhs_stream.cross_product(
                    rhs_stream,
                    &vec!["a".into(), "b".into()],
                    &vec!["c".into(), "d".into()],
                );
                output.capture_into(send);
                (lhs_input, rhs_input)
            });

            // tp 0: both sides present, verdict at 0.
            lhs_input.send((vec![Int(1), Int(11)], vec![Single(0)]));
            rhs_input.send((vec![Int(5), Int(15)], vec![Single(0)]));
            lhs_input.advance_to(TimePoint(1));
            rhs_input.advance_to(TimePoint(1));
            for _ in 0..8 {
                worker.step();
            }

            // lhs stores tp 3 and races ahead to 4; the rhs frontier moves to
            // 3. GC bound = min(4, 3) = 3: the tp-0 entries are collected, the
            // lhs entry AT 3 must stay.
            lhs_input.advance_to(TimePoint(3));
            lhs_input.send((vec![Int(2), Int(12)], vec![Single(3)]));
            lhs_input.advance_to(TimePoint(4));
            rhs_input.advance_to(TimePoint(3));
            for _ in 0..8 {
                worker.step();
            }

            // The rhs partner for tp 3 arrives after that cleanup round.
            rhs_input.send((vec![Int(6), Int(16)], vec![Single(3)]));
            rhs_input.advance_to(TimePoint(4));
            for _ in 0..8 {
                worker.step();
            }

            lhs_input.close();
            rhs_input.close();
        })
        .unwrap();

        let mut per_tp: HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, ranges) in data {
                    for tp in flatten_transmission_ranges(ranges) {
                        per_tp.entry(tp).or_insert_with(Vec::new).push(val.clone());
                    }
                }
            }
        }
        assert_eq!(
            per_tp.get(&0),
            Some(&vec![vec![Int(1), Int(11), Int(5), Int(15)]]),
            "tp-0 cross pair missing"
        );
        assert_eq!(
            per_tp.get(&3),
            Some(&vec![vec![Int(2), Int(12), Int(6), Int(16)]]),
            "tp-3 cross pair lost: the boundary entry was garbage-collected"
        );
        assert_eq!(per_tp.len(), 2);
    }
}
