#[cfg(test)]
mod test {
    //! The UNTIL aggregation over a finite window at the end of input: when
    //! every input has lost its open element and a time point below is still
    //! live (the last facts are still on their way to this worker), a verdict
    //! whose window has closed goes out before the output frontier passes its
    //! time point, never after it.
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::Capture;
    use timely::progress::frontier::MutableAntichain;
    use timely::progress::Timestamp;

    use crate::operators::future_temporal::future_operators::FutureOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TimeInterval;
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::TransmissionRange::Single;
    use crate::types::{default_options, flatten_transmission_ranges, TDataTime, TransmissionType, Valuation};
    use crate::TS;

    /// The input that keeps time point 0 live after the others have closed.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Held {
        Time,
        Lhs,
        Rhs,
    }

    /// `z <- SUM x; y (B(x,y) UNTIL [2,6] A(x,y))` on tp 0 (ts 0), tp 1 (ts 1,
    /// B(1,1)), tp 2 (ts 3, A(1,1)) and tp 3 (ts 10, no fact). The only
    /// verdict is (1,1) at tp 1. Every input but `held` closes, `held` keeps a
    /// bounded capability at tp 0 (no input has an open element), the
    /// operator runs, and only then does `held` get its tp-0 message (a fact
    /// of another group, or tp 0's timestamp) and close.
    fn run(held: Held) -> Vec<Event<TDataTime, Vec<TransmissionType>>> {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let attrs: Vec<String> = vec!["x".into(), "y".into()];
            let group: Vec<String> = vec!["y".into()];
            let ((mut lhs_in, cap_lhs), (mut rhs_in, cap_rhs), (mut time_in, cap_time)) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (lhs_input, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let (rhs_input, rhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    lhs_stream
                        .distribute_agg(LHS, &attrs, &attrs, &group)
                        .until_agg(
                            rhs_stream.distribute_agg(RHS, &attrs, &attrs, &group),
                            time_stream.broadcast(),
                            &attrs,
                            &attrs,
                            TimeInterval::new(2, TS::FINITE(6)),
                            default_options(),
                            AggFunc::Sum,
                            "z".into(),
                            "x".into(),
                            group.clone(),
                        )
                        .1
                        .capture_into(send);
                    (lhs_input, rhs_input, time_input)
                });
            let held_cap = match held {
                Held::Time => cap_time.delayed(&TimePoint(0)),
                Held::Lhs => cap_lhs.delayed(&TimePoint(0)),
                Held::Rhs => cap_rhs.delayed(&TimePoint(0)),
            };
            for (tp, ts) in [(0usize, 0usize), (1, 1), (2, 3), (3, 10)] {
                if tp == 0 && held == Held::Time {
                    continue;
                }
                time_in.activate().session(&cap_time.delayed(&TimePoint(tp))).give(ts);
            }
            lhs_in
                .activate()
                .session(&cap_lhs.delayed(&TimePoint(1)))
                .give((vec![Int(1), Int(1)], vec![Single(1)]));
            rhs_in
                .activate()
                .session(&cap_rhs.delayed(&TimePoint(2)))
                .give((vec![Int(1), Int(1)], vec![Single(2)]));
            drop((cap_time, cap_lhs, cap_rhs));
            for _ in 0..8 {
                worker.step();
            }
            let late_fact = (vec![Int(10), Int(2)], vec![Single(0)]);
            match held {
                Held::Time => time_in.activate().session(&held_cap).give(0),
                Held::Lhs => lhs_in.activate().session(&held_cap).give(late_fact),
                Held::Rhs => rhs_in.activate().session(&held_cap).give(late_fact),
            }
            drop(held_cap);
        })
        .unwrap();
        recv.into_iter().collect()
    }

    /// Replays the captured output: every verdict with its time point, the
    /// verdicts that arrived after the frontier had passed their time point,
    /// and whether the frontier ever passed tp 1 while tp 0 was still live.
    fn replay(
        events: Vec<Event<TDataTime, Vec<TransmissionType>>>,
    ) -> (Vec<(usize, Valuation)>, Vec<(usize, Valuation)>, bool) {
        fn live(frontier: &MutableAntichain<TDataTime>, tp: usize) -> bool {
            frontier
                .frontier()
                .iter()
                .any(|t| t.bounds().is_some_and(|(lo, hi)| lo <= tp && tp <= hi))
        }
        let mut frontier = MutableAntichain::from_elem(TDataTime::minimum());
        let (mut all, mut late, mut passed_one) = (Vec::new(), Vec::new(), false);
        for event in events {
            match event {
                Event::Progress(updates) => {
                    frontier.update_iter(updates);
                    passed_one |= live(&frontier, 0) && !live(&frontier, 1);
                }
                Event::Messages(_, data) => {
                    for (val, tps) in data {
                        for tp in flatten_transmission_ranges(tps) {
                            if !live(&frontier, tp) {
                                late.push((tp, val.clone()));
                            }
                            all.push((tp, val.clone()));
                        }
                    }
                }
            }
        }
        (all, late, passed_one)
    }

    fn check(held: Held) {
        let (all, late, passed_one) = replay(run(held));
        assert_eq!(all, vec![(1, vec![Int(1), Int(1)])], "held {held:?}: the verdicts");
        assert!(late.is_empty(), "held {held:?}: verdicts after the frontier passed them: {late:?}");
        // The case is the one where the output frontier passes tp 1 while
        // tp 0 is live; if this fails, the operator holds tp 1 until the end
        // of input and the test no longer covers that state.
        assert!(passed_one, "held {held:?}: the frontier never passed tp 1 while tp 0 was live");
    }

    #[test]
    fn until_agg_emits_before_the_frontier_passes_rhs_held() {
        check(Held::Rhs);
    }

    #[test]
    fn until_agg_emits_before_the_frontier_passes_lhs_held() {
        check(Held::Lhs);
    }

    #[test]
    fn until_agg_emits_before_the_frontier_passes_time_held() {
        check(Held::Time);
    }
}
