#[cfg(test)]
mod tests {
    use crate::create_dataflow;
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree::Arg::Cst;
    use crate::parser::formula_syntax_tree::Arg::Var;
    use crate::types::TDataTime::TimePoint;
    use crate::types::Valuation;
    use crate::types::{flatten_transmission_ranges, TDataTime};
    use crate::Formula;
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use std::collections::HashSet;
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::UnorderedInput;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::Probe;
    use ::timely;

    use crate::operators::source::source::match_vars;
    use crate::parser::formula_parser::parse_formula_fact;
    use crate::parser::formula_syntax_tree::{build_conj, build_fact, build_once};
    use crate::types::default_options;
    use crate::TS;

    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::timeunits::TimeInterval;

    const NUM_WORKERS: usize = 2;
    /// A dataflow that has not completed by then never will: some operator
    /// holds a capability for ever. The runs here take milliseconds.
    const DATAFLOW_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);

    #[test]
    fn let_simple_same_vars() {
        let data = vec![
            vec!["P(5,2,5,42)"],
            vec!["P(5,2,2,42)"],
            vec!["P(5,2,2,20)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "LET P(a,b,c) = P(a,b,c,42) IN P(x,y,x)".to_string();
        let expected = vec![(0, vec![vec![Int(5), Int(2)]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_same_vars_anti_conj() {
        let data = vec![
            vec!["P(5,2,5,42)", "Q(5,3)"],
            vec!["P(5,2,5,42)", "Q(5,2)"],
            vec!["P(5,2,2,42)", "Q(5,2)"],
            vec!["P(5,2,2,20)", "Q(5,2)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "LET P(a,b,c) = P(a,b,c,42) IN P(x,y,x) AND NOT Q(x,y)".to_string();
        let expected = vec![(0, vec![vec![Int(5), Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists() {
        let data = vec![
            vec!["P(1, 2, 1, 1)"],
            vec!["P(1,0,1,1)"],
            vec!["P(5, 42, 5, 1)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "LET P(b) = EXISTS y. P(1,b,1,y) IN P(2)".to_string();
        let expected = vec![(0, vec![vec![]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_value() {
        let data = vec![vec!["P(42, 2)", "Q(3)"], vec!["P(1, 1)", "Q(0)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET P(x) = EXISTS y. P(x,y) IN P(42)".to_string();
        let expected = vec![(0, vec![vec![]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_report_example() {
        let data = vec![vec!["P(1, 2, 3, 1)"], vec!["P(2, 3, 1, 2)"]];

        let times = vec![(0, 0), (1, 1)];

        let policy = "LET S(a,b,c) = P(b,c,a,b) IN S(x,2,y)".to_string();
        let expected = vec![(1, vec![vec![Int(1), Int(3)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_report_example2() {
        let data = vec![vec!["P(4,2)"]];
        let times = vec![(0, 0)];
        let policy = "LET S(a,b) = P(b,a) IN S(2,y)".to_string();
        let expected = vec![(0, vec![vec![Int(4)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_value_and_var() {
        let data = vec![
            vec!["P(42, 2, 4)", "Q(2)"],
            vec!["P(42, 2, 4)", "Q(3)"],
            vec!["P(1, 1, 4)", "Q(0)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET P(a,b) = EXISTS z. P(a,b,z) IN P(42, x) AND Q(x)".to_string();
        let expected = vec![(0, vec![vec![Int(2)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_references() {
        let data = vec![
            vec!["P(42, 2)", "Q(3)"],
            vec!["P(1, 1)", "Q(0)"],
            vec!["P(42, 2)", "Q(42)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy =
            "LET P(x) = EXISTS y. P(x,y) IN P(42) AND LET P(x) = Q(x) AND NOT P(x) IN P(x)"
                .to_string();
        let expected = vec![(0, vec![vec![Int(3)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_shadowing() {
        let data = vec![
            vec!["P(0)", "Q(1,2)", "S(1)"],
            vec!["P(1)", "Q(1,3)", "S(1)"],
        ];
        let times = vec![(0, 0), (1, 1)];
        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN ONCE [0,2] (P(y) AND (LET P(y) = S(y) IN P(x)))".to_string();
        let expected = vec![(1, vec![vec![Int(1), Int(1)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_complex() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(8,9)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET S(y, z, x)=B(y,z) AND C(z,x) IN
                    LET T(a, b, c)=S(a,b,c) AND A(c,a) IN
                    T(y,z,x)"
            .to_string();
        let expected = vec![(0, vec![vec![Int(20), Int(1), Int(4)]])];

        // Check that the result matches the expected output
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_x_twice() {
        let data = vec![vec!["P(3,3,42)"], vec!["P(1,3,42)"], vec!["P(42,1,42)"]];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "LET P(x) = P(x,x,42) IN P(x)".to_string();
        let expected = vec![(0, vec![vec![Int(3)]])];
        //check that both return the same result
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_used_twice() {
        let data = vec![vec!["P(5,3,2)"], vec!["P(20,42,4)"], vec!["P(20,4,42)"]];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "LET P(a,b) = EXISTS z.P(a,b,z) IN P(x,y) AND NOT P(x,42)".to_string();

        let expected = vec![
            (0, vec![vec![Int(5), Int(3)]]),
            (2, vec![vec![Int(20), Int(4)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_in_context() {
        let data = vec![
            vec!["P(4,5)", "Q(4)"],
            vec!["P(4,5)", "Q(5)"],
            vec!["P(4,1)", "Q(4)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "Q(x) AND LET P(a) = P(a,5) IN P(x)".to_string();

        let expected = vec![(0, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn conj_and_let_simple_cross_product() {
        let data = vec![vec!["P(2)", "Q(1)"], vec!["P(0)", "Q(0)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "Q(x) AND (LET P(y) = P(y) IN P(y))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(2)]]),
            (1, vec![vec![Int(0), Int(0)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev2() {
        let data = vec![vec!["a(2)"], vec!["a(3)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy = "LETPAST rec(x) = PREVIOUS [1,1] (a(x) OR rec(x)) IN rec(x)".to_string();
        let expected = vec![(1, vec![vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev() {
        let data = vec![vec!["a(2)", "b(2)"], vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy =
            "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)".to_string();
        let expected = vec![(0, vec![vec![Int(2)]]), (2, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_almost_same_1() {
        let data = vec![vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN rec(x) AND b(x)".to_string();
        let expected = vec![(1, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    /// The same at ONE worker, where the schedule is fixed. When the time input
    /// closed, the source still held exact capabilities that reach the loop's
    /// `ONCE[1,10)` as feedback islands; it narrowed its capability to their
    /// reach `[1,2]`, then claimed `[1,2]` again from that capability's own
    /// reflection on its feedback input and never completed. At two workers
    /// the same happened whenever progress timing left the reflection unmasked.
    #[test]
    fn let_past_prev_almost_same_1_one_worker() {
        let data = vec![vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN rec(x) AND b(x)".to_string();
        let expected = vec![(1, vec![vec![Int(4)]])];
        test_dataflow_unordered_on(1, policy, data, times, expected);
    }
    #[test]
    fn let_past_prev_almost_same_2() {
        let data = vec![vec!["a(4)"], vec!["b(4)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy =
            "LETPAST rec(x) = EVENTUALLY [0,*) a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)"
                .to_string();
        let expected = vec![(1, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand() {
        let data = vec![
            vec!["a(4)"],
            vec!["b(4)"],
            vec!["a(9)"],
            vec!["b(4)"],
            vec!["a(10)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (1, vec![vec![Int(4)]]),
            (2, vec![vec![Int(4)], vec![Int(9)]]),
            (3, vec![vec![Int(4)], vec![Int(9)]]),
            (4, vec![vec![Int(4)], vec![Int(9)], vec![Int(10)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand2() {
        let data = vec![vec!["a(10)"], vec!["a(20)"], vec!["b(5)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS[0,*) rec(x) IN rec(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(10)]]),
            (1, vec![vec![Int(10)], vec![Int(20)]]),
            (2, vec![vec![Int(10)], vec![Int(20)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand3() {
        let data = vec![vec!["a(10)", "b(50)"], vec!["a(20)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy =
            "LETPAST rec(x,y) = (a(x) AND b(y)) OR PREVIOUS[0,*) rec(x,y) IN rec(x,y)".to_string();
        let expected = vec![
            (0, vec![vec![Int(10), Int(50)]]),
            (1, vec![vec![Int(10), Int(50)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn cross_understand() {
        let data = vec![vec!["a(10)", "b(50)"], vec!["a(20)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy = "a(x) AND b(y)".to_string();
        let expected = vec![(0, vec![vec![Int(10), Int(50)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_almost_same_more_data2() {
        let data = vec![
            vec!["b(1)", "b(8)"],
            vec!["a(4)", "a(7)", "a(9)"],
            vec!["b(4)", "b(9)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy =
            "LETPAST rec(x) = (a(x) OR PREVIOUS [0,*) rec(x)) IN rec(x) AND b(x)".to_string();
        let expected = vec![(2, vec![vec![Int(4)], vec![Int(9)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_tainted_inspired() {
        let data = vec![vec!["a(2)"], vec!["b(5)"], vec!["b(2)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy =
            "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)".to_string();

        println!("parsed policy: {:?}", parse_formula(&policy));
        let expected = vec![(2, vec![vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_simple() {
        let data = vec![vec!["a(3)"], vec!["a(2)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy = "LETPAST rec() = a(2) OR PREVIOUS [1,1] rec() IN rec()".to_string();
        let expected = vec![(1, vec![vec![]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_no_data() {
        let data = vec![];

        let times = vec![(0, 0)];
        let policy =
            "LETPAST rec(x) = a(x) OR PREVIOUS [1,1] rec(x) IN rec(x) AND b(x)".to_string();
        let expected = vec![];
        test_dataflow_unordered(policy, data, times, expected);
    }

    // LETPAST regression traces, one entry per time point, ts = tp. T1: two
    // deposits; T2 adds stop events; T3 adds keep events.
    fn letpast_t1() -> Vec<Vec<&'static str>> {
        vec![
            vec!["dep(1,5)"],
            vec!["tick()"],
            vec!["dep(1,3)"],
            vec!["tick()"],
            vec!["tick()"],
            vec!["tick()"],
            vec!["tick()"],
        ]
    }

    fn letpast_t2() -> Vec<Vec<&'static str>> {
        vec![
            vec!["dep(1,5)", "stop(9,9)"],
            vec!["tick()"],
            vec!["dep(1,3)"],
            vec!["stop(1,5)"],
            vec!["tick()"],
            vec!["tick()"],
        ]
    }

    fn letpast_t3() -> Vec<Vec<&'static str>> {
        vec![
            vec!["dep(1,5)", "keep(1)"],
            vec!["keep(1)"],
            vec!["dep(1,3)", "keep(1)"],
            vec!["tick()"],
            vec!["keep(1)"],
        ]
    }

    /// Runs `policy` on `trace` in order at 1 and 4 workers and reversed at 4
    /// workers, and compares the exact verdict multiset (duplicates count) with
    /// `expected`, which VeriMon gives on the same trace. A run that does not
    /// complete within `DATAFLOW_DEADLINE` fails the test instead of hanging it.
    fn assert_letpast(policy: &str, trace: Vec<Vec<&'static str>>, expected: &[(usize, &[i64])]) {
        let n = trace.len();
        let times: Vec<(usize, usize)> = (0..n).map(|tp| (tp, tp)).collect();
        let mut expected: Vec<(usize, Valuation)> = expected
            .iter()
            .map(|(tp, tuple)| (*tp, tuple.iter().map(|v| Int(*v)).collect()))
            .collect();
        expected.sort();
        for (workers, order) in [(1usize, in_order(n)), (4, in_order(n)), (4, reversed(n))] {
            let (send, recv) = std::sync::mpsc::channel();
            let (run_policy, run_trace, run_times) = (policy.to_string(), trace.clone(), times.clone());
            let run = std::thread::spawn(move || {
                send.send(run_dataflow_multiset(run_policy, run_trace, run_times, workers, order))
                    .ok();
            });
            let res = match recv.recv_timeout(DATAFLOW_DEADLINE) {
                Ok(res) => res,
                // The run panicked: raise its panic here.
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    std::panic::resume_unwind(run.join().unwrap_err())
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!(
                    "{policy} at {workers} workers did not complete within {DATAFLOW_DEADLINE:?}"
                ),
            };
            assert_eq!(res, expected, "{} at {} workers", policy, workers);
        }
    }

    // A join whose partner binds only some of the recursion's columns, in
    // both operand orders.
    #[test]
    fn let_past_join_partner_binds_a_subset() {
        let expected: &[(usize, &[i64])] = &[(0, &[1, 5]), (1, &[1, 5]), (2, &[1, 3]), (2, &[1, 5])];
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND keep(u)) IN r(u,a)",
            letpast_t3(),
            expected,
        );
        assert_letpast(
            "LETPAST r(u,a) = (keep(u) AND (PREVIOUS [0,*) r(u,a))) OR dep(u,a) IN r(u,a)",
            letpast_t3(),
            expected,
        );
    }

    #[test]
    fn let_past_cross_product_and_projection_on_the_cycle() {
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND tick()) IN r(u,a)",
            letpast_t1(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (3, &[1, 3]),
                (4, &[1, 3]),
                (5, &[1, 3]),
                (6, &[1, 3]),
            ],
        );
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR (EXISTS b. ((PREVIOUS [0,*) r(u,b)) AND dep(u,a))) IN r(u,a)",
            letpast_t1(),
            &[(0, &[1, 5]), (2, &[1, 3])],
        );
    }

    // The definition uses a LET-bound predicate of the enclosing scope.
    #[test]
    fn let_past_over_a_let_alias() {
        let mut expected: Vec<(usize, &[i64])> = vec![(0, &[1, 5]), (1, &[1, 5])];
        for tp in 2..7 {
            expected.push((tp, &[1, 3]));
            expected.push((tp, &[1, 5]));
        }
        assert_letpast(
            "LET q(u,a) = dep(u,a) IN LETPAST r(u,a) = q(u,a) OR (PREVIOUS [0,*) r(u,a)) IN r(u,a)",
            letpast_t1(),
            &expected,
        );
    }

    #[test]
    fn let_past_without_base_case_is_empty() {
        assert_letpast("LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u)", letpast_t1(), &[]);
    }

    // A fused aggregation guarding the recursion (ONCE or SINCE with a > 0).
    // With ts = tp, ONCE [1,1] is PREVIOUS: the balance of tp - 1 plus the
    // deposit of tp - 1.
    #[test]
    fn let_past_fused_aggregation_guard() {
        let expected: &[(usize, &[i64])] = &[
            (1, &[1, 5]),
            (2, &[1, 5]),
            (3, &[1, 8]),
            (4, &[1, 8]),
            (5, &[1, 8]),
            (6, &[1, 8]),
        ];
        assert_letpast(
            "LETPAST bal(u,s) = s <- SUM a; u ONCE[1,1] (dep(u,a) OR bal(u,a)) IN bal(u,s)",
            letpast_t1(),
            expected,
        );
        assert_letpast(
            "LETPAST bal(u,s) = s <- SUM a; u (TRUE SINCE[1,1] (dep(u,a) OR bal(u,a))) IN bal(u,s)",
            letpast_t1(),
            expected,
        );
    }

    // A fused SINCE aggregation whose left operand reads the recursion behind
    // a PREVIOUS.
    #[test]
    fn let_past_fused_since_aggregation_recursion_in_lhs() {
        let mut expected: Vec<(usize, &[i64])> = vec![(0, &[1, 1]), (1, &[1, 1])];
        for tp in 2..7 {
            expected.push((tp, &[1, 2]));
        }
        assert_letpast(
            "LETPAST c(u,n) = n <- CNT a; u ((EXISTS m. PREVIOUS [0,*) c(u,m)) SINCE [0,*) dep(u,a)) IN c(u,n)",
            letpast_t1(),
            &expected,
        );
    }

    // AND NOT on the cycle: the recursion on the positive side or on the
    // negated side.
    #[test]
    fn let_past_anti_join_on_the_cycle() {
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND NOT stop(u,a)) IN r(u,a)",
            letpast_t2(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (2, &[1, 5]),
                (3, &[1, 3]),
                (4, &[1, 3]),
                (5, &[1, 3]),
            ],
        );
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) AND NOT (PREVIOUS [0,*) r(u,a)) IN r(u,a)",
            letpast_t2(),
            &[(0, &[1, 5]), (2, &[1, 3])],
        );
    }

    // More anti-joins on the cycle: a negated side that binds fewer
    // variables, a ONCE guard, and the anti-join inside the guard.
    #[test]
    fn let_past_anti_join_variants_on_the_cycle() {
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND NOT keep(u)) IN r(u,a)",
            letpast_t3(),
            &[(0, &[1, 5]), (2, &[1, 3]), (3, &[1, 3])],
        );
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((ONCE [1,2] r(u,a)) AND NOT stop(u,a)) IN r(u,a)",
            letpast_t2(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (2, &[1, 5]),
                (3, &[1, 3]),
                (4, &[1, 3]),
                (4, &[1, 5]),
                (5, &[1, 3]),
                (5, &[1, 5]),
            ],
        );
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR (PREVIOUS [0,*) (r(u,a) AND NOT stop(u,a))) IN r(u,a)",
            letpast_t2(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (2, &[1, 5]),
                (3, &[1, 3]),
                (3, &[1, 5]),
                (4, &[1, 3]),
                (5, &[1, 3]),
            ],
        );
    }

    // SINCE whose left operand reads the recursion behind a PREVIOUS.
    #[test]
    fn let_past_since_recursion_in_lhs() {
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) SINCE [0,3] dep(u,a)) IN r(u,a)",
            letpast_t1(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (2, &[1, 5]),
                (3, &[1, 3]),
                (3, &[1, 5]),
                (4, &[1, 3]),
                (5, &[1, 3]),
            ],
        );
        let mut expected: Vec<(usize, &[i64])> = vec![(0, &[1, 5]), (1, &[1, 5])];
        for tp in 2..7 {
            expected.push((tp, &[1, 3]));
            expected.push((tp, &[1, 5]));
        }
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) SINCE [0,*) dep(u,a)) IN r(u,a)",
            letpast_t1(),
            &expected,
        );
    }

    // NOT SINCE with the recursion in its right operand, the operator itself
    // being the guard, and in its left operand behind a PREVIOUS. Over [0,*)
    // the left operand stays in the owed tail, which climbs one time point
    // per trip round the loop until the time domain's ceiling stops it.
    #[test]
    fn let_past_negated_since_on_the_cycle() {
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((NOT stop(u,a)) SINCE [1,*) r(u,a)) IN r(u,a)",
            letpast_t2(),
            &[
                (0, &[1, 5]),
                (1, &[1, 5]),
                (2, &[1, 3]),
                (2, &[1, 5]),
                (3, &[1, 3]),
                (4, &[1, 3]),
                (5, &[1, 3]),
            ],
        );
        assert_letpast(
            "LETPAST r(u,a) = dep(u,a) OR ((NOT PREVIOUS [0,*) r(u,a)) SINCE [0,*) dep(u,a)) IN r(u,a)",
            letpast_t1(),
            &[(0, &[1, 5]), (2, &[1, 3])],
        );
    }

    #[test]
    fn let_simple_super_duper_simple() {
        let data = vec![vec!["A(4,20)", "B(20,1)"], vec!["A(4,20)", "B(20,1)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET S(y,z)=B(y,z) IN S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(20), Int(1)]]),
            (1, vec![vec![Int(20), Int(1)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_beta_more() {
        let data = vec![vec!["A(4,20)", "B(20,1)"]];

        let times = vec![(0, 0), (1, 1)];
        let policy = "LET S(y,z) = B(y,z) IN A(x,y) AND S(y,z)".to_string();

        let expected = vec![(0, vec![vec![Int(4), Int(20), Int(1)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_more() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(8,9)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];

        // this policy should actually not be allowed, since x not an argument of S
        let policy = "LET S(y,z,x)=B(y,z) AND C(z,x) IN S(y,z,x)".to_string();

        let expected = vec![
            (0, vec![vec![Int(20), Int(1), Int(4)]]),
            (1, vec![vec![Int(20), Int(8), Int(9)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists_alpha() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8)", "C(8,3)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy =
            "LET S(y,z) = (EXISTS x. (A(x,y) AND B(y,z))) IN C(z,x) AND S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(4), Int(20)]]),
            (2, vec![vec![Int(8), Int(3), Int(20)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists_alpha1() {
        let data = vec![
            vec!["A(4,20)", "B(20,1,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8,8)", "C(8,3)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy =
            "LET S(y,z) = (EXISTS x. (A(x,y) AND B(y,z,z))) IN C(z,x) AND S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(4), Int(20)]]),
            (2, vec![vec![Int(8), Int(3), Int(20)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8)", "C(8,3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "LET S(x,y,z) = B(y,z) AND C(z,x) IN A(x,y) AND S(x,y,z)".to_string();
        let expected = vec![
            (0, vec![vec![Int(4), Int(20), Int(1)]]),
            (2, vec![vec![Int(3), Int(20), Int(8)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_simple_nested() {
        let data = vec![vec!["P(0)", "Q(1)"]];
        let times = vec![(0, 0), (1, 1)];

        let policy = "LET A(x) = P(x) IN LET A(x) = Q(x) IN A(x) AND A(x)".to_string();
        let expected = vec![(0, vec![vec![Int(1)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_alpha() {
        let data = vec![vec!["A(4)"], vec!["A(3)"]];
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "LET P(x) = (LET Q(y) = A(y) IN Q(x)) IN P(3)".to_string();

        let expected = vec![(1, vec![vec![]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_simple_nested_2() {
        let data = vec![vec!["P(0)", "Q(1)"], vec!["P(1)", "Q(1)"]];
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "LET A(x) = P(x) IN LET B(x) = Q(x) IN A(x) AND B(x)".to_string();

        let expected = vec![(1, vec![vec![Int(1)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_two_occurrences() {
        let data = vec![vec!["P(0)", "Q(1)"], vec!["P(1)", "Q(1)"]];
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "LET A(x) = P(x) IN A(x) AND NOT (A(x) AND Q(x))".to_string();

        let expected = vec![(0, vec![vec![Int(0)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_shadowing() {
        let data = vec![vec!["P(0)", "Q(1,2)"], vec!["P(1)", "Q(1,3)"]];
        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN P(y)".to_string();
        let expected = vec![(1, vec![vec![Int(1)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_shadowing_more_beta() {
        let data = vec![
            vec!["P(0)", "Q(20,1)", "S(1,4)"],
            vec!["P(1)", "Q(1,8)", "S(9,9)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN P(y) AND S(y,z)".to_string();
        let expected = vec![(2, vec![vec![Int(2), Int(3)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_3() {
        let data = vec![
            vec!["P(0)", "Q(20,1)", "S(1,4)"],
            vec!["P(1)", "Q(1,8)", "S(9,9)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 3), (3, 6)];

        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN EVENTUALLY [0,2] (P(y) AND S(y,z))"
            .to_string();
        let expected = vec![
            (1, vec![vec![Int(2), Int(3)]]),
            (2, vec![vec![Int(2), Int(3)]]),
            (3, vec![vec![Int(2), Int(3)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn inspect_expression() {
        let policy = "(P0(x2,x1) AND (NOT ((NOT P1()) UNTIL[0,21) ((P2() AND (NOT ((33 = 13) AND (NOT P1())))) AND (NOT (25 = 0))))))".to_string();
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![vec![]];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn rand_formula() {
        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "(NOT (x2 = 24)) UNTIL(0,2) P1(x1,x2)".to_string();

        let data = vec![
            vec!["P3()"],
            vec!["P1(1,1)"],
            vec!["P1(1,2)", "P1(1,24)", "P1(1,23)"],
        ];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(2)], vec![Int(1), Int(23)]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn negated_equals() {
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "(P3() AND (NOT (15 = 32)))".to_string();

        let data = vec![vec!["P3()"], vec!["P3()"], vec!["P3()"]];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![(0, vec![vec![]]), (1, vec![vec![]]), (2, vec![vec![]])];
        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn base_stream_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let policy = "p(x, x)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn base_stream_test1() {
        let data = vec![
            vec!["p(4, 4)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 5)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x, x)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![(0, vec![vec![Int(4)]]), (3, vec![vec![Int(5)]])];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn base_stream_test2() {
        let data = vec![
            vec!["p(4, 5, 4)"],
            vec!["p(6, 5, 6)"],
            vec!["p(7, 5, 8)"],
            vec!["p(5, 5, 4)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, 5, x)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![(0, vec![vec![Int(4)]]), (1, vec![vec![Int(6)]])];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn merged_ops() {
        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "ONCE [0, *) p(x,y)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(4)), (Int(3))], vec![Int(6), Int(5)]]),
            (
                2,
                vec![
                    vec![(Int(4)), (Int(3))],
                    vec![Int(6), Int(5)],
                    vec![Int(8), Int(7)],
                ],
            ),
            (
                3,
                vec![
                    vec![(Int(4)), (Int(3))],
                    vec![Int(6), Int(5)],
                    vec![Int(8), Int(7)],
                    vec![Int(5), Int(3)],
                ],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EVENTUALLY [0, *) q(y,z)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (
                0,
                vec![
                    vec![Int(7), Int(7)],
                    vec![Int(5), Int(5)],
                    vec![Int(5), Int(7)],
                    vec![Int(3), Int(6)],
                ],
            ),
            (
                1,
                vec![
                    vec![Int(7), Int(7)],
                    vec![Int(5), Int(5)],
                    vec![Int(5), Int(7)],
                ],
            ),
            (2, vec![vec![Int(7), Int(7)], vec![Int(5), Int(5)]]),
            (3, vec![vec![Int(7), Int(7)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "ONCE [0, *) p(x,y) AND EVENTUALLY [0, *) q(y,z)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4), Int(3), Int(6)]]),
            (
                1,
                vec![vec![Int(6), Int(5), Int(5)], vec![Int(6), Int(5), Int(7)]],
            ),
            (
                2,
                vec![vec![Int(8), Int(7), Int(7)], vec![Int(6), Int(5), Int(5)]],
            ),
            (3, vec![vec![Int(8), Int(7), Int(7)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn filter_test_value() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(y, x) AND (x = 3)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(y, x) AND NOT (x=3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (1, vec![vec![Int(6), Int(5)]]),
            (2, vec![vec![Int(8), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn optimized_join() {
        let data = vec![
            vec!["p(4, 3)", "q(4, 3)"],
            vec!["p(6, 5)", "q(6, 5)"],
            vec!["p(8, 7)", "q(8, 7)"],
            vec!["p(5, 3)", "q(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x,y) AND q(x,y)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(6)), (Int(5))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn exists_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "EXISTSy.p(y, x)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![(Int(3))]]),
            (1, vec![vec![(Int(5))]]),
            (2, vec![vec![(Int(7))]]),
            (3, vec![vec![(Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(1, 4, 3)"],
            vec!["p(1, 6, 5)"],
            vec!["p(1, 8, 7)"],
            vec!["p(1, 5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "EXISTSy,x.p(z,y, x)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![(Int(1))]]),
            (1, vec![vec![(Int(1))]]),
            (2, vec![vec![(Int(1))]]),
            (3, vec![vec![(Int(1))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn equals_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x,y) AND (x=5)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            //(2, vec![Data(true, vec![Int(8), Int(7)])]),
            (3, vec![vec![Int(5), Int(3)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x,y) AND NOT (x=5)".to_string();

        //println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![Int(4), Int(3)]]),
            (1, vec![vec![Int(6), Int(5)]]),
            (2, vec![vec![Int(8), Int(7)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn neg_temp_test() {
        let data = vec![
            vec!["p(4)", "q(5)"],
            vec!["p(6)", "q(8)"],
            vec!["p(8)"],
            vec!["p(5)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let policy = "NOT p(x) SINCE [0,*) q(x)".to_string();
        println!("{:?}", parse_formula(&policy.clone()));
        let expected = vec![
            (0, vec![vec![Int(5)]]),
            (1, vec![vec![Int(5)], vec![Int(8)]]),
            (2, vec![vec![Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn random_formula_3() {
        let data = vec![vec!["P3()"], vec!["P3()"], vec!["P3()"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "(PREVIOUS(0,40) P3()) AND (NOT (15 = 30))".to_string();
        let expected = vec![(1, vec![vec![]]), (2, vec![vec![]])];
        test_dataflow_unordered(policy, data.clone(), times, expected);

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "(PREVIOUS[0,*) ((PREVIOUS(0,40) P3()) AND (NOT (15 = 30))))".to_string();
        let expected = vec![(2, vec![vec![]]), (3, vec![vec![]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn random_formula_3_1() {
        let data = vec![vec!["P3()"], vec!["P3()"], vec!["P3()"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "P3() AND NOT (15 = 30)".to_string();
        let expected = vec![(0, vec![vec![]]), (1, vec![vec![]]), (2, vec![vec![]])];
        test_dataflow_unordered(policy, data.clone(), times, expected);
    }

    #[test]
    fn random_formula_3_2() {
        let data = vec![
            vec!["P7(1,1)", "P8(1,1,1,1)", "P5(1,1,1,1)", "P6(1,1,1)"],
            vec![
                "P7(1,1)",
                "P8(1,1,1,1)",
                "P5(1,1,1,1)",
                "P6(1,1,1)",
                "P7(2,2)",
                "P8(2,2,2,2)",
                "P5(2,2,1,2)",
                "P6(2,1,1)",
            ],
            vec!["P5(1,1,1,1)", "P5(2,2,2,2)", "P5(3,3,3,3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "(P5(x1,x3,x4,x2) OR ( P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2))))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(1), Int(1)]]),
            (
                1,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(1), Int(2)],
                    vec![Int(2), Int(2), Int(2), Int(2)],
                ],
            ),
            (
                2,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(2), Int(2)],
                    vec![Int(3), Int(3), Int(3), Int(3)],
                ],
            ),
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let policy = "(NEXT[0,292) P5(x1,x3,x4,x2))".to_string();
        let expected = vec![
            (
                0,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(1), Int(2)],
                ],
            ),
            (
                1,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(2), Int(2)],
                    vec![Int(3), Int(3), Int(3), Int(3)],
                ],
            ),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "(NEXT[0,292) (P5(x1,x3,x4,x2) OR ( P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2) ))))".to_string();
        let expected = vec![
            (
                0,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(1), Int(2)],
                    vec![Int(2), Int(2), Int(2), Int(2)],
                ],
            ),
            (
                1,
                vec![
                    vec![Int(1), Int(1), Int(1), Int(1)],
                    vec![Int(2), Int(2), Int(2), Int(2)],
                    vec![Int(3), Int(3), Int(3), Int(3)],
                ],
            ),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);
    }

    #[test]
    fn prev_test_our() {
        let data = vec![vec!["a(2)", "b(2)"], vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 9), (1, 10), (2, 11)];
        let policy = "PREVIOUS [1,1] (a(x) AND b(x))".to_string();
        let expected = vec![(1, vec![vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }
    #[test]
    fn prev_test_our2() {
        let data = vec![vec!["a(2)", "b(2)"], vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "PREVIOUS [0,*) a(x) AND b(x)".to_string();
        let expected = vec![(2, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn empty_join() {
        let data = vec![vec!["a()", "b()"], vec!["a()"], vec!["a()", "b()"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let policy = "a() AND b()".to_string();
        let expected = vec![(0, vec![vec![]]), (2, vec![vec![]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn empty_join_1() {
        let data = vec![
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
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
            (8, 8),
            (9, 9),
        ];
        let policy = "a() AND b()".to_string();
        let expected = vec![
            (0, vec![vec![]]),
            (1, vec![vec![]]),
            (2, vec![vec![]]),
            (3, vec![vec![]]),
            (4, vec![vec![]]),
            (5, vec![vec![]]),
            (6, vec![vec![]]),
            (7, vec![vec![]]),
            (8, vec![vec![]]),
            (9, vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn tmp() {
        let data = vec![
            vec!["c(1,1)"],
            vec!["c(2,2)"],
            vec!["a()"],
            vec!["a()"],
            vec!["c(3,3)"],
        ];

        let policy = "(ONCE(0,177) c(x2,x1))".to_string();
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let expected = vec![
            (1, vec![vec![Int(1), Int(1)]]),
            (2, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (3, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (4, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn tmp1() {
        let data = vec![
            vec!["c(1,1)"],
            vec!["c(2,2)"],
            vec!["a()"],
            vec!["a()"],
            vec!["c(3,3)"],
        ];

        let policy = "(ONCE[0,*) c(x2,x1))".to_string();
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (2, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (3, vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (
                4,
                vec![
                    vec![Int(1), Int(1)],
                    vec![Int(2), Int(2)],
                    vec![Int(3), Int(3)],
                ],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn prev_test_our_3() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"],
            vec!["a(5)", "b(5)"],
            vec!["a(1)", "b(7)"],
        ];

        let times = vec![(0, 9), (1, 10), (2, 11), (3, 12), (4, 13)];
        let policy = "PREVIOUS [1,1] (a(x) AND b(x))".to_string();
        let expected = vec![(1, vec![vec![Int(2)]]), (4, vec![vec![Int(5)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn nested_eventually() {
        let data = vec![vec!["P(1)"], vec!["P(2)"], vec!["P(3)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "EVENTUALLY [0,1] EVENTUALLY [0,1] P(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1)], vec![Int(2)], vec![Int(3)]]),
            (1, vec![vec![Int(2)], vec![Int(3)]]),
            (2, vec![vec![Int(3)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn prev_test_our4() {
        let data = vec![vec!["a(2)", "b(2)"], vec!["a(4)"], vec!["a(3)", "b(4)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "PREVIOUS [0,*) a(x)".to_string();
        let expected = vec![(1, vec![vec![Int(2)]]), (2, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn prev_no_interval_multiple() {
        let data = vec![vec!["b(2)"], vec!["b(5)"], vec!["a(2)"]];
        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "PREVIOUS [0,*) b(x)".to_string();

        let expected = vec![(1, vec![vec![Int(2)]]), (2, vec![vec![Int(5)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn filter_test_value_1() {
        let data = vec![
            vec!["p(4, 5)"],
            vec!["p(6, 4)"],
            vec!["p(8, 7)"],
            vec!["p(5, 6)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(y, x) AND (x = 3)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(y, x) AND NOT (x = 3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(5))]]),
            (1, vec![vec![(Int(6)), (Int(4))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(6))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn filter_test_value_2() {
        let data = vec![
            vec!["p(4, 4)"],
            vec!["p(3, 3)"],
            vec!["p(8, 8)"],
            vec!["p(6, 6)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x, x) AND (x = 3)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![(1, vec![vec![Int(3)]])];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(x, x) AND NOT (x=3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (2, vec![vec![Int(8)]]),
            (3, vec![vec![Int(6)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn filter_test_variable() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "p(x, y) AND (x = y)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(x, y) AND NOT (x = y)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(6)), (Int(5))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn match_vars_test() {
        //working example with constant and variable
        let ts = vec![Var("x".to_string())];
        let tuple = vec![Cst(Int(12))];
        assert_eq!(
            Some(HashMap::from_iter([(Var("x".to_string()), Cst(Int(12)))])),
            match_vars(ts, tuple)
        );

        // two variables that match
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Int(12)), Cst(Int(12))];
        assert_eq!(
            Some(HashMap::from_iter([(Var("x".to_string()), Cst(Int(12)))])),
            match_vars(ts, tuple)
        );

        // two unmatching variables
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Int(12)), Cst(Int(11))];
        assert_eq!(None, match_vars(ts, tuple));

        // two vaiables that match
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Str("xx".to_string())), Cst(Str("xx".to_string()))];
        assert_eq!(
            Some(HashMap::from_iter([(
                Var("x".to_string()),
                Cst(Str("xx".to_string()))
            )])),
            match_vars(ts, tuple)
        );

        let ts = vec![
            Var("y".to_string()),
            Var("x".to_string()),
            Var("x".to_string()),
            Var("y".to_string()),
        ];
        let tuple = vec![
            Cst(Str("ypsilon".to_string())),
            Cst(Int(12)),
            Cst(Int(12)),
            Cst(Str("ypsilon".to_string())),
        ];
        assert_eq!(
            Some(HashMap::from_iter([
                (Var("y".to_string()), Cst(Str("ypsilon".to_string()))),
                (Var("x".to_string()), Cst(Int(12)))
            ])),
            match_vars(ts, tuple)
        );
    }

    // --- Ungrouped aggregation, partitioned on time ---------------------------
    //
    // The ungrouped aggregation deals time-point segments out over the workers.
    // Its release sweeps every time-point up to the frontier, defaults included,
    // so a worker that emitted beyond its own segments would report a default
    // beside the owner's value -- visible only at more than one worker, and
    // invisible to `set_equality`, which collapses duplicates. These tests
    // therefore compare exact multisets and check one value per time-point,
    // with in-order and reversed delivery.

    /// 80 time-points (three full segments and a partial one) with gaps, which
    /// report the default, and several facts per time-point.
    fn ungrouped_agg_trace() -> (Vec<Vec<&'static str>>, Vec<(usize, usize)>) {
        let datas = (0..80usize)
            .map(|tp| match tp % 7 {
                0 => vec!["A(1,1)", "A(4,2)", "A(9,3)"],
                2 => vec!["A(2,1)"],
                3 => vec!["A(5,1)", "A(5,2)"],
                5 => vec![],
                _ => vec!["A(7,1)", "A(3,2)"],
            })
            .collect();
        let times = (0..80usize).map(|tp| (tp, tp)).collect();
        (datas, times)
    }

    fn in_order(n: usize) -> Vec<usize> {
        (0..n).collect()
    }

    fn reversed(n: usize) -> Vec<usize> {
        (0..n).rev().collect()
    }

    fn assert_one_value_per_time_point(res: &Vec<(usize, Valuation)>, policy: &str) {
        let mut seen: HashMap<usize, usize> = HashMap::default();
        for (tp, _) in res {
            *seen.entry(*tp).or_insert(0) += 1;
        }
        for (tp, n) in seen {
            assert_eq!(n, 1, "{}: {} values at time-point {}", policy, n, tp);
        }
    }

    #[test]
    fn ungrouped_sum_exact_across_worker_counts() {
        let policy = "s <- SUM x (A(x,y))".to_string();
        let (datas, times) = ungrouped_agg_trace();
        let expected: Vec<(usize, Valuation)> = (0..80usize)
            .map(|tp| {
                let sum = match tp % 7 {
                    0 => 14,
                    2 => 2,
                    3 => 10,
                    5 => 0,
                    _ => 10,
                };
                (tp, vec![Int(sum)])
            })
            .collect();
        for workers in [1usize, 2, 4] {
            for order in [in_order(80), reversed(80)] {
                let res = run_dataflow_multiset(
                    policy.clone(),
                    datas.clone(),
                    times.clone(),
                    workers,
                    order,
                );
                assert_eq!(res, expected, "workers = {}", workers);
            }
        }
    }

    #[test]
    fn ungrouped_aggregations_agree_across_worker_counts() {
        let (datas, times) = ungrouped_agg_trace();
        for f in ["SUM", "CNT", "MIN", "MAX", "AVG", "MED"] {
            let policy = format!("r <- {} x (A(x,y))", f);
            let single =
                run_dataflow_multiset(policy.clone(), datas.clone(), times.clone(), 1, in_order(80));
            assert_eq!(single.len(), 80, "{}: one value per time-point", policy);
            assert_one_value_per_time_point(&single, &policy);
            for workers in [2usize, 3, 4] {
                let res = run_dataflow_multiset(
                    policy.clone(),
                    datas.clone(),
                    times.clone(),
                    workers,
                    in_order(80),
                );
                assert_eq!(res, single, "{} at {} workers", policy, workers);
            }
            let res =
                run_dataflow_multiset(policy.clone(), datas.clone(), times.clone(), 4, reversed(80));
            assert_eq!(res, single, "{} at 4 workers, reversed delivery", policy);
        }
    }

    #[test]
    fn ungrouped_aggregation_over_ranges_crossing_segments() {
        // Sparse facts under wide temporal operators: the aggregation receives
        // ranges that span segment boundaries, which `partition_hashing` splits.
        let datas: Vec<Vec<&str>> = (0..80usize)
            .map(|tp| match tp {
                3 => vec!["A(2,1)"],
                30 => vec!["A(5,1)"],
                57 => vec!["A(1,1)"],
                _ => vec![],
            })
            .collect();
        let times: Vec<(usize, usize)> = (0..80usize).map(|tp| (tp, tp)).collect();
        for policy in [
            "r <- SUM x (ONCE [0,40] A(x,y))",
            "r <- CNT x (EVENTUALLY [0,40] A(x,y))",
            "r <- MED x (ONCE [0,40] A(x,y))",
        ] {
            let single = run_dataflow_multiset(
                policy.to_string(),
                datas.clone(),
                times.clone(),
                1,
                in_order(80),
            );
            assert_one_value_per_time_point(&single, policy);
            assert!(
                single.iter().any(|(_, v)| *v != single[0].1),
                "{}: expected non-default values",
                policy
            );
            for (workers, order) in [(2usize, in_order(80)), (4, in_order(80)), (4, reversed(80))] {
                let res = run_dataflow_multiset(
                    policy.to_string(),
                    datas.clone(),
                    times.clone(),
                    workers,
                    order,
                );
                assert_eq!(res, single, "{} at {} workers", policy, workers);
            }
        }
    }

    // --- Past aggregation behind a data island that outlives the time input ---
    //
    // `once_agg` and `since_agg` release a parked aggregate once its whole
    // window is settled (the erosion) and keep a capability for what each
    // live stretch of an input can still reach (its claim, `PastHulls::owed`).
    // Both must start from the same timestamp: a position the erosion leaves
    // parked outside every claim loses its capability, and its final release
    // is dropped. Observed when an upstream per-batch capability kept tp 0
    // live on the data input after the input ended: every verdict at
    // ts(0) + window_end + 1 was lost.

    /// Runs `policy` over the in-order rounds of the trace, then closes the
    /// time input while each worker's data input still holds an exact
    /// capability at `island_tp`, steps the dataflow (idle long before the
    /// 100th step), and only then retires the island. Returns every emitted
    /// (time-point, valuation) pair, duplicates kept, sorted.
    fn run_with_late_data_island(
        policy: &str,
        datas: Vec<Vec<String>>,
        times: Vec<(usize, usize)>,
        island_tp: usize,
        workers: usize,
    ) -> Vec<(usize, Valuation)> {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let policy = policy.to_string();
        let input_data: Vec<Vec<Formula>> = datas
            .iter()
            .map(|data| data.iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        timely::execute(crate::progress::timely_config(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        default_options(),
                    );
                    output.capture_into(send);
                    (input, input_cap, time_input, time_cap)
                });

            for (round, &(tp, ts)) in times.iter().enumerate() {
                if worker.index() == 0 {
                    time_input
                        .activate()
                        .session(&time_cap.delayed(&TimePoint(tp)))
                        .give(ts);
                    input
                        .activate()
                        .session(&cap.delayed(&TimePoint(tp)))
                        .give_iterator(input_data[round].clone().into_iter());
                }
                worker.step();
            }
            let island = cap.delayed(&TimePoint(island_tp));
            drop(cap);
            drop(time_cap);
            for _ in 0..100 {
                worker.step();
            }
            drop(island);
        })
        .unwrap();

        let mut res = Vec::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        res.push((tp, val.clone()));
                    }
                }
            }
        }
        res.sort();
        res
    }

    /// tps 0..=10 dated ts = tp, `A(u, 0)` at every tp u, and `B(x, 0)` for
    /// every x except `u - 3`: the lhs of `B SINCE A` breaks three tps after
    /// each `A`.
    fn late_island_trace() -> (Vec<Vec<String>>, Vec<(usize, usize)>) {
        let datas = (0..=10usize)
            .map(|u| {
                let mut facts = vec![format!("A({},0)", u)];
                facts.extend(
                    (0..=10usize)
                        .filter(|x| u < 3 || *x != u - 3)
                        .map(|x| format!("B({},0)", x)),
                );
                facts
            })
            .collect();
        let times = (0..=10usize).map(|u| (u, u)).collect();
        (datas, times)
    }

    /// One aggregate per tp for the single group y = 0, `z(t)` where defined.
    fn per_tp(z: impl Fn(usize) -> Option<i64>) -> Vec<(usize, Valuation)> {
        (0..=10usize)
            .filter_map(|t| z(t).map(|v| (t, vec![Int(v), Int(0)])))
            .collect()
    }

    #[test]
    fn past_aggregations_keep_positions_reached_past_a_late_data_island() {
        let (datas, times) = late_island_trace();
        let sum = |lo: usize, hi: usize| (lo..=hi).sum::<usize>() as i64;
        let cases: Vec<(&str, Vec<(usize, Valuation)>)> = vec![
            // lost tp 5 = ts(0) + 4 + 1
            (
                "z <- CNT x; y (ONCE [0,4] A(x,y))",
                per_tp(|t| Some(t.min(4) as i64 + 1)),
            ),
            // lost tp 7 = ts(0) + 6 + 1, above the output floor 1
            (
                "z <- SUM x; y (ONCE [2,6] A(x,y))",
                per_tp(|t| (t >= 2).then(|| sum(t.saturating_sub(6), t - 2))),
            ),
            // lost tp 7; A(s) survives in the lhs only up to s + 2
            (
                "z <- SUM x; y (B(x,y) SINCE [0,6] A(x,y))",
                per_tp(|t| Some(sum(t.saturating_sub(2), t))),
            ),
        ];
        for (policy, expected) in cases {
            for workers in [1usize, 2] {
                let res =
                    run_with_late_data_island(policy, datas.clone(), times.clone(), 0, workers);
                assert_eq!(res, expected, "{} at {} workers", policy, workers);
            }
        }
    }

    /// Runs `policy` on `workers` workers, delivering the rounds of the trace
    /// in `order` through unordered inputs, and returns every emitted
    /// (time-point, valuation) pair, duplicates kept, sorted.
    fn run_dataflow_multiset(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        workers: usize,
        order: Vec<usize>,
    ) -> Vec<(usize, Valuation)> {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        timely::execute(crate::progress::timely_config(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        default_options(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            for &round in &order {
                let epoch = times[round].0;
                if worker.index() == 0 {
                    time_input
                        .activate()
                        .session(&time_cap.delayed(&TimePoint(epoch)))
                        .give(times[round].1);
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    input
                        .activate()
                        .session(&cap.delayed(&TimePoint(epoch)))
                        .give_iterator(data.into_iter());
                }
                worker.step();
            }
            worker.step();
        })
        .unwrap();

        let mut res = Vec::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        res.push((tp, val.clone()));
                    }
                }
            }
        }
        res.sort();
        res
    }

    fn test_dataflow(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<Valuation>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        timely::execute(crate::progress::timely_config(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, mut time_input, probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = crate::operators::test_infrastructure::new_test_input::<usize>(&scope);
                let (input, stream) = crate::operators::test_infrastructure::new_test_input::<Formula>(&scope);

                let options = default_options();
                let (_attrs, output) = create_dataflow::<TDataTime>(
                    parse_formula(&policy),
                    stream,
                    time_stream,
                    options,
                );

                let (probe, output) = output.probe();
                output.capture_into(send);

                (input, time_input, probe)
            });

            let next_epoch = times[0].0;
            input.advance_to(TimePoint(next_epoch));
            worker.step_while(|| crate::operators::test_infrastructure::probe_live_below(&probe, input.tp()));
            // Send data and step the workers
            for round in 0usize..times.len() - 1 {
                let next_epoch = times[round + 1].0;
                if worker.index() == 0 {
                    time_input.send(times[round + 1].1);
                    let mut data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    input.send_batch(&mut data);
                }
                time_input.advance_to(TimePoint(next_epoch));
                input.advance_to(TimePoint(next_epoch));
                worker.step_while(|| crate::operators::test_infrastructure::probe_live_below(&probe, input.tp()));
            }

            time_input.close();
            input.close();
            worker.step();
        })
        .unwrap();

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::default();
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

        println!("\nExpected:");
        print_operator_result_exp(&expected);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert!(set_equality(&mut expected, &mut actual_res));
    }

    fn set_equality(
        res: &mut Vec<(usize, Vec<Valuation>)>,
        res1: &mut Vec<(TDataTime, Vec<Valuation>)>,
    ) -> bool {
        if res.len() != res1.len() {
            return false;
        }

        res.sort();
        res1.sort();

        for i in 0..res.len() {
            let (tmp_tp, tmp_res) = res[i].clone();
            let (tmp_tp1, tmp_res1) = res1[i].clone();
            let (is_lhs, tp_lhs) = if let TimePoint(tmp) = tmp_tp1 {
                (true, tmp)
            } else {
                (false, 0)
            };

            let set1: HashSet<Valuation> = tmp_res.clone().into_iter().collect();
            let set2: HashSet<Valuation> = tmp_res1.clone().into_iter().collect();

            if set1 != set2 || !is_lhs || tmp_tp != tp_lhs {
                return false;
            }
        }

        return true;
    }

    fn print_operator_result(res: &Vec<(TDataTime, Vec<Valuation>)>) {
        res.iter().for_each(|(time, tuples)| {
            if let TDataTime::TimePoint(x) = time {
                println!("Tp {}: ", x.to_string());
            }

            for tuple in tuples {
                print!("    ");
                for v in tuple {
                    print!(" {}  ", v.to_string())
                }
                println!();
            }
        });
    }

    fn print_operator_result_exp(res: &Vec<(usize, Vec<Valuation>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for tuple in tuples {
                print!("    ");
                for v in tuple {
                    print!(" {}  ", v.to_string())
                }
                println!();
            }
        });
    }

    fn test_dataflow_unordered(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        expected: Vec<(usize, Vec<Valuation>)>,
    ) {
        test_dataflow_unordered_on(NUM_WORKERS, policy, datas, times, expected)
    }

    /// `test_dataflow_unordered` on `workers` workers. The dataflow runs on its
    /// own thread under `DATAFLOW_DEADLINE`, so one that never completes fails
    /// the test instead of hanging the suite.
    fn test_dataflow_unordered_on(
        workers: usize,
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<Valuation>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        let (done, finished) = std::sync::mpsc::channel();
        let run = std::thread::spawn(move || {
            timely::execute(crate::progress::timely_config(workers), move |worker| {
                let send = send.lock().unwrap().clone();
                let (mut input, cap, mut time_input, time_cap, _probe) = worker
                    .dataflow::<TDataTime, _, _>(|scope| {
                        let ((time_input, time_cap), time_stream) =
                            scope.new_unordered_input::<usize>();
                        let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                        let (_attrs, output) = create_dataflow::<TDataTime>(
                            parse_formula(&policy),
                            stream,
                            time_stream,
                            default_options(),
                        );

                        let (probe, output) = output.probe();
                        output.capture_into(send);

                        (input, input_cap, time_input, time_cap, probe)
                    });

                for round in 0usize..times.len() {
                    let next_epoch = times[round].0;

                    if worker.index() == 0 {
                        // The time input must use ITS OWN capability: timely's
                        // session validity check is a debug_assert, so feeding it
                        // the data input's cap passed silently in release for
                        // years and panics only in debug builds.
                        time_input
                            .activate()
                            .session(&time_cap.delayed(&TimePoint(next_epoch)))
                            .give(times[round].1);
                        let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                        input
                            .activate()
                            .session(&cap.delayed(&TimePoint(next_epoch)))
                            .give_iterator(data.into_iter());
                    }
                    worker.step();
                }
                worker.step();
            })
            .unwrap();
            done.send(()).ok();
        });
        match finished.recv_timeout(DATAFLOW_DEADLINE) {
            Ok(()) => run.join().unwrap(),
            // The run panicked: raise its panic here.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(run.join().unwrap_err())
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!(
                "the dataflow did not complete within {DATAFLOW_DEADLINE:?}: \
                 an operator still holds a capability"
            ),
        }

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::default();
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

        // Printing results:
        /**/

        if set_equality(&mut expected, &mut actual_res) {
            assert!(true)
        } else {
            println!("\nExpected:");
            print_operator_result_exp(&expected);
            println!("\nActual:");
            print_operator_result(&actual_res);
            assert!(false);
        }
    }

    #[test]
    fn fact() {
        let data = vec![vec!["p(4)"], vec!["p(5)"], vec!["p(6)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(4))]]),
            (1, vec![vec![(Int(5))]]),
            (2, vec![vec![(Int(6))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_multiple_args() {
        let data = vec![vec!["p(3, 4)"], vec!["p(5, 6)"], vec!["p(7, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(3)), (Int(4))]]),
            (1, vec![vec![(Int(5)), (Int(6))]]),
            (2, vec![vec![(Int(7)), (Int(8))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_different_types_or_arguments() {
        let data = vec![
            vec!["p(3, 'foo')"],
            vec!["p(5, 'bar')"],
            vec!["p(7, 'blah')"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![
            (0, vec![vec![Int(3), Str("foo".to_string())]]),
            (1, vec![vec![Int(5), Str("bar".to_string())]]),
            (2, vec![vec![Int(7), Str("blah".to_string())]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_simple() {
        let data = vec![
            vec!["p(3)", "q(3)"],
            vec!["p(5)", "q(5)"],
            vec!["p(7)", "q(8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x) AND q(x)".to_string();

        let expected = vec![(0, vec![vec![Int(3)]]), (1, vec![vec![Int(5)]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_with_join() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y) AND q(x, z)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(3)), (Int(4)), (Int(5))]]),
            (1, vec![vec![(Int(5)), (Int(6)), (Int(7))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_neg_antijoin() {
        let data = vec![
            vec!["p(3)", "q(3)"],
            vec!["p(5)", "q(5)"],
            vec!["p(7)", "q(8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x) AND NOT q(x)".to_string();

        let expected = vec![(2, vec![vec![(Int(7))]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn anti_join_beta_with_same_step_watermark() {
        // Review finding R6 probe: the anti-join reads the beta frontier before
        // draining the same activation's beta input. Timely's progress tracking
        // must keep the frontier behind an undrained beta message, so a beta
        // delivered together with the watermark that completes its timepoint has
        // to suppress the alpha. If alphas were released against the stale beta
        // stash, p(3, 4) would wrongly surface at timepoint 0.
        let policy = "p(x, y) AND NOT q(y)".to_string();

        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        default_options(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            // Timepoint 0: the timestamp and the alphas arrive first.
            time_input
                .activate()
                .session(&time_cap.delayed(&TimePoint(0)))
                .give(0);
            input
                .activate()
                .session(&cap.delayed(&TimePoint(0)))
                .give_iterator(
                    vec![parse_formula_fact("p(3, 4)"), parse_formula_fact("p(5, 6)")]
                        .into_iter(),
                );
            worker.step();

            // The beta for timepoint 0 arrives in the SAME step as the watermark
            // that completes timepoint 0 on every input.
            input
                .activate()
                .session(&cap.delayed(&TimePoint(0)))
                .give(parse_formula_fact("q(4)"));
            time_input
                .activate()
                .session(&time_cap.delayed(&TimePoint(1)))
                .give(1);
            cap.downgrade(&TDataTime::open(1));
            time_cap.downgrade(&TDataTime::open(1));
            worker.step();
            worker.step();
        })
        .unwrap();

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::default();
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

        assert_eq!(tmp_res.get(&0), Some(&vec![vec![Int(5), Int(6)]]));
        assert_eq!(1, tmp_res.len());
    }

    #[test]
    fn exists_conj_with_join() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EXISTSx.(p(x, y) AND q(x, z))".to_string();
        //let policy = "p(x, y)&&q(x, z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(4), Int(5)]]),
            (1, vec![vec![Int(6), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn random_formula() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "x2 = 40".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(40)]]),
            (1, vec![vec![Int(40)]]),
            (2, vec![vec![Int(40)]]),
        ];

        test_dataflow(policy.clone(), data, times.clone(), expected);
    }

    #[test]
    fn random_formula2() {
        let policy = "(((NOT (ONCE(0,*) (ONCE(0,*) P0(x8,x4,x5,x6)))) UNTIL(0,279) P1(x4,x7,x6,x3,x2,x8,x5,x1)) AND (x2 = 40))".to_string();

        let data = vec![
            vec!["P0(1,1,1,1)", "P0(2,2,2,2)", "P1(1,1,1,1,40,1,1,1)"],
            vec!["P0(3,3,3,3)"],
            vec!["P0(4,4,4,4)", "P0(5,5,5,5)"],
            vec!["P0(6,6,6,6)"],
            vec!["P1(1,1,1,1,40,1,1,1)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];
        let expected = vec![];

        test_dataflow_unordered(policy, data, times.clone(), expected);
    }

    #[test]
    fn exists_conj_with_join_1() {
        let data = vec![
            vec!["p(4, 3)", "q(3, 5)"],
            vec!["p(6, 5)", "q(5, 7)"],
            vec!["p(8, 7)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EXISTSx.(p(y, x) AND q(x, z))".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4), Int(5)]]),
            (1, vec![vec![Int(6), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn eventually_test() {
        // EOS is missing
        let data = vec![vec!["q(3, 5)"], vec!["q(5, 7)"], vec!["q(8, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "TRUE UNTIL [0, 1] q(x,y)".to_string();

        let expected = vec![
            (0, vec![vec![Int(3), Int(5)], vec![Int(5), Int(7)]]),
            (1, vec![vec![Int(5), Int(7)], vec![Int(8), Int(8)]]),
            (2, vec![vec![Int(8), Int(8)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let policy = "TRUE UNTIL [10, 20] q(x,y)".to_string();

        let times = vec![(0, 10), (1, 20), (2, 30)];
        let expected = vec![
            (0, vec![vec![Int(5), Int(7)], vec![Int(8), Int(8)]]),
            (1, vec![vec![Int(8), Int(8)]]),
        ];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn benchmark_test() {
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];

        // join A && B
        let policy = "A(a,b) AND B(b,c)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(2), Int(1)]]),
            (2, vec![vec![Int(2), Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // once and join
        println!("--------------------- Once and Join");
        let policy = "ONCE [0, 7] (A(a,b) AND B(b,c))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (
                1,
                vec![vec![Int(1), Int(1), Int(2)], vec![Int(1), Int(2), Int(1)]],
            ),
            (
                2,
                vec![
                    vec![Int(1), Int(1), Int(2)],
                    vec![Int(1), Int(2), Int(1)],
                    vec![Int(2), Int(2), Int(2)],
                ],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // eventually
        let policy = "EVENTUALLY [0, 7] C(z, x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1)]]),
            (2, vec![vec![Int(1), Int(1)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // anti join
        println!("----------------- Anti Join -----------------");
        let data1 = vec![
            vec!["A(1, 1, 2)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "A(2, 2, 2)", "C(1, 1)"],
        ];
        let policy = "A(x, y, z) AND NOT C(z, x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(2)]]),
            (
                2,
                vec![vec![Int(1), Int(1), Int(2)], vec![Int(2), Int(2), Int(2)]],
            ),
        ];

        test_dataflow_unordered(policy, data1.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full() {
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];
        let policy =
            "(ONCE[0, 7] (A(x,y) AND B(y,z))) AND NOT (EVENTUALLY[0, 7] C(z, x))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(2)]]),
            (
                2,
                vec![vec![Int(1), Int(1), Int(2)], vec![Int(2), Int(2), Int(2)]],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full1() {
        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let data = vec![vec!["A(1, 1)"], vec!["A(1, 2)"], vec!["A(2, 2)"]];
        let policy = "EVENTUALLY[0, *) A(z, x)".to_string();
        let expected = vec![
            (
                0,
                vec![
                    vec![Int(1), Int(1)],
                    vec![Int(1), Int(2)],
                    vec![Int(2), Int(2)],
                ],
            ),
            (1, vec![vec![Int(1), Int(2)], vec![Int(2), Int(2)]]),
            (2, vec![vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full12() {
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];
        let policy = "ONCE[0, 7] A(x,y)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1)], vec![Int(1), Int(2)]]),
            (
                2,
                vec![
                    vec![Int(1), Int(1)],
                    vec![Int(1), Int(2)],
                    vec![Int(2), Int(2)],
                ],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn test_union() {
        let data = vec![
            vec!["a(10, 20)", "b(20, 2)"],
            vec!["a(1, 2)", "b(2, 1)"],
            vec!["a(2, 2)", "b(4, 5)"],
        ];

        let times = vec![(0, 9), (1, 10), (2, 11)];
        let policy = "(a(a,b) OR b(b,a))".to_string();
        let expected = vec![
            (0, vec![vec![Int(2), Int(20)], vec![Int(10), Int(20)]]),
            (1, vec![vec![Int(1), Int(2)]]),
            (2, vec![vec![Int(2), Int(2)], vec![Int(5), Int(4)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn test_union1() {
        let data = vec![
            vec!["a(10, 20)", "b(20, 2)"],
            vec!["a(1, 2)", "b(2, 1)"],
            vec!["a(2, 2)", "b(4, 5)"],
        ];

        let times = vec![(0, 9), (1, 10), (2, 11)];
        let policy = "(a(a,b) OR b(a,b))".to_string();
        let expected = vec![
            (0, vec![vec![Int(10), Int(20)], vec![Int(20), Int(2)]]),
            (1, vec![vec![Int(1), Int(2)], vec![Int(2), Int(1)]]),
            (2, vec![vec![Int(2), Int(2)], vec![Int(4), Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn test() {
        let mut v: Vec<String> = Vec::new();
        v.push("a".to_string());
        v.push("c".to_string());
        v.push("b".to_string());

        for x in v.clone() {
            print!(" {} ", x);
        }

        println!();

        v.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));

        for x in v.clone() {
            print!(" {} ", x);
        }
    }

    #[test]
    fn wikipedia_case_study() {
        let x = "edit(user,0) AND ONCE[1,3] (edit(user,0) AND ONCE[1,3] edit(user,0))".to_string();
        let graph = parse_formula(&x); //generate_evaluation_plan(&parse_formula(&x));
        let exp = build_conj(
            build_fact("edit", vec!["user", "0"]),
            build_once(
                build_conj(
                    build_fact("edit", vec!["user", "0"]),
                    build_once(
                        build_fact("edit", vec!["user", "0"]),
                        TimeInterval::new(1, TS::FINITE(3)),
                    ),
                ),
                TimeInterval::new(1, TS::FINITE(3)),
            ),
        );
        assert_eq!(graph, exp);
        println!("{}", graph)
    }

    // ---- Eager constant leaves (TRUE / Value), as the formalisation's equality_op ----

    /// One input of a constant-leaf test: a time-stamp record, a fact without a
    /// time-stamp, or a watermark on both inputs.
    #[derive(Clone, Copy)]
    enum LeafRound {
        Time(usize, usize),
        Fact(usize),
        Watermark(usize),
    }

    /// Runs `policy` on one worker, feeding `rounds` one at a time, and returns
    /// after each round every (time-point, valuation) emitted so far, sorted.
    fn run_leaf_rounds(policy: &str, rounds: Vec<LeafRound>) -> Vec<Vec<(usize, Valuation)>> {
        use std::cell::RefCell;
        use std::rc::Rc;
        use timely::dataflow::operators::Inspect;
        use LeafRound::*;
        let policy = policy.to_string();
        timely::execute_directly(move |worker| {
            let seen: Rc<RefCell<Vec<(usize, Valuation)>>> = Rc::new(RefCell::new(Vec::new()));
            let sink = seen.clone();
            let (mut input, mut cap, mut time_input, mut time_cap) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        default_options(),
                    );
                    output.inspect(move |(val, tps)| {
                        for tp in flatten_transmission_ranges(tps.clone()) {
                            sink.borrow_mut().push((tp, val.clone()));
                        }
                    });
                    (input, input_cap, time_input, time_cap)
                });
            let mut snapshots = Vec::new();
            for round in rounds {
                match round {
                    Time(tp, ts) => time_input
                        .activate()
                        .session(&time_cap.delayed(&TimePoint(tp)))
                        .give(ts),
                    Fact(tp) => input
                        .activate()
                        .session(&cap.delayed(&TimePoint(tp)))
                        .give(parse_formula_fact("q(1)")),
                    Watermark(w) => {
                        // Under the interval order a watermark keeps the OPEN
                        // island [w, inf) live, as the driver does.
                        cap.downgrade(&TDataTime::open(w));
                        time_cap.downgrade(&TDataTime::open(w));
                    }
                }
                for _ in 0..32 {
                    worker.step();
                }
                let mut now = seen.borrow().clone();
                now.sort();
                snapshots.push(now);
            }
            snapshots
        })
    }

    fn leaf_tps(snapshot: &[(usize, Valuation)]) -> Vec<usize> {
        let mut v: Vec<usize> = snapshot.iter().map(|(tp, _)| *tp).collect();
        v.dedup();
        v
    }

    /// An out-of-order time-stamp releases every time-point up to it at once;
    /// the later time-stamps of 2, 3 and 4 release nothing further.
    #[test]
    fn true_leaf_releases_up_to_highest_heard_time_stamp() {
        use LeafRound::*;
        let snaps = run_leaf_rounds(
            "TRUE",
            vec![Time(0, 0), Time(1, 1), Time(5, 6), Time(2, 2), Time(3, 3), Time(4, 4)],
        );
        assert_eq!(leaf_tps(&snaps[1]), vec![0, 1]);
        assert_eq!(leaf_tps(&snaps[2]), vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(snaps[5], snaps[2], "later time-stamps must release nothing further");
        assert_eq!(snaps[5].len(), 6, "every time-point exactly once");
    }

    /// As in the formalisation, a fact of any predicate is heard of: it releases
    /// every time-point up to its own before any time-stamp for it arrives.
    #[test]
    fn true_leaf_is_informed_by_the_data_stream() {
        use LeafRound::*;
        let snaps = run_leaf_rounds("TRUE", vec![Time(0, 0), Fact(7)]);
        assert_eq!(leaf_tps(&snaps[0]), vec![0]);
        assert_eq!(leaf_tps(&snaps[1]), (0..=7).collect::<Vec<_>>());
    }

    /// A watermark alone releases nothing, and a time-point it passes before
    /// the leaf heard of it (a hole) is never released: the output has already
    /// declared it complete.
    #[test]
    fn true_leaf_watermark_releases_nothing_and_skips_holes() {
        use LeafRound::*;
        let snaps = run_leaf_rounds("TRUE", vec![Time(0, 0), Watermark(3), Time(5, 6)]);
        assert_eq!(leaf_tps(&snaps[1]), vec![0]);
        assert_eq!(leaf_tps(&snaps[2]), vec![0, 3, 4, 5]);
    }

    /// The leaf runs where the inputs are fed, so no worker count or delivery
    /// order duplicates or loses a verdict.
    #[test]
    fn true_leaf_emits_each_time_point_once_at_any_worker_count() {
        let times: Vec<(usize, usize)> = vec![(0, 0), (1, 1), (5, 6), (2, 2), (3, 3), (4, 4)];
        let datas: Vec<Vec<&str>> = vec![vec![]; 6];
        let expected: Vec<(usize, Valuation)> = (0..=5).map(|tp| (tp, vec![])).collect();
        for workers in [1, 2, 4] {
            for order in [vec![0, 1, 2, 3, 4, 5], vec![5, 4, 3, 2, 1, 0]] {
                let res = run_dataflow_multiset(
                    "TRUE".to_string(),
                    datas.clone(),
                    times.clone(),
                    workers,
                    order.clone(),
                );
                assert_eq!(res, expected, "{} workers, order {:?}", workers, order);
            }
        }
    }
}
