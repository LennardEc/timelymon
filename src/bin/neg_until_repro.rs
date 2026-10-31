//! Standalone reproduction harness of the NOT UNTIL multi-worker teardown wedge.
//!
//! Spins up ONLY the `neg_until` dataflow (property3's inputs, `[0,*)` interval),
//! feeds the fixed input, runs to completion, and tears the timely runtime down,
//! in a loop. This maximizes rapid create/destroy cycles of whole timely
//! runtimes, which is the substrate of that wedge.
//!
//! Config (from the outside):
//!   -n / --iterations N   number of spin-up/teardown cycles (default 100000)
//!   -w / --workers W      timely worker threads per cycle (default 6)
//!
//! It prints `[iter] i/n` before EACH cycle (stderr is unbuffered), so if the run
//! wedges (0% CPU hang) the last printed index is the cycle it died on; if a
//! worker panics-but-does-not-propagate, timely prints the panic to stderr right
//! after that line. Enable the operator's own capability probe with
//! TIMELYMON_NUCAP=1.
//!
//!   cargo run --release --bin neg_until_repro -- -n 200000 -w 6

use std::cmp::max;
use std::io::Write;
use std::sync::{Arc, Mutex};

use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
use timely::dataflow::operators::{Capture, Probe};

use ooomonitor::operators::future_temporal::future_operators::FutureOperators;
use ooomonitor::operators::support::support_operators::SupportOperators;
use ooomonitor::parser::formula_syntax_tree::Constant;
use ooomonitor::parser::formula_syntax_tree::Constant::Int;
use ooomonitor::timeunits::TimeInterval;
use ooomonitor::types::DistributeOperator::Temporal;
use ooomonitor::types::DistributeSide::{LHS, RHS};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::types::{
    default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime,
    TransmissionRange, TransmissionType,
};
use ooomonitor::TS;

fn main() {
    let mut n: usize = 100_000;
    let mut workers: usize = 6;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "-n" | "--iterations" => {
                n = args.next().and_then(|v| v.parse().ok()).unwrap_or(n)
            }
            "-w" | "--workers" => {
                workers = args.next().and_then(|v| v.parse().ok()).unwrap_or(workers)
            }
            "-h" | "--help" => {
                eprintln!("usage: neg_until_repro [-n ITERATIONS] [-w WORKERS]");
                return;
            }
            other => eprintln!("warning: ignoring unknown arg `{other}`"),
        }
    }
    eprintln!("neg_until_repro: iterations={n} workers={workers} formula=(NOT alpha) UNTIL[0,*) beta");

    // property3 inputs. `data_*` are indexed by round; round r has tp == ts == r
    // (see `times`). Only D-events carry data (M marks are dropped), so they are
    // encoded directly as the tuple lists.
    let lhs: Vec<Vec<Vec<i64>>> = vec![
        vec![],                                   // tp0 (was M(0,true))
        vec![vec![1], vec![3]],                   // tp1
        vec![vec![1], vec![2], vec![3]],          // tp2
        vec![vec![1], vec![2]],                   // tp3
        vec![vec![1], vec![2]],                   // tp4
        vec![vec![1]],                            // tp5
    ];
    let rhs: Vec<Vec<Vec<i64>>> = vec![
        vec![vec![1, 10], vec![3, 10], vec![4, 10]], // tp0
        vec![],                                       // tp1 (was M(1,true))
        vec![vec![2, 100], vec![4, 10]],              // tp2
        vec![vec![5, 5]],                             // tp3
        vec![vec![6, 6], vec![1, 10]],                // tp4
        vec![vec![7, 7]],                             // tp5
    ];
    let times: Vec<(usize, usize)> = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];
    let lhs_attrs: Vec<String> = vec!["x".into()];
    let rhs_attrs: Vec<String> = vec!["x".into(), "y".into()];
    let time_interval = TimeInterval::new(0, TS::INFINITY);

    for i in 0..n {
        eprintln!("[iter] {i}/{n}");
        let _ = std::io::stderr().flush();
        run_once(
            workers,
            lhs.clone(),
            rhs.clone(),
            times.clone(),
            lhs_attrs.clone(),
            rhs_attrs.clone(),
            time_interval,
        );
    }
    eprintln!("[done] {n} iterations completed cleanly (no wedge, no panic)");
}

/// One full spin-up / feed / teardown of the neg_until dataflow — a byte-for-byte
/// mirror of the dataflow in `test_negative_until_property`, fed in identity
/// order.
fn run_once(
    workers: usize,
    lhs: Vec<Vec<Vec<i64>>>,
    rhs: Vec<Vec<Vec<i64>>>,
    times: Vec<(usize, usize)>,
    lhs_attrs: Vec<String>,
    rhs_attrs: Vec<String>,
    time_interval: TimeInterval,
) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = Arc::new(Mutex::new(send));

    timely::execute(ooomonitor::progress::timely_config(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let lhs = lhs.clone();
        let rhs = rhs.clone();
        let times = times.clone();
        let lhs_attrs = lhs_attrs.clone();
        let rhs_attrs = rhs_attrs.clone();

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
                .neg_until(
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

        let max_length = max(max(rhs.len(), lhs.len()), times.len());
        for round in 0usize..max_length {
            if worker.index() == 0 {
                if round < times.len() {
                    time_input
                        .activate()
                        .session(&cap_time.delayed(&TimePoint(times[round].0)))
                        .give(times[round].1);
                }
                if round < lhs.len() {
                    let org_tp = times[round].0;
                    let tmp_cap = cap_lhs.delayed(&TimePoint(org_tp));
                    for tuple in &lhs[round] {
                        let event: Vec<Constant> = tuple.iter().cloned().map(Int).collect();
                        lhs_input
                            .activate()
                            .session(&tmp_cap.clone())
                            .give((event, vec![TransmissionRange::Single(org_tp)]));
                    }
                }
                if round < rhs.len() {
                    let org_tp = times[round].0;
                    let tmp_cap = cap_rhs.delayed(&TimePoint(org_tp));
                    for tuple in &rhs[round] {
                        let event: Vec<Constant> = tuple.iter().cloned().map(Int).collect();
                        rhs_input
                            .activate()
                            .session(&tmp_cap.clone())
                            .give((event, vec![TransmissionRange::Single(org_tp)]));
                    }
                }
            }
            worker.step();
        }
    })
    .unwrap();

    // Drain the capture channel so teardown mirrors the test (results ignored).
    for event in recv {
        if let Event::Messages(_t, data) = event {
            for (_val, tps) in data {
                let _ = flatten_transmission_ranges(tps).len();
            }
        }
    }
}
