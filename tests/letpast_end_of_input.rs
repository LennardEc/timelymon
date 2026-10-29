//! A LETPAST monitor exits when its input ends: a past operator takes the
//! reach of a live stretch on a FEEDBACK port from the first time point above
//! it that has its timestamp, never from the stretch's own (`PastHulls::owed`).
//! Bounded by its own timestamp, the loop's strict-past operator read its own
//! bounded capability, reflected back unchanged through the `By(0)` feedback
//! edge, as a pending stretch, claimed it again and held it for ever. The
//! monitor printed every verdict and never exited when the input ended
//! without a final watermark (with one, the source retires its exact
//! capabilities first and nothing is pinned).
//!
//! Each case runs the binary on the whole input through memcap and expects
//! it to exit within `DEADLINE` seconds.

mod common;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

/// The runs take milliseconds; a run still alive by then is pinned.
const DEADLINE: &str = "20";

const SIG: &str = "a(x:int)\nb(x:int)\nc(x:int)\n";
const ONCE_LOOP: &str = "LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN rec(x) AND b(x)";
/// Three time points, the last one dated by a fact outside the formula, and
/// no watermark.
const ONCE_LOG: &str = "a, tp=0, ts=0, x=4\n\
                        a, tp=1, ts=1, x=3\n\
                        b, tp=1, ts=1, x=4\n\
                        c, tp=2, ts=2, x=0\n";

static RUNS: AtomicUsize = AtomicUsize::new(0);

fn scratch_dir() -> PathBuf {
    let n = RUNS.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("tm_letpast_eoi_{}_{}", std::process::id(), n));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The verdict lines of a run on `log`, given as the log file argument or on
/// stdin, through memcap at 256 MB; panics if the binary is still running
/// `DEADLINE` seconds after it started, or exits with an error.
fn run(formula: &str, sig: &Path, log: &Path, workers: usize, stdin: bool) -> Vec<String> {
    let workers = workers.to_string();
    let mut args = vec!["-w", workers.as_str(), "-m", "1"];
    let input = if stdin {
        std::fs::read_to_string(log).unwrap()
    } else {
        args.insert(0, log.to_str().unwrap());
        String::new()
    };
    let run = common::capped_run(formula, sig.to_str().unwrap(), &args, &input, DEADLINE);
    let verdicts: Vec<String> = run.stdout.lines().filter(|l| l.contains("): Time point(s)")).map(str::to_string).collect();
    assert_ne!(
        run.code,
        Some(124),
        "{formula} at {workers} worker(s), {}: still running {DEADLINE} s after it started; verdicts {verdicts:?}",
        if stdin { "stdin" } else { "file" }
    );
    assert_eq!(run.code, Some(0), "{formula}: exit {:?}, stderr {}", run.code, run.stderr);
    verdicts
}

/// rec(4) holds at tp 0 (a) and through `ONCE[1,10)` at tps 1 and 2; b(4) at
/// tp 1 gives the one verdict. Pinned at one and two workers, on both inputs.
#[test]
fn once_loop_exits_when_the_input_ends() {
    let dir = scratch_dir();
    let (sig, log) = (dir.join("sig.sig"), dir.join("log.csv"));
    std::fs::write(&sig, SIG).unwrap();
    std::fs::write(&log, ONCE_LOG).unwrap();
    for workers in [1, 2] {
        for stdin in [false, true] {
            assert_eq!(
                run(ONCE_LOOP, &sig, &log, workers, stdin),
                vec!["(4): Time point(s) 1"],
                "{workers} worker(s), stdin: {stdin}"
            );
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// The same through `neg_since`, whose feedback input contributes islands as
/// well (the letpast-negsince replays of tools/regression_replays.sh, whose
/// differential against VeriMon covers the verdicts). Pinned at one worker.
#[test]
fn neg_since_loops_exit_when_the_input_ends() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("data");
    let (sig, log) = (data.join("Linear/sig.sig"), data.join("Regression/letpast_cov.csv"));
    for formula in [
        "LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,5] rec(x,y))) IN rec(x,y)",
        "LETPAST rec(x,y) = ((NOT A(x,y)) SINCE [1,5] ((B(x,y)) OR (rec(x,y)))) IN rec(x,y)",
    ] {
        run(formula, &sig, &log, 1, false);
    }
}

/// A NOT SINCE over [0,*) whose left operand reads the loop behind a
/// PREVIOUS: that operand stays in its owed tail, which the operator's own
/// capability, raised by the PREVIOUS, lifts one time point per trip round
/// the loop. Only the time domain's ceiling stops it, read off the time
/// points the time input named: the operator reads no timestamps, and a
/// ceiling read off its empty observation sequence never closed, so the
/// tail climbed past the trace for ever. The verdicts are VeriMon's. Pinned
/// at one, two and four workers, on both inputs.
#[test]
fn neg_since_from_zero_with_the_loop_in_its_left_operand_exits() {
    const FORMULA: &str = "LETPAST r(u,a) = dep(u,a) OR ((NOT PREVIOUS [0,*) r(u,a)) SINCE [0,*) dep(u,a)) IN r(u,a)";
    const LOG: &str = "dep, tp=0, ts=0, x=1, y=5\n\
                       tick, tp=1, ts=1\n\
                       dep, tp=2, ts=2, x=1, y=3\n\
                       tick, tp=3, ts=3\n\
                       tick, tp=4, ts=4\n\
                       tick, tp=5, ts=5\n\
                       tick, tp=6, ts=6\n";
    let dir = scratch_dir();
    let (sig, log) = (dir.join("sig.sig"), dir.join("log.csv"));
    std::fs::write(&sig, "dep(int,int)\ntick()\n").unwrap();
    std::fs::write(&log, LOG).unwrap();
    for workers in [1, 2, 4] {
        for stdin in [false, true] {
            let mut got = run(FORMULA, &sig, &log, workers, stdin);
            got.sort();
            assert_eq!(
                got,
                vec!["(1,3): Time point(s) 2", "(1,5): Time point(s) 0"],
                "{workers} worker(s), stdin: {stdin}"
            );
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}

/// The fused ONCE aggregation on the loop releases a parked position only
/// once nothing still to come on the cycle can reach it, so by the end of the
/// input it must have released every one. The letpast-agg replays of
/// tools/regression_replays.sh (the first is oaggl-2 of the verify matrix),
/// whose differential against VeriMon covers the verdicts: here every run
/// exits, and two and four workers, on both inputs, give the one-worker
/// verdicts.
#[test]
fn once_aggregation_loops_exit_with_every_position_released() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("data");
    let (sig, log) = (data.join("Linear/sig.sig"), data.join("Regression/letpast_cov.csv"));
    for formula in [
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT rec(x,y))))) IN rec(z,y)",
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT (PREVIOUS [1,5] rec(x,y)))))) IN rec(z,y)",
    ] {
        let mut want = run(formula, &sig, &log, 1, false);
        want.sort();
        assert!(!want.is_empty(), "{formula}: no verdicts at one worker");
        for workers in [2, 4] {
            for stdin in [false, true] {
                let mut got = run(formula, &sig, &log, workers, stdin);
                got.sort();
                assert_eq!(got, want, "{formula} at {workers} worker(s), stdin: {stdin}");
            }
        }
    }
}

/// The verdicts of `lines` one time point at a time, sorted, duplicates
/// kept: how a run groups a valuation's time points into ranges varies from
/// run to run.
fn per_time_point(lines: &[String]) -> Vec<(String, usize)> {
    let mut out = Vec::new();
    for line in lines {
        let (valuation, points) = line.split_once("): Time point(s) ").expect("a verdict line");
        for part in points.split(", ") {
            let (lo, hi) = part.split_once('-').unwrap_or((part, part));
            let (lo, hi): (usize, usize) = (lo.trim().parse().unwrap(), hi.trim().parse().unwrap());
            out.extend((lo..=hi).map(|tp| (valuation.to_string(), tp)));
        }
    }
    out.sort();
    out
}

/// An anti-join on the loop whose left operand is off the cycle ends through
/// its end-of-input test once that operand is drained and nothing is parked,
/// whatever the feedback input still holds. The relational replays of
/// tools/regression_replays.sh, whose differentials against VeriMon cover
/// the verdicts: here every run exits, and two and four workers, on both
/// inputs, give the one-worker verdicts.
#[test]
fn anti_join_loops_exit_with_every_verdict() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("data");
    let (sig, log) = (data.join("Linear/sig.sig"), data.join("Regression/letpast_cov.csv"));
    for formula in [
        "LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT rec(x,y)))) IN rec(x,y)",
        "LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT (rec(x,y) OR B(x,y))))) IN rec(x,y)",
    ] {
        let want = per_time_point(&run(formula, &sig, &log, 1, false));
        assert!(!want.is_empty(), "{formula}: no verdicts at one worker");
        for workers in [2, 4] {
            for stdin in [false, true] {
                let got = per_time_point(&run(formula, &sig, &log, workers, stdin));
                assert_eq!(got, want, "{formula} at {workers} worker(s), stdin: {stdin}");
            }
        }
    }
}
