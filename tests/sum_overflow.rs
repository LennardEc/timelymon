//! A SUM whose result leaves the 64-bit integer range stops the run with exit
//! code 2 and an error that names SUM and the overflow: no panic, no abort,
//! and no number printed for it. VeriMon's integers have no bound, so no
//! 64-bit number is the right verdict there. The grouped, the ungrouped and a
//! temporal aggregation read their sums alike; AVG divides the sum as a float
//! and runs on.

mod common;

use common::{capped_run, run_typed, signature};

const SIG: &str = "A(int,int)\n";
/// The sum of group 1 is i64::MAX at time point 0 and one more at 1.
const LOG: &str = "A, tp=0, ts=0, x0=9223372036854775807, x1=1\n\
                   A, tp=1, ts=1, x0=9223372036854775807, x1=1\n\
                   A, tp=1, ts=1, x0=1, x1=1\n";
const ERROR: &str = "error: SUM overflow: the sum 9223372036854775808 lies outside the 64-bit integer range \
                     [-9223372036854775808, 9223372036854775807]\n";
const SUMS: &[&str] = &["s <- SUM x0; x1 A(x0,x1)", "s <- SUM x0 A(x0,x1)", "s <- SUM x0; x1 ONCE [0,0] A(x0,x1)"];

/// The run stopped at the overflow: exit code 2, the error last on stderr,
/// and no verdict at time point 1 on stdout.
fn stopped(label: &str, code: Option<i32>, stdout: &str, stderr: &str) {
    assert_eq!(code, Some(2), "{label}: stdout {stdout:?}, stderr {stderr:?}");
    assert!(stderr.ends_with(ERROR), "{label}: stderr {stderr:?}");
    assert!(!stderr.contains("panicked"), "{label}: stderr {stderr:?}");
    for line in stdout.lines() {
        assert!(!line.contains("Time point(s) 1") || line.starts_with("SETTLED"), "{label}: {line:?}");
        assert!(!line.contains("(time point 1)"), "{label}: {line:?}");
    }
}

#[test]
fn a_sum_beyond_the_i64_range_stops_the_run() {
    for policy in SUMS {
        let (code, verdicts, stderr) = run_typed(SIG, LOG, policy);
        let at_one: Vec<_> = verdicts.iter().filter(|(tp, _)| *tp == 1).collect();
        assert!(at_one.is_empty(), "{policy}, file: {at_one:?}");
        stopped(&format!("{policy}, file"), code, "", &stderr);

        for args in [&["-w", "1", "-m", "0"][..], &["-w", "2", "-m", "1", "-S", "1"]] {
            let run = capped_run(policy, signature(), args, LOG, "30");
            stopped(&format!("{policy}, stdin {args:?}"), run.code, &run.stdout, &run.stderr);
        }
    }
}

#[test]
fn an_average_beyond_the_i64_range_is_a_float() {
    let (code, verdicts, stderr) = run_typed(SIG, LOG, "a <- AVG x0; x1 A(x0,x1)");
    assert_eq!(code, Some(0), "{stderr}");
    let want: Vec<(usize, String)> =
        vec![(0, "(9.223372036854776e18,1)".into()), (1, "(4.611686018427388e18,1)".into())];
    assert_eq!(verdicts.into_iter().collect::<Vec<_>>(), want);
}
