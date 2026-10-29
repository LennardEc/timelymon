//! `B AND ((NOT A) SINCE [0,1] C)` at a time point whose timestamp comes
//! late, through the binary: its facts come first, the time points above it
//! settle, and then its timestamp. Until then a bounded window there can only
//! read the greatest timestamp the time point can have, that of the nearest
//! time point after it with one; and timestamps arrive in any order, so that
//! is not the nearest one delivered so far until no time point in between
//! can still get one. Read earlier, a later timestamp bounds it too loosely
//! and the verdict is lost. Whatever the order, the verdict is the one the
//! time point's own timestamp gives.

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

const POLICY: &str = "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))";

/// C(1,1) at tp 0 (ts 0), B(1,1) at tp 1 before its timestamp, then tp 2 at
/// `ts2` and tp 3 at 10, each settled by its ELAPSED claim, tp 3 first when
/// `reversed`; then tp 1's timestamp `ts1` (at most `ts2`) and its claim.
fn input(ts1: usize, ts2: usize, reversed: bool) -> String {
    let head = "C, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 0<\nB, tp=1, x0=1, x1=1\n";
    let tp2 = format!("C, tp=2, ts={ts2}, x0=2, x1=2\n>ELAPSED 2<\n");
    let tp3 = "C, tp=3, ts=10, x0=2, x1=2\n>ELAPSED 3<\n";
    let tp1 = format!("tp=1, ts={ts1}\n>ELAPSED 1<\n");
    if reversed {
        format!("{head}{tp3}{tp2}{tp1}")
    } else {
        format!("{head}{tp2}{tp3}{tp1}")
    }
}

fn run(input: &str, workers: &str, step: &str) -> Verdicts {
    let sig = format!("{}/data/Regression/pf_straggler.sig", env!("CARGO_MANIFEST_DIR"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args([POLICY, "--sig-file", &sig, "-w", workers, "-m", "1", "-S", step])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "-w {workers} -S {step}: {}", output.status);
    let mut verdicts = Verdicts::new();
    for line in String::from_utf8(output.stdout).unwrap().lines() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            continue;
        }
        let (lo, hi) = match tps.split_once('-') {
            Some((lo, hi)) => (lo.parse().unwrap(), hi.parse().unwrap()),
            None => (tps.parse().unwrap(), tps.parse().unwrap()),
        };
        verdicts.extend((lo..=hi).map(|tp: usize| (tp, valuation.to_string())));
    }
    verdicts
}

/// Tp 1 holds the B within 1 of the C exactly when its own timestamp is at
/// most 1: at 1 whether tp 2's timestamp (1) already bounds it there or
/// (5) does not, and not at 5.
#[test]
fn the_join_waits_for_a_late_timestamp() {
    let holds: Verdicts = [(1, "(1,1)".to_string())].into();
    for (ts1, ts2, expected) in [(1, 1, holds.clone()), (1, 5, holds), (5, 5, Verdicts::new())] {
        for reversed in [false, true] {
            for workers in ["1", "2"] {
                for step in ["1", "1000"] {
                    assert_eq!(
                        run(&input(ts1, ts2, reversed), workers, step),
                        expected,
                        "tp 1 at ts {ts1}, tp 2 at ts {ts2}, after tp 3: {reversed}, -w {workers} -S {step}"
                    );
                }
            }
        }
    }
}
