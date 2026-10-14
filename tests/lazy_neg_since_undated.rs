//! The lazy negated SINCE join at a time point without a timestamp, through the
//! binary: a bounded window there reads the greatest timestamp the time point
//! can have, that of the nearest dated time point after it. Dates arrive in any
//! order, so that is not the nearest one delivered so far until no time point
//! in between can still be dated; read earlier, a later date bounds it too
//! loosely and the verdict is lost (the plain plan keeps it).

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

const POLICY: &str = "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))";

/// C(1,1) at tp 0 (ts 0), B(1,1) at tp 1 without a timestamp (the watermark
/// settles it undated), then tp 2 at `ts2` and tp 3 at 10, tp 3 first when
/// `reversed`. Tp 1 lies in [0, ts2].
fn input(ts2: usize, reversed: bool) -> String {
    let head = "C, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 0 @ 0<\nB, tp=1, x0=1, x1=1\n>WATERMARK 2<\n";
    let tp2 = format!("C, tp=2, ts={ts2}, x0=2, x1=2\n>ELAPSED 2 @ {ts2}<\n");
    let tp3 = "C, tp=3, ts=10, x0=2, x1=2\n>ELAPSED 3 @ 10<\n";
    if reversed {
        format!("{head}{tp3}{tp2}")
    } else {
        format!("{head}{tp2}{tp3}")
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

/// Tp 2 at ts 1: tp 1 is within 1 of the C, whichever date comes first. Tp 2
/// at ts 5: it may not be, either way.
#[test]
fn lazy_join_waits_for_the_nearest_date_after_an_undated_time_point() {
    let holds: Verdicts = [(1, "(1,1)".to_string())].into();
    for (ts2, expected) in [(1, holds), (5, Verdicts::new())] {
        for reversed in [false, true] {
            for workers in ["1", "2"] {
                for step in ["1", "1000"] {
                    assert_eq!(
                        run(&input(ts2, reversed), workers, step),
                        expected,
                        "tp 2 at ts {ts2}, after tp 3: {reversed}, -w {workers} -S {step}"
                    );
                }
            }
        }
    }
}
