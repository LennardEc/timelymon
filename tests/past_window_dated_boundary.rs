//! Past windows under out-of-order point claims: the time-point just before a
//! window decides only WHERE the window starts, so its timestamp suffices; its
//! claim (completeness) does not matter. Regression for the past operators'
//! owed set, which bounded the reach of a live stretch by the next time point
//! the time input had settled, and so held `p AND NOT ONCE[1,60] q` verdicts
//! until the claim of a time point whose timestamp lies outside the window but
//! which still waited for a straggler. The owed element of a live stretch now
//! ends just before the first time point whose delivered timestamp lies
//! beyond its reach (`PastHulls::owed`).
//!
//! Each case feeds the binary one line at a time (stdin, `-m 1 -l`) and reads
//! after which input line the verdict appears (`Event count n`).

use std::io::Write;
use std::process::{Command, Stdio};

const SIG: &str = "p(x:int)\nq(x:int)\n";
const FORMULA: &str = "p(x) AND NOT ONCE[1,60] q(x)\n";

/// Verdict lines (`(1): Time point(s) 2`) with the input line they followed.
/// `case` names the scratch directory: the tests run in parallel, one each.
fn run(case: &str, input: &str) -> Vec<(String, usize)> {
    let dir = std::env::temp_dir().join(format!("tm_past_dated_{}_{}", std::process::id(), case));
    std::fs::create_dir_all(&dir).unwrap();
    let (sig, formula) = (dir.join("sig.sig"), dir.join("f.mfotl"));
    std::fs::write(&sig, SIG).unwrap();
    std::fs::write(&formula, FORMULA).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(&formula)
        .args(["--sig-file", sig.to_str().unwrap(), "-w", "1", "-m", "1", "-l"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let out = String::from_utf8(child.wait_with_output().unwrap().stdout).unwrap();
    let (mut verdicts, mut pending) = (Vec::new(), Vec::new());
    for line in out.lines() {
        if let Some(n) = line.strip_prefix("Event count ") {
            let n: usize = n.trim().parse().unwrap();
            verdicts.extend(pending.drain(..).map(|v| (v, n)));
        } else if line.contains("): Time point(s)") {
            pending.push(line.to_string());
        }
    }
    verdicts
}

/// tp 0 (ts 10) is dated by its first fact and lies outside the window
/// [40, 99] of tp 2 (ts 100); its straggler and claim come last. The verdict
/// is due once tp 1 and tp 2 are claimed (line 5), not at tp 0's claim (7).
#[test]
fn dated_boundary_outside_the_window_does_not_hold_the_verdict() {
    let input = "q, tp=0, ts=10, x=7\n\
                 q, tp=1, ts=50, x=5\n\
                 >ELAPSED 1<\n\
                 p, tp=2, ts=100, x=1\n\
                 >ELAPSED 2<\n\
                 q, tp=0, ts=10, x=8\n\
                 >ELAPSED 0<\n";
    assert_eq!(run("outside", input), vec![("(1): Time point(s) 2".to_string(), 5)]);
}

/// The same with tp 0 at ts 45, inside the window, and a straggler q(1) that
/// falsifies p(1) at tp 2: no verdict, early or late.
#[test]
fn dated_boundary_inside_the_window_still_waits() {
    let input = "q, tp=0, ts=45, x=7\n\
                 q, tp=1, ts=50, x=5\n\
                 >ELAPSED 1<\n\
                 p, tp=2, ts=100, x=1\n\
                 >ELAPSED 2<\n\
                 q, tp=0, ts=45, x=1\n\
                 >ELAPSED 0<\n";
    assert_eq!(run("inside", input), vec![]);
}

/// tp 0 is undated until its straggler arrives (line 5, ts 10): only then is
/// the window known to start after it, so the verdict comes at that line.
#[test]
fn undated_boundary_holds_the_verdict_until_it_is_dated() {
    let input = "q, tp=1, ts=50, x=5\n\
                 >ELAPSED 1<\n\
                 p, tp=2, ts=100, x=1\n\
                 >ELAPSED 2<\n\
                 q, tp=0, ts=10, x=8\n\
                 >ELAPSED 0<\n";
    assert_eq!(run("undated", input), vec![("(1): Time point(s) 2".to_string(), 5)]);
}
