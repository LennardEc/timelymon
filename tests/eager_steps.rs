//! --eager-steps on stdin: TimelyMon steps as soon as no further input is
//! waiting, so a verdict that needs no claim appears while the input is still
//! open. Without the flag the same verdict waits for -S facts, a claim or the
//! end of the input. Both give the same verdicts.

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const SIG: &str = "p(x:int)\nq(x:int)\n";
const FORMULA: &str = "p(x) AND EVENTUALLY[0,10] q(x)\n";

/// Writes `input` and keeps stdin open: the verdict lines printed within
/// `wait`, then (stdin closed) the ones printed until the end.
fn run(eager: bool, input: &str, wait: Duration) -> (Vec<String>, Vec<String>) {
    let dir = std::env::temp_dir().join(format!("tm_eager_steps_{}_{}", std::process::id(), eager));
    std::fs::create_dir_all(&dir).unwrap();
    let (sig, formula) = (dir.join("sig.sig"), dir.join("f.mfotl"));
    std::fs::write(&sig, SIG).unwrap();
    std::fs::write(&formula, FORMULA).unwrap();
    let mut args = vec!["--sig-file", sig.to_str().unwrap(), "-w", "1", "-m", "1"];
    if eager {
        args.push("--eager-steps");
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(&formula)
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(input.as_bytes()).unwrap();
    stdin.flush().unwrap();
    let (tx, rx) = mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let verdict = |line: &String| line.contains("): Time point(s)");
    let deadline = Instant::now() + wait;
    let mut open = Vec::new();
    while let Ok(line) = rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        open.push(line);
    }
    drop(stdin);
    let closed: Vec<String> = rx.iter().filter(verdict).collect();
    child.wait().unwrap();
    std::fs::remove_dir_all(&dir).ok();
    (open.into_iter().filter(verdict).collect(), closed)
}

/// p(1) at tp 0 and its witness q(1) at tp 1, no claims: the verdict at tp 0
/// is decided by the witness alone.
#[test]
fn eager_steps_release_a_verdict_while_the_input_is_open() {
    let input = "p, tp=0, ts=0, x=1\nq, tp=1, ts=5, x=1\n";
    let (open, closed) = run(true, input, Duration::from_secs(5));
    assert_eq!(open, vec!["(1): Time point(s) 0"], "after the end: {closed:?}");

    let (open_plain, closed_plain) = run(false, input, Duration::from_millis(500));
    assert!(open_plain.is_empty(), "{open_plain:?}");
    let mut eager: Vec<String> = open.into_iter().chain(closed).collect();
    let mut plain: Vec<String> = closed_plain;
    eager.sort();
    plain.sort();
    assert_eq!(eager, plain);
}

#[test]
fn eager_steps_are_refused_with_lockstep() {
    let status = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(["p(x)", "-m", "1", "-l", "--eager-steps"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("timelymon binary");
    assert_eq!(status.code(), Some(2));
}
