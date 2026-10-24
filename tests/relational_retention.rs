//! What the relational operators keep, through the binary: state below the
//! settled prefix goes, so a long trace runs in bounded memory.
//!
//! The join of two operands over the same variables kept every record of
//! both: its inserts fed none of the statistics its clean-up trigger reads,
//! so the trigger never fired. Over 200,000 time points with a fresh key at
//! each, its peak was 125 MB; now it is 11 MB.

mod common;

use common::signature;
use std::io::Write;
use std::process::{Command, Stdio};

/// `policy` over `n` time points, each with an A and a B record of fresh keys
/// and a watermark that settles it, on stdin, through memcap at `mb` MB and
/// 60 s: its exit code (123 is the memory limit) and its verdict lines.
fn capped(policy: &str, n: usize, mb: &str) -> (Option<i32>, usize) {
    let mut input = String::new();
    for tp in 0..n {
        input.push_str(&format!("A, tp={tp}, ts={tp}, x0={tp}, x1=1\nB, tp={tp}, ts={tp}, x0={}, x1=1\n>WATERMARK {}<\n", tp + 1, tp + 1));
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args([mb, mb, "60", "--", env!("CARGO_BIN_EXE_timelymon"), policy, "--sig-file", signature(), "-w", "1", "-m", "1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("memcap");
    // Written from a thread: the SETTLED lines fill stdout while the input
    // is still going in. A run the cap ends closes the pipe early.
    let mut stdin = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || {
        let _ = stdin.write_all(input.as_bytes());
    });
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    let verdicts = String::from_utf8(output.stdout).unwrap().lines().filter(|l| !l.starts_with("SETTLED")).count();
    (output.status.code(), verdicts)
}

/// No key of A meets one of B, so nothing joins, and every record is dead
/// once its time point settles: the run fits in 32 MB at 100,000 time points.
/// Before, it kept both stores whole and needed about 66 MB.
#[test]
fn an_equal_attribute_join_keeps_nothing_below_the_settled_prefix() {
    assert_eq!(capped("A(x0,x1) AND B(x0,x1)", 100_000, "32"), (Some(0), 0));
}
