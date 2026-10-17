//! What verify refuses before it runs anything, and what it checks only by
//! invariance. The tests read no ledger (a path that does not exist).

use std::path::PathBuf;
use std::process::{Command, Output};

/// verify on `log` (written to a fresh report directory) with `formula` over
/// the Linear signature, one worker, the in-order cell with timestamps first
/// and no claims, and `extra`.
fn verify(name: &str, log: &str, formula: &str, extra: &[&str]) -> (Output, PathBuf) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let reports = std::env::temp_dir().join(format!("verify_refusals_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&reports);
    std::fs::create_dir_all(&reports).unwrap();
    let path = reports.join("log.csv");
    std::fs::write(&path, log).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(&root)
        .args(["--formula", formula, "--sig", "data/Linear/sig.sig", "--log"])
        .arg(&path)
        .args(["--modes", "in-order", "--timestamps", "first", "--claims", "none", "--workers", "1"])
        .args(extra)
        .arg("--report-dir")
        .arg(&reports)
        .arg("--ledger")
        .arg(reports.join("no_ledger.tsv"))
        .output()
        .expect("verify runs");
    (out, reports)
}

fn text(out: &Output) -> String {
    format!("stdout:\n{}\nstderr:\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr))
}

/// Under --tp-eq-ts every time point the input names has its number as
/// timestamp, but VeriMon's completions and the reference run without the
/// flag do not give one without a fact line that: verify refuses such a
/// trace instead of judging the flag against them.
#[test]
fn tp_eq_ts_needs_a_fact_line_with_ts_eq_tp_at_every_time_point() {
    let formula = "ONCE [0,2] A(x0,x1)";
    for (name, log, why) in [
        ("gap", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=2, ts=2, x0=1, x1=1\n", "no line names tp 1"),
        ("claim", "A, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 1<\nA, tp=2, ts=2, x0=1, x1=1\n", "only a claim names tp 1"),
        ("watermark", "A, tp=0, ts=0, x0=1, x1=1\n>WATERMARK 4<\n", "names tp 3"),
    ] {
        let (out, reports) = verify(name, log, formula, &["--tp-eq-ts", "--oracle", "invariance"]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{name}: {}", text(&out));
        assert!(stderr.contains("--tp-eq-ts is verified only on a log") && stderr.contains(why), "{name}: {stderr}");
        let _ = std::fs::remove_dir_all(&reports);
    }
    let full = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, ts=1, x0=2, x1=2\nA, tp=2, ts=2, x0=1, x1=1\n";
    let (out, reports) = verify("full", full, formula, &["--tp-eq-ts", "--oracle", "invariance"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
}
