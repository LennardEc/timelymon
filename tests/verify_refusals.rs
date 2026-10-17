//! What verify refuses before it runs anything, and what it checks only by
//! invariance. The tests read no ledger (a path that does not exist).

use std::path::PathBuf;
use std::process::{Command, Output};

/// verify on `log` (written to a fresh report directory) with `formula` over
/// the Linear signature, one worker, the fact orders `modes` with timestamps
/// first and no claims, and `extra`.
fn verify(name: &str, log: &str, formula: &str, modes: &str, extra: &[&str]) -> (Output, PathBuf) {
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
        .args(["--modes", modes, "--timestamps", "first", "--claims", "none", "--workers", "1"])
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
        let (out, reports) = verify(name, log, formula, "in-order", &["--tp-eq-ts", "--oracle", "invariance"]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{name}: {}", text(&out));
        assert!(stderr.contains("--tp-eq-ts is verified only on a log") && stderr.contains(why), "{name}: {stderr}");
        let _ = std::fs::remove_dir_all(&reports);
    }
    let full = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, ts=1, x0=2, x1=2\nA, tp=2, ts=2, x0=1, x1=1\n";
    let (out, reports) = verify("full", full, formula, "in-order", &["--tp-eq-ts", "--oracle", "invariance"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
}

/// The rows of the `<prefix>*.tsv` file in `reports`, header first.
fn rows(reports: &std::path::Path, prefix: &str) -> Vec<Vec<String>> {
    let path = std::fs::read_dir(reports)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
        .unwrap_or_else(|| panic!("no {prefix}*.tsv in {}", reports.display()));
    std::fs::read_to_string(path).unwrap().lines().map(|l| l.split('\t').map(str::to_string).collect()).collect()
}

/// `column` of every row but the header.
fn column(rows: &[Vec<String>], column: &str) -> Vec<String> {
    let i = rows[0].iter().position(|c| c == column).unwrap_or_else(|| panic!("no column {column}"));
    rows[1..].iter().map(|r| r[i].clone()).collect()
}

/// A stand-in VeriMon that fails if it runs: over the cap none may.
fn failing_verimon(reports: &std::path::Path) -> PathBuf {
    let path = reports.with_extension("verimon.sh");
    std::fs::write(&path, "#!/bin/sh\necho 'VeriMon ran' >&2\nexit 1\n").unwrap();
    let mut perm = std::fs::metadata(&path).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o755);
    std::fs::set_permissions(&path, perm).unwrap();
    path
}

/// tp 1 has no timestamp and can take 0 to 3: four completions.
const GAPPED: &str = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=2, ts=3, x0=1, x1=1\n";

/// Over the completion cap VeriMon does not apply: the runs are checked by
/// invariance only and reported "VeriMon not applicable", not failed; an
/// explicit --oracle verimon refuses the subject.
#[test]
fn over_the_completion_cap_verimon_is_not_applicable() {
    let scratch = std::env::temp_dir().join(format!("verify_refusals_stand_in_{}", std::process::id()));
    let verimon = failing_verimon(&scratch);
    let verimon = verimon.to_str().unwrap();
    let formula = "ONCE [0,2] A(x0,x1)";
    let cap = ["--oracle-max-completions", "3", "--verimon", verimon];
    let (out, reports) = verify("over_cap", GAPPED, formula, "in-order,reverse", &cap);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(stdout.contains("VeriMon not applicable (cli; 4 completions, more than --oracle-max-completions 3)"), "{stdout}");
    let runs = rows(&reports, "runs_");
    assert_eq!(column(&runs, "oracle"), ["VeriMon not applicable"; 2]);
    assert_eq!(column(&runs, "completions"), ["4"; 2]);
    assert_eq!(column(&runs, "kinds"), ["-"; 2]);
    let cells = rows(&reports, "cells_");
    assert_eq!(column(&cells, "oracle"), ["VeriMon not applicable"; 2]);
    assert_eq!(column(&cells, "verdict"), ["PASS"; 2]);
    let _ = std::fs::remove_dir_all(&reports);
    let (out, reports) = verify("over_cap_verimon", GAPPED, formula, "in-order", &[&cap[..], &["--oracle", "verimon"]].concat());
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("VeriMon is not applicable"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
    let _ = std::fs::remove_file(scratch.with_extension("verimon.sh"));
}

/// An --oracle-file is one VeriMon output, one completion: on a trace with
/// a time point without a timestamp verify refuses it unless
/// --oracle-file-is-certain says it holds the verdicts every completion
/// agrees on, and then judges the runs by it.
#[test]
fn an_oracle_file_needs_to_be_declared_certain_where_completions_differ() {
    let formula = "ONCE [0,2] A(x0,x1)";
    let scratch = std::env::temp_dir().join(format!("verify_refusals_oracle_file_{}.txt", std::process::id()));
    // ONCE [0,2] A holds at tps 0 and 2 whatever timestamp tp 1 gets, at tp 1
    // only for some
    std::fs::write(&scratch, "@0 (time point 0): (1,1)\n@3 (time point 2): (1,1)\n").unwrap();
    let file = scratch.to_str().unwrap();
    let (out, reports) = verify("oracle_file", GAPPED, formula, "in-order", &["--oracle-file", file]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(stderr.contains("1 time point(s) without a timestamp (tp 1)") && stderr.contains("--oracle-file-is-certain"), "{stderr}");
    let _ = std::fs::remove_dir_all(&reports);
    let (out, reports) = verify("oracle_file_certain", GAPPED, formula, "in-order", &["--oracle-file", file, "--oracle-file-is-certain"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let runs = rows(&reports, "runs_");
    assert_eq!((column(&runs, "oracle"), column(&runs, "completions")), (vec!["verimon".to_string()], vec!["4".to_string()]));
    let _ = std::fs::remove_dir_all(&reports);
    let (out, reports) = verify("certain_alone", GAPPED, formula, "in-order", &["--oracle-file-is-certain"]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
    let _ = std::fs::remove_file(&scratch);
}
