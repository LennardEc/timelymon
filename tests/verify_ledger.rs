//! verify against its ledger, through the binary: a recorded one-worker cell
//! carries its verdict digest and judges a rerun by it; a row recorded with
//! the other `--strict-multiset` setting is refused before any run; the
//! step-0 (v1) ledger is refused.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

/// Matrix entry once-1, two cells at one worker, invariance only.
fn verify(reports: &Path, ledger: &Path, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["--entry", "once-1", "--workers", "1", "--modes", "in-order,reverse", "--timestamps", "first"])
        .args(["--claims", "none", "--oracle", "invariance", "--report-dir"])
        .arg(reports)
        .arg("--ledger")
        .arg(ledger)
        .args(extra)
        .output()
        .expect("verify runs")
}

fn text(out: &Output) -> String {
    format!("stdout:\n{}\nstderr:\n{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr))
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn a_recorded_ledger_judges_reruns_and_keeps_its_strict_setting() {
    let reports = scratch("verify_ledger_round_trip");
    let ledger = reports.join("ledger.tsv");
    let out = verify(&reports, &ledger, &["--strict-multiset", "--record-ledger", "--ledger-commit", "test"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let recorded = std::fs::read_to_string(&ledger).unwrap();
    let rows: Vec<Vec<&str>> = recorded.lines().skip(1).map(|l| l.split('\t').collect()).collect();
    assert_eq!(recorded.lines().next(), Some("# verify ledger v2"), "{recorded}");
    let col = |name: &str| rows[0].iter().position(|c| *c == name).unwrap();
    let (strict, digest) = (col("strict_multiset"), col("digest"));
    assert_eq!(rows.len(), 3, "a header and two one-worker cells: {recorded}");
    for row in &rows[1..] {
        assert_eq!(row[strict], "on", "{recorded}");
        assert_eq!(row[digest].len(), 16, "a one-worker row carries its digest: {recorded}");
    }
    // In-order and reverse give the same verdicts.
    assert_eq!(rows[1][digest], rows[2][digest], "{recorded}");

    let again = verify(&reports, &ledger, &["--strict-multiset", "--expect-unchanged"]);
    assert_eq!(again.status.code(), Some(0), "{}", text(&again));
    assert!(!String::from_utf8_lossy(&again.stdout).contains("cells that are not PASS"), "{}", text(&again));

    let lax = verify(&reports, &ledger, &[]);
    assert_eq!(lax.status.code(), Some(2), "{}", text(&lax));
    assert!(String::from_utf8_lossy(&lax.stderr).contains("recorded with --strict-multiset"), "{}", text(&lax));
    assert!(!String::from_utf8_lossy(&lax.stdout).contains("[PASS]"), "refused before any run: {}", text(&lax));
    let _ = std::fs::remove_dir_all(&reports);
}

#[test]
fn a_one_worker_cell_with_other_verdicts_is_changed() {
    let reports = scratch("verify_ledger_changed");
    let ledger = reports.join("ledger.tsv");
    let out = verify(&reports, &ledger, &["--strict-multiset", "--record-ledger", "--ledger-commit", "test"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    // Another digest for the reverse cell, as a step that changed its
    // verdicts would leave; its counts and kinds stay the same.
    let recorded = std::fs::read_to_string(&ledger).unwrap();
    let edited: String = recorded
        .lines()
        .map(|l| {
            let mut f: Vec<String> = l.split('\t').map(str::to_string).collect();
            if f.get(2).map(String::as_str) == Some("reverse/first/none") {
                f[8] = "0123456789abcdef".into();
            }
            f.join("\t") + "\n"
        })
        .collect();
    assert_ne!(edited, recorded);
    std::fs::write(&ledger, edited).unwrap();
    let rerun = verify(&reports, &ledger, &["--strict-multiset"]);
    let stdout = String::from_utf8_lossy(&rerun.stdout);
    assert_eq!(rerun.status.code(), Some(1), "{}", text(&rerun));
    assert!(stdout.contains("CHANGED") && stdout.contains("0123456789abcdef"), "{}", text(&rerun));
    assert!(stdout.contains("2/2 runs passed"), "every run passes; the cell changed: {}", text(&rerun));
    let _ = std::fs::remove_dir_all(&reports);
}

#[test]
fn the_step_0_ledger_is_refused() {
    let reports = scratch("verify_ledger_v1");
    let ledger = reports.join("v1.tsv");
    std::fs::write(&ledger, "entry\tflags\tcell\tworkers\tn\tfails\tsignature\tcommit\tnote\nonce-1\tplain\tin-order/first/none\t1\t1\t0\t\t292eba6d\t\n").unwrap();
    let out = verify(&reports, &ledger, &[]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("v1 ledger"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
}
