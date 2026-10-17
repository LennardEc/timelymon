//! verify runs every schedule in a child process: a child that dies is a
//! recorded result (its exit class in runs.tsv), not the end of verify. The
//! tests read no ledger (a path that does not exist), so the committed
//! ledger cannot change their verdicts.

use std::path::PathBuf;
use std::process::Command;

/// Matrix entry once-1, two cells; the hidden test hook makes every
/// non-reference child abort. The reference (in-order/first/none, one worker)
/// runs normally; the reverse run aborts and is recorded as `abort`; verify
/// exits 1 (a failing cell) instead of dying with the child.
#[test]
fn a_child_that_aborts_is_recorded_not_fatal() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let reports = std::env::temp_dir().join(format!("verify_isolation_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&reports);
    let out = Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(&root)
        .args(["--entry", "once-1", "--workers", "1", "--modes", "in-order,reverse", "--timestamps", "first"])
        .args(["--claims", "none", "--oracle", "invariance", "--child-abort-for-test", "--report-dir"])
        .arg(&reports)
        .arg("--ledger")
        .arg(reports.join("no_ledger.tsv"))
        .output()
        .expect("verify runs");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "stdout:\n{stdout}\nstderr:\n{}", String::from_utf8_lossy(&out.stderr));
    let runs = std::fs::read_dir(&reports)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("runs_"))
        .expect("runs.tsv written");
    let text = std::fs::read_to_string(runs).unwrap();
    let rows: Vec<Vec<&str>> = text.lines().map(|l| l.split('\t').collect()).collect();
    let col = |name: &str| rows[0].iter().position(|c| *c == name).unwrap();
    let (cell, exit, kinds, stderr) = (col("cell"), col("exit"), col("kinds"), col("stderr"));
    assert_eq!(rows.len(), 3, "{text}");
    assert_eq!((rows[1][cell], rows[1][exit]), ("in-order/first/none", "ok"), "{text}");
    assert_eq!(rows[2][cell], "reverse/first/none");
    assert!(rows[2][exit].starts_with("abort"), "{text}");
    assert_eq!(rows[2][kinds], "abort");
    assert!(std::path::Path::new(rows[2][stderr]).is_file(), "the aborted child's stderr is kept: {text}");
    assert!(stdout.contains("[FAIL]") && stdout.contains("[PASS]"), "{stdout}");
    let _ = std::fs::remove_dir_all(&reports);
}

/// The same two cells, but the hook aborts the reference run's child: the
/// reference is judged first (plan order) and fails with `abort`; the other
/// run, which finished, fails with `no-oracle` instead of passing unchecked.
#[test]
fn a_missing_reference_leaves_the_other_runs_without_an_oracle() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let reports = std::env::temp_dir().join(format!("verify_no_oracle_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&reports);
    let out = Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(&root)
        .args(["--entry", "once-1", "--workers", "1", "--modes", "in-order,reverse", "--timestamps", "first"])
        .args(["--claims", "none", "--oracle", "invariance", "--reference-abort-for-test", "--report-dir"])
        .arg(&reports)
        .arg("--ledger")
        .arg(reports.join("no_ledger.tsv"))
        .output()
        .expect("verify runs");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "stdout:\n{stdout}\nstderr:\n{}", String::from_utf8_lossy(&out.stderr));
    let runs = std::fs::read_dir(&reports)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("runs_"))
        .expect("runs.tsv written");
    let text = std::fs::read_to_string(runs).unwrap();
    let rows: Vec<Vec<&str>> = text.lines().map(|l| l.split('\t').collect()).collect();
    let col = |name: &str| rows[0].iter().position(|c| *c == name).unwrap();
    let (cell, reference, exit, kinds) = (col("cell"), col("reference"), col("exit"), col("kinds"));
    assert_eq!(rows.len(), 3, "{text}");
    assert_eq!((rows[1][cell], rows[1][reference]), ("in-order/first/none", "1"), "the reference is judged first: {text}");
    assert!(rows[1][exit].starts_with("abort") && rows[1][kinds] == "abort", "{text}");
    assert_eq!((rows[2][cell], rows[2][exit], rows[2][kinds]), ("reverse/first/none", "ok", "no-oracle"), "{text}");
    assert!(stdout.contains("its other runs fail with no-oracle"), "{stdout}");
    let _ = std::fs::remove_dir_all(&reports);
}

/// Children on three threads: the rows still come back in plan order (the
/// reference first, then cell by cell, seed by seed).
#[test]
fn parallel_children_report_in_plan_order() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let reports = std::env::temp_dir().join(format!("verify_jobs_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&reports);
    let out = Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(&root)
        .args(["--entry", "once-1", "--workers", "1", "--modes", "in-order,ooo-tuple", "--timestamps", "first,late"])
        .args(["--claims", "none", "--runs", "3", "--oracle", "invariance", "--jobs", "3", "--report-dir"])
        .arg(&reports)
        .arg("--ledger")
        .arg(reports.join("no_ledger.tsv"))
        .output()
        .expect("verify runs");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(0), "{stdout}");
    let runs = std::fs::read_dir(&reports)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("runs_"))
        .expect("runs.tsv written");
    let text = std::fs::read_to_string(runs).unwrap();
    let order: Vec<String> = text
        .lines()
        .skip(1)
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            assert_eq!(f[8], "ok", "{l}");
            format!("{}#{}", f[2], f[4])
        })
        .collect();
    let mut want = vec!["in-order/first/none#0".to_string()];
    for cell in ["in-order/late/none", "ooo-tuple/first/none", "ooo-tuple/late/none"] {
        want.extend((0..3).map(|r| format!("{cell}#{r}")));
    }
    assert_eq!(order, want);
    let _ = std::fs::remove_dir_all(&reports);
}
