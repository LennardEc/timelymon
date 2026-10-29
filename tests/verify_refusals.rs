//! What verify refuses before it runs anything, what it judges a run by,
//! and which trace it judges --tp-eq-ts on. The tests read no ledger (a path
//! that does not exist).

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

/// Under --tp-eq-ts the trace runs from the first to the last fact's time
/// point; verify refuses a log where a claim of the file names a time point
/// outside them (the trace would then depend on the cell's claims) or a
/// given timestamp differs from its time point (the flag drops that fact).
#[test]
fn tp_eq_ts_refuses_a_trace_the_cells_disagree_on() {
    let formula = "ONCE [0,2] A(x0,x1)";
    for (name, log, why) in [
        ("watermark", "A, tp=0, ts=0, x0=1, x1=1\n>WATERMARK 4<\n", "the file's >WATERMARK 4< names tp 3, outside the fact and timestamp lines' tps 0..=0"),
        ("elapsed", ">ELAPSED 5<\nA, tp=0, ts=0, x0=1, x1=1\n", "the file's >ELAPSED 5< names tp 5, outside the fact and timestamp lines' tps 0..=0"),
        ("shifted", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, ts=3, x0=1, x1=1\n", "tp 1 has timestamp 3"),
    ] {
        let (out, reports) = verify(name, log, formula, "in-order", &["--tp-eq-ts", "--oracle", "invariance"]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{name}: {}", text(&out));
        assert!(stderr.contains("under --tp-eq-ts the trace runs") && stderr.contains(why), "{name}: {stderr}");
        let _ = std::fs::remove_dir_all(&reports);
    }
}

/// Under --tp-eq-ts a time point without a fact line between two facts, one
/// only a claim names and one whose fact lines carry no `ts=` are time points
/// with their numbers as timestamps: VeriMon runs once, on that trace, and
/// every run under the flag matches it and the flag's own reference run.
/// `ONCE [1,1] A` holds at tp 1 because tp 1's timestamp is 1; without the
/// flag tp 1 has no timestamp and verify refuses the trace. Skipped without
/// VeriMon.
#[test]
fn tp_eq_ts_is_judged_on_the_trace_the_flag_monitors() {
    if !std::path::Path::new(ooomonitor::tools::paths::PATH_TO_VERIMON).is_file() {
        eprintln!("skipped: VeriMon not found at {}", ooomonitor::tools::paths::PATH_TO_VERIMON);
        return;
    }
    let logs = [
        ("empty", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=2, ts=2, x0=2, x1=2\nA, tp=5, ts=5, x0=1, x1=1\n"),
        ("claim", "A, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 1<\nA, tp=2, ts=2, x0=2, x1=2\n>ELAPSED 3<\nA, tp=5, ts=5, x0=1, x1=1\n"),
        ("no_ts", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=2, x1=2\nA, tp=4, x0=1, x1=1\nA, tp=5, ts=5, x0=1, x1=1\n"),
    ];
    let formulas = [
        "ONCE [1,1] A(x0,x1)",
        "EVENTUALLY [1,2] A(x0,x1)",
        "(NOT B(x0,x1)) SINCE [1,3] A(x0,x1)",
        "(NOT B(x0,x1)) UNTIL [0,2] A(x0,x1)",
        "NEXT [1,1] A(x0,x1)",
    ];
    for (name, log) in logs {
        for (i, formula) in formulas.iter().enumerate() {
            let tag = format!("{name}_{i}");
            let (out, reports) = verify(&tag, log, formula, "in-order,reverse,ooo-tuple", &["--tp-eq-ts", "--oracle", "both"]);
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert_eq!(out.status.code(), Some(0), "{tag} `{formula}`: {}", text(&out));
            assert!(stdout.contains("(cli, --tp-eq-ts trace)"), "{tag}: {stdout}");
            let runs = rows(&reports, "runs_");
            assert!(column(&runs, "oracle").iter().all(|o| o == "verimon"), "{tag}: {runs:?}");
            assert_eq!(column(&runs, "kinds"), vec!["-".to_string(); runs.len() - 1], "{tag}");
            let _ = std::fs::remove_dir_all(&reports);
        }
    }
    // tp 1 has no fact line: without the flag it never gets a timestamp, under
    // it ONCE [1,1] A holds there.
    let (out, reports) = verify("once_plain", logs[0].1, formulas[0], "in-order", &["--oracle", "both"]);
    assert_eq!(out.status.code(), Some(2), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("tp 1 never gets a timestamp"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
    let (out, reports) = verify("once_flag", logs[0].1, formulas[0], "in-order", &["--tp-eq-ts", "--oracle", "both"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stdout).contains("oracle:   2 timepoints, 2 tuples"), "{}", text(&out));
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

/// Without --tp-eq-ts the trace runs from time point 0 to the highest one
/// the input names, and verify refuses (exit 2, before any oracle or run) a
/// trace in which one of them never gets a timestamp, naming the first: a
/// skipped tp, one only a claim names, one whose fact lines carry no `ts=`,
/// one below the first fact, one only a WATERMARK beyond the facts names. A
/// timestamp line gives a time point without facts its timestamp.
#[test]
fn a_time_point_that_never_gets_a_timestamp_is_refused() {
    let formula = "ONCE [0,2] A(x0,x1)";
    for (name, log, tp) in [
        ("skipped", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=2, ts=3, x0=1, x1=1\n", 1),
        ("claimed", "A, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 1<\nA, tp=2, ts=3, x0=1, x1=1\n", 1),
        ("no_ts", "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=1, x1=1\nA, tp=2, ts=3, x0=1, x1=1\n", 1),
        ("below", "A, tp=2, ts=2, x0=1, x1=1\nA, tp=3, ts=3, x0=1, x1=1\n", 0),
        ("watermark", "A, tp=0, ts=0, x0=1, x1=1\n>WATERMARK 3<\n", 1),
    ] {
        let (out, reports) = verify(name, log, formula, "in-order", &["--oracle", "none"]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{name}: {}", text(&out));
        assert!(stderr.contains(&format!("cli: tp {tp} never gets a timestamp")) && stderr.contains("timestamp contract"), "{name}: {stderr}");
        assert!(!reports.read_dir().unwrap().any(|e| e.unwrap().file_name().to_string_lossy().starts_with("runs_")), "{name}: nothing ran");
        let _ = std::fs::remove_dir_all(&reports);
    }
    let (out, reports) = verify("stamped", STAMPED, formula, "in-order,reverse", &["--oracle", "invariance"]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&reports);
}

/// tp 1 has no facts and its timestamp from a timestamp line. `ONCE [0,2]
/// A` holds at tps 0 to 2.
const STAMPED: &str = "A, tp=0, ts=0, x0=1, x1=1\ntp=1, ts=2\nA, tp=2, ts=3, x0=1, x1=1\n";

/// An --oracle-file is VeriMon's output as given: runs that emit its
/// verdicts pass, and a file that lacks one makes every run's extra verdict
/// spurious.
#[test]
fn an_oracle_file_judges_the_runs() {
    let formula = "ONCE [0,2] A(x0,x1)";
    let scratch = std::env::temp_dir().join(format!("verify_refusals_oracle_file_{}.txt", std::process::id()));
    let file = scratch.to_str().unwrap();
    std::fs::write(&scratch, "@0 (time point 0): (1,1)\n@2 (time point 1): (1,1)\n@3 (time point 2): (1,1)\n").unwrap();
    let (out, reports) = verify("oracle_file", STAMPED, formula, "in-order,reverse", &["--oracle-file", file]);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out));
    let runs = rows(&reports, "runs_");
    assert_eq!((column(&runs, "oracle"), column(&runs, "kinds")), (vec!["verimon".to_string(); 2], vec!["-".to_string(); 2]));
    let _ = std::fs::remove_dir_all(&reports);
    std::fs::write(&scratch, "@0 (time point 0): (1,1)\n@3 (time point 2): (1,1)\n").unwrap();
    let (out, reports) = verify("oracle_file_short", STAMPED, formula, "in-order", &["--oracle-file", file, "--oracle", "verimon"]);
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    let runs = rows(&reports, "runs_");
    assert_eq!((column(&runs, "kinds"), column(&runs, "oracle_spurious")), (vec!["spurious".to_string()], vec!["1".to_string()]));
    let _ = std::fs::remove_dir_all(&reports);
    let _ = std::fs::remove_file(&scratch);
}
