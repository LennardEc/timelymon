//! Timestamp lines through the binary: `tp=x, ts=y` names time point x with
//! timestamp y as a fact line at x with `ts=y` does, and adds no fact. A time
//! point that no fact names gets its timestamp and its verdicts from such a
//! line alone, in every mode that reads fact lines: a file (with and without
//! the timestamp warm-up) and stdin (one line per step, -S batching,
//! --progress, --eager-steps and the lockstep -l), at one and two workers,
//! with and without --tp-eq-ts.
//!
//! The verdicts at the empty time point are VeriMon's on the same trace in
//! MonPoly's log format (`@0 A(1,1)`, `@5`, `@9 A(2,2)`). And on a late-fact
//! fixture whose emptied time points are named by timestamp lines, every
//! formula gives exactly the verdicts it gives when a fact line of a
//! predicate no formula uses names them.

use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

mod common;

use common::{fixture, signature};

/// The modes a run reads its input in: (label, from a file, flags).
const MODES: &[(&str, bool, &[&str])] = &[
    ("file -t 0 -S 1", true, &["-t", "0", "-S", "1"]),
    ("file", true, &[]),
    ("stdin -S 1", false, &["-S", "1"]),
    ("stdin", false, &[]),
    ("stdin -S 1 --progress", false, &["-S", "1", "--progress"]),
    ("stdin --eager-steps", false, &["--eager-steps"]),
    ("stdin -l", false, &["-l"]),
];

const WORKERS: [&str; 2] = ["1", "2"];

/// One run of `policy` on `input` with `-m 0` output, through memcap at
/// 256 MB and 30 s: read from a file when `file`, else from stdin. Its exit
/// code, its verdict lines (each valuation list sorted, as the order within a
/// time point is not fixed) and its stderr.
fn run(policy: &str, input: &str, file: bool, workers: &str, flags: &[&str]) -> (Option<i32>, Vec<String>, String) {
    let flags: Vec<&str> = ["-m", "0"].iter().chain(flags).copied().collect();
    let (code, stdout, stderr) = run_raw(policy, input, file, workers, &flags);
    let verdicts = stdout
        .lines()
        .filter(|l| l.starts_with("(time point "))
        .map(|l| {
            let (head, tuples) = l.split_once(": ").unwrap();
            let mut tuples: Vec<&str> = tuples.split_whitespace().collect();
            tuples.sort_unstable();
            format!("{head}: {}", tuples.join(" "))
        })
        .collect();
    (code, verdicts, stderr)
}

/// One run of `policy` on `input` as [`run`] makes it, with the output mode
/// `flags` give: its exit code, its stdout and its stderr.
fn run_raw(policy: &str, input: &str, file: bool, workers: &str, flags: &[&str]) -> (Option<i32>, String, String) {
    static RUNS: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "timelymon_timestamp_lines_{}_{}.csv",
        std::process::id(),
        RUNS.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::write(&path, input).unwrap();
    let mut args = vec!["256", "256", "30", "--", env!("CARGO_BIN_EXE_timelymon"), policy];
    if file {
        args.push(path.to_str().unwrap());
    }
    args.extend(["--sig-file", signature(), "-w", workers]);
    args.extend(flags);
    let stdin = if file { Stdio::null() } else { Stdio::from(std::fs::File::open(&path).unwrap()) };
    let output = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args(&args)
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("memcap");
    std::fs::remove_file(&path).unwrap();
    (output.status.code(), String::from_utf8(output.stdout).unwrap(), String::from_utf8(output.stderr).unwrap())
}

/// `policy` on `input` gives `want` in every mode at every worker count,
/// with the flags `extra` added.
fn gives_everywhere(policy: &str, input: &str, extra: &[&str], want: &[&str]) {
    for workers in WORKERS {
        for (label, file, flags) in MODES {
            let flags: Vec<&str> = flags.iter().chain(extra).copied().collect();
            let (code, got, stderr) = run(policy, input, *file, workers, &flags);
            assert_eq!(code, Some(0), "`{policy}` / {label} / -w {workers}: {stderr}");
            assert_eq!(got, want, "`{policy}` / {label} / -w {workers}");
        }
    }
}

/// Time point 1 has no facts; its timestamp line alone names it.
const EMPTY_TP: &str = "A, tp=0, ts=0, x0=1, x1=1\ntp=1, ts=5\nA, tp=2, ts=9, x0=2, x1=2\n";

/// PREVIOUS, ONCE, EVENTUALLY and NEXT give their verdicts at the empty time
/// point, at its timestamp, as VeriMon does.
#[test]
fn an_empty_time_point_named_by_a_timestamp_line_gets_its_verdicts() {
    let cases: [(&str, &[&str]); 4] = [
        ("PREVIOUS [0,10] A(x0,x1)", &["(time point 1): (1,1)"]),
        (
            "ONCE [0,6] A(x0,x1)",
            &["(time point 0): (1,1)", "(time point 1): (1,1)", "(time point 2): (2,2)"],
        ),
        (
            "EVENTUALLY [0,5] A(x0,x1)",
            &["(time point 0): (1,1)", "(time point 1): (2,2)", "(time point 2): (2,2)"],
        ),
        ("NEXT [0,5] A(x0,x1)", &["(time point 1): (2,2)"]),
    ];
    for (policy, want) in cases {
        gives_everywhere(policy, EMPTY_TP, &[], want);
    }
}

/// Facts that come without `ts=` take their time point's timestamp from a
/// later line of it, a fact line or a timestamp line: a time point takes the
/// first `ts=` any of its lines carries, from a file as from stdin. In a
/// file, where consecutive lines of one time point form one segment, a `ts=`
/// on a later fact line of the segment counts as it counts on stdin, and so
/// does a timestamp line after it. `A, tp=1` followed by `A, tp=1, ts=5`,
/// and `A, tp=1` followed by `tp=1, ts=5`, give time point 1 the timestamp 5
/// in every mode: VeriMon on `@0 A(1,1)`, `@5 A(3,3) A(4,4)`, `@9 A(2,2)`
/// and on `@0 A(1,1)`, `@5 A(3,3)`, `@9 A(2,2)`.
#[test]
fn file_and_stdin_give_a_time_point_the_first_timestamp_its_lines_carry() {
    let later_fact = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=3, x1=3\nA, tp=1, ts=5, x0=4, x1=4\nA, tp=2, ts=9, x0=2, x1=2\n";
    let timestamp_line = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=3, x1=3\ntp=1, ts=5\nA, tp=2, ts=9, x0=2, x1=2\n";
    let cases: [(&str, &[&str], &[&str]); 4] = [
        (
            "PREVIOUS [0,10] A(x0,x1)",
            &["(time point 1): (1,1)", "(time point 2): (3,3) (4,4)"],
            &["(time point 1): (1,1)", "(time point 2): (3,3)"],
        ),
        (
            "ONCE [0,6] A(x0,x1)",
            &[
                "(time point 0): (1,1)",
                "(time point 1): (1,1) (3,3) (4,4)",
                "(time point 2): (2,2) (3,3) (4,4)",
            ],
            &["(time point 0): (1,1)", "(time point 1): (1,1) (3,3)", "(time point 2): (2,2) (3,3)"],
        ),
        (
            "EVENTUALLY [0,5] A(x0,x1)",
            &[
                "(time point 0): (1,1) (3,3) (4,4)",
                "(time point 1): (2,2) (3,3) (4,4)",
                "(time point 2): (2,2)",
            ],
            &["(time point 0): (1,1) (3,3)", "(time point 1): (2,2) (3,3)", "(time point 2): (2,2)"],
        ),
        (
            "NEXT [0,5] A(x0,x1)",
            &["(time point 0): (3,3) (4,4)", "(time point 1): (2,2)"],
            &["(time point 0): (3,3)", "(time point 1): (2,2)"],
        ),
    ];
    for (policy, want_later_fact, want_timestamp_line) in cases {
        gives_everywhere(policy, later_fact, &[], want_later_fact);
        gives_everywhere(policy, timestamp_line, &[], want_timestamp_line);
    }
}

/// Under --tp-eq-ts a timestamp line names its time point as a fact line
/// does: here it ends the trace at 4, with the empty time point 3 inside it.
/// One whose timestamp is not its time point breaks the promise and is
/// dropped with a warning, and names nothing. VeriMon on `@0 A(1,1)`, `@1`,
/// `@2 A(2,2)`, `@3`, `@4`.
#[test]
fn under_tp_eq_ts_a_timestamp_line_names_its_time_point() {
    let input = "A, tp=0, ts=0, x0=1, x1=1\ntp=1, ts=1\nA, tp=2, ts=2, x0=2, x1=2\ntp=4, ts=4\ntp=6, ts=7\n";
    let once: &[&str] = &[
        "(time point 0): (1,1)",
        "(time point 1): (1,1)",
        "(time point 2): (1,1) (2,2)",
        "(time point 3): (2,2)",
        "(time point 4): (2,2)",
    ];
    gives_everywhere("ONCE [0,2] A(x0,x1)", input, &["--tp-eq-ts"], once);
    gives_everywhere("PREVIOUS [1,1] A(x0,x1)", input, &["--tp-eq-ts"], &["(time point 1): (1,1)", "(time point 3): (2,2)"]);
    let (_, _, stderr) = run("ONCE [0,2] A(x0,x1)", input, false, "1", &["--tp-eq-ts"]);
    assert!(
        stderr.contains("warning: timestamp line at tp 6 has ts 7, but --tp-eq-ts promises ts = tp — dropped")
            && stderr.contains("source guard: 1 timestamp line(s) with ts != tp dropped (--tp-eq-ts)"),
        "{stderr}"
    );
}

/// The timestamp warm-up of a file pre-feeds only the timestamps the feed
/// gives: under --tp-eq-ts `tp=6, ts=7` breaks the promise and is dropped,
/// so it names no time point, and TRUE holds at 0 to 4 in a file with the
/// default warm-up as on stdin. The warm-up draws at random, so the file
/// runs ten times.
#[test]
fn the_warm_up_names_no_time_point_the_feed_drops() {
    let input = "A, tp=0, ts=0, x0=1, x1=1\ntp=1, ts=1\nA, tp=2, ts=2, x0=2, x1=2\ntp=4, ts=4\ntp=6, ts=7\n";
    let want: Vec<String> = (0..=4).map(|tp| format!("(time point {tp}): ")).collect();
    let (code, got, stderr) = run("TRUE", input, false, "1", &["--tp-eq-ts"]);
    assert_eq!((code, got), (Some(0), want.clone()), "stdin: {stderr}");
    for _ in 0..10 {
        let (code, got, stderr) = run("TRUE", input, true, "1", &["--tp-eq-ts"]);
        assert_eq!((code, got), (Some(0), want.clone()), "file: {stderr}");
    }
}

/// A timestamp line at a time point a claim settled is late, as a fact line
/// there is: dropped with a warning, so the claimed time point keeps the
/// timestamp it had (here none). Its verdict is the one that holds whatever
/// timestamp it has between its neighbours' (0 and 9): the fact at 0 lies
/// within 9 of it. A later timestamp line for a time point
/// that has one is ignored, as a fact line with another `ts=` is.
#[test]
fn a_late_or_second_timestamp_line_is_handled_as_a_fact_line_is() {
    let input = "A, tp=0, ts=0, x0=1, x1=1\n>ELAPSED 1<\ntp=1, ts=5\nA, tp=2, ts=9, x0=2, x1=2\ntp=2, ts=10\n";
    for (label, file, flags) in MODES.iter().filter(|(_, file, _)| !file) {
        let (code, got, stderr) = run("ONCE [0,9] A(x0,x1)", input, *file, "1", flags);
        assert_eq!(code, Some(0), "{label}: {stderr}");
        assert_eq!(
            got,
            ["(time point 0): (1,1)", "(time point 1): (1,1)", "(time point 2): (1,1) (2,2)"],
            "{label}"
        );
        assert!(
            stderr.contains("warning: timestamp line at already-elapsed tp 1 — dropped")
                && stderr.contains("source guard: 1 late timestamp line(s) dropped"),
            "{label}: {stderr}"
        );
    }
}

/// The late-fact fixture with every fact of the time points `EMPTIED`
/// removed and each of them named by one line where its first fact stood:
/// `line(tp, ts)`.
fn emptied(text: &str, line: impl Fn(usize, usize) -> String) -> String {
    const EMPTIED: std::ops::RangeInclusive<usize> = 100..=109;
    let mut out = String::new();
    let mut named = std::collections::BTreeSet::new();
    for l in text.lines() {
        let field = |key: &str| l.split(", ").find_map(|f| f.strip_prefix(key)).map(|v| v.parse::<usize>().unwrap());
        if let (Some(tp), Some(ts)) = (field("tp="), field("ts=")) {
            if EMPTIED.contains(&tp) {
                if named.insert(tp) {
                    out.push_str(&line(tp, ts));
                }
                continue;
            }
        }
        out.push_str(l);
        out.push('\n');
    }
    assert_eq!(named.len(), EMPTIED.count(), "every emptied time point had a fact");
    out
}

/// On the late-fact fixture (claims, a late fact) with ten emptied time
/// points, a timestamp line gives every formula the verdicts a fact line of
/// `Z`, which no formula uses, gives in its place.
#[test]
fn a_timestamp_line_gives_the_verdicts_a_fact_line_gives() {
    const FORMULAS: [&str; 12] = [
        "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)",
        "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
        "ONCE [2,5] A(x0,x1)",
        "EVENTUALLY [2,5] A(x0,x1)",
        "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)",
        "PREVIOUS [1,3] A(x0,x1)",
        "NEXT [1,1] A(x0,x1)",
        "A(x0,x1) SINCE [0,4] B(x0,x1)",
        "(NOT A(x0,x1)) SINCE [1,3] B(x0,x1)",
        "(NOT A(x0,x1)) UNTIL [2,5] B(x0,x1)",
        "z <- CNT x; y (EVENTUALLY [2,5] A(x,y))",
        "TRUE",
    ];
    let text = fixture("pf_straggler.csv");
    let stamped = emptied(&text, |tp, ts| format!("tp={tp}, ts={ts}\n"));
    let with_z = emptied(&text, |tp, ts| format!("Z, tp={tp}, ts={ts}\n"));
    let modes = [(MODES[0], "1"), (MODES[2], "1"), (MODES[1], "2"), (MODES[3], "2")];
    for policy in FORMULAS {
        for ((label, file, flags), workers) in modes {
            let (code, got, stderr) = run(policy, &stamped, file, workers, flags);
            assert_eq!(code, Some(0), "`{policy}` / {label} / -w {workers}: {stderr}");
            let (_, want, _) = run(policy, &with_z, file, workers, flags);
            assert!(!want.is_empty(), "`{policy}` gives verdicts");
            assert_eq!(got, want, "`{policy}` / {label} / -w {workers}");
        }
    }
}

/// A time point at the largest usize is refused on input, from a file and
/// on stdin, in every mode at every worker count: its line is reported and
/// skipped, as a line with a number beyond usize is, and so is a watermark
/// beyond i64, and the time point below it keeps its verdict. The open
/// element of the time domain is spelled with that number, and a time point
/// there lost its verdict and misread its timestamp; such a watermark
/// aborted the run. No SETTLED line names that number: at two workers,
/// `ONCE [0,3]`, `OR` and `EXISTS` announced it once.
#[test]
fn a_time_point_at_the_largest_usize_is_refused() {
    let refused = ["A, tp=18446744073709551615, ts=6, x0=2, x1=2", ">WATERMARK 9223372036854775808<", ">WATERMARK 18446744073709551615<"];
    let input = format!("A, tp=18446744073709551614, ts=5, x0=1, x1=1\n{}\n", refused.join("\n"));
    for workers in WORKERS {
        for (label, file, flags) in MODES {
            let (code, got, stderr) = run("ONCE [0,*) A(x0,x1)", &input, *file, workers, flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert_eq!(got, ["(time point 18446744073709551614): (1,1)"], "{label} / -w {workers}: {stderr}");
            for line in refused {
                assert!(stderr.contains(line), "{label} / -w {workers}: `{line}` is reported: {stderr}");
            }
            let flags: Vec<&str> = flags.iter().chain(&["-m", "1"]).copied().collect();
            for policy in ["ONCE [0,3] A(x0,x1)", "A(x0,x1) OR B(x0,x1)", "EXISTS x0. A(x0,x1)"] {
                let (code, stdout, stderr) = run_raw(policy, &input, *file, workers, &flags);
                assert_eq!(code, Some(0), "`{policy}` / {label} / -w {workers}: {stderr}");
                let settled: Vec<&str> = stdout.lines().filter(|l| l.starts_with("SETTLED")).collect();
                assert!(
                    settled.iter().all(|l| !l.contains("18446744073709551615"))
                        && settled.iter().any(|l| l.ends_with("18446744073709551614")),
                    "`{policy}` / {label} / -w {workers}: {settled:?}"
                );
            }
        }
    }
}

/// Under `--tp-eq-ts` a fact at the time point below the largest usize
/// names every time point up to it, and a watermark at the largest i64
/// settles the lower half of them: `ONCE [0,3]` gives its verdict at the
/// fact's time point and the run ends, in every mode at every worker count.
/// It ran until memcap killed it: a timestamp search over the time points of
/// the trace overflowed and walked them one by one from 0.
#[test]
fn a_trace_up_to_the_top_of_the_domain_ends_its_run() {
    let input = "A, tp=18446744073709551614, x0=1, x1=1\n>WATERMARK 9223372036854775807<\n";
    for workers in WORKERS {
        for (label, file, flags) in MODES {
            let flags: Vec<&str> = flags.iter().chain(&["--tp-eq-ts"]).copied().collect();
            let (code, got, stderr) = run("ONCE [0,3] A(x0,x1)", input, *file, workers, &flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert_eq!(got, ["(time point 18446744073709551614): (1,1)"], "{label} / -w {workers}: {stderr}");
        }
    }
}

/// The source checks the timestamp contract: every time point of the trace,
/// from 0 to the highest one named and with or without facts, gets its
/// timestamp before a WATERMARK, an ELAPSED claim or the end of the input
/// settles it. A run whose input breaks it goes on with its verdicts and
/// warns once on stderr, at the end, with the number of such time points.
/// Here the WATERMARK settles time point 1, whose fact has no timestamp, and
/// the end of the input settles 2, which no line names, and 4, whose fact has
/// no timestamp: three, in every mode at every worker count. An ELAPSED claim
/// counts the same way on stdin (a file ignores the claim). An input in
/// contract, with data before its timestamp, warns of nothing, and nor does
/// one under `--tp-eq-ts`, where every time point has its timestamp by the
/// promise.
#[test]
fn time_points_settled_without_a_timestamp_are_warned_about_once() {
    let warning = "time point(s) settled without a timestamp";
    let broken = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=2, x1=2\n>WATERMARK 2<\nA, tp=3, ts=5, x0=3, x1=3\nA, tp=4, x0=4, x1=4\n";
    let claimed = format!("{broken}>ELAPSED 6<\n");
    let in_contract = "A, tp=0, ts=0, x0=1, x1=1\nA, tp=1, x0=2, x1=2\ntp=1, ts=3\n>WATERMARK 2<\ntp=2, ts=4\nA, tp=3, ts=5, x0=3, x1=3\n";
    let tp_eq_ts = "A, tp=1, x0=2, x1=2\n>WATERMARK 2<\nA, tp=4, x0=4, x1=4\n>ELAPSED 6<\n";
    for workers in WORKERS {
        for (label, file, flags) in MODES {
            let (code, got, stderr) = run("A(x0,x1)", broken, *file, workers, flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert_eq!(got.len(), 4, "{label} / -w {workers}: {got:?}");
            assert_eq!(stderr.matches(warning).count(), 1, "{label} / -w {workers}: {stderr}");
            assert!(stderr.contains(&format!("warning: 3 {warning}")), "{label} / -w {workers}: {stderr}");
            let want = if *file { 3 } else { 5 };
            let (code, _, stderr) = run("A(x0,x1)", &claimed, *file, workers, flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert!(stderr.contains(&format!("warning: {want} {warning}")), "{label} / -w {workers}: {stderr}");
            let (code, got, stderr) = run("A(x0,x1)", in_contract, *file, workers, flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert_eq!(got.len(), 3, "{label} / -w {workers}: {got:?}");
            assert!(!stderr.contains(warning), "{label} / -w {workers}: {stderr}");
            let flags: Vec<&str> = flags.iter().chain(&["--tp-eq-ts"]).copied().collect();
            let (code, _, stderr) = run("A(x0,x1)", tp_eq_ts, *file, workers, &flags);
            assert_eq!(code, Some(0), "{label} / -w {workers}: {stderr}");
            assert!(!stderr.contains(warning), "{label} / -w {workers}: {stderr}");
        }
    }
}
