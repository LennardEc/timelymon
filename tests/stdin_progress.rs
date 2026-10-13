//! --progress on stdin: after every step that took input TimelyMon finishes
//! processing it and prints `#progress N`, N = input lines read so far. The
//! counts rise, the last one is the number of input lines, and whatever the
//! lines up to N release (verdicts and SETTLED ranges) is printed before
//! `#progress N`. What lines 1..n release is read off the lockstep run (-l),
//! which drains after every claim and every fact that dates a time-point and
//! prints `Event count n` after line n.

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const SIG: &str = "p(x:int)\nq(x:int)\n";

/// Out-of-order facts under point claims and watermarks, with a malformed, an
/// empty and a malformed last line. 19 lines.
const INPUT: &str = "q, tp=0, ts=10, x=7\n\
                     q, tp=1, ts=50, x=5\n\
                     >ELAPSED 1 @ 50<\n\
                     not a fact\n\
                     p, tp=2, ts=100, x=1\n\
                     p, tp=2, ts=100, x=5\n\
                     >ELAPSED 2 @ 100<\n\
                     q, tp=0, ts=10, x=8\n\
                     \n\
                     >ELAPSED 0 @ 10<\n\
                     p, tp=3, ts=101, x=9\n\
                     q, tp=4, ts=105, x=9\n\
                     p, tp=4, ts=105, x=1\n\
                     p, tp=5, ts=130, x=4\n\
                     >WATERMARK 5<\n\
                     q, tp=6, ts=131, x=4\n\
                     p, tp=6, ts=131, x=4\n\
                     >WATERMARK 7<\n\
                     junk at the end\n";

const FORMULAS: [&str; 5] = [
    "p(x) AND NOT ONCE[1,60] q(x)",
    "p(x) AND ONCE[0,60] q(x)",
    "p(x) AND EVENTUALLY[0,10] q(x)",
    "(NOT q(x)) SINCE[0,40] p(x)",
    "z <- CNT x; (ONCE [0,30] p(x))",
];

/// A verdict `(valuation, tp)` or a settled time-point `("SETTLED", tp)`.
type Item = (String, usize);

/// The items of one output line, ranges expanded; None for other lines.
fn items(line: &str) -> Option<Vec<Item>> {
    let (value, tps) = line.rsplit_once(": Time point(s) ")?;
    let (lo, hi) = match tps.split_once('-') {
        Some((lo, hi)) => (lo.parse().ok()?, hi.parse().ok()?),
        None => (tps.parse().ok()?, tps.parse().ok()?),
    };
    Some((lo..=hi).map(|tp| (value.to_string(), tp)).collect())
}

/// Runs the binary on `input` and returns its stdout. With `pace` every line
/// is written on its own after that pause, so --eager-steps steps in between.
fn run(formula: &str, flags: &[&str], input: &[u8], pace: Option<Duration>) -> String {
    static RUN: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "tm_stdin_progress_{}_{}",
        std::process::id(),
        RUN.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let (sig, f) = (dir.join("sig.sig"), dir.join("f.mfotl"));
    std::fs::write(&sig, SIG).unwrap();
    std::fs::write(&f, formula).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(&f)
        .args(["--sig-file", sig.to_str().unwrap(), "-w", "1", "-m", "1"])
        .args(flags)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    let mut stdin = child.stdin.take().unwrap();
    match pace {
        None => stdin.write_all(input).unwrap(),
        Some(pause) => {
            for line in input.split_inclusive(|b| *b == b'\n') {
                std::thread::sleep(pause);
                stdin.write_all(line).unwrap();
                stdin.flush().unwrap();
            }
        }
    }
    drop(stdin);
    let out = child.wait_with_output().unwrap();
    std::fs::remove_dir_all(&dir).ok();
    assert!(out.status.success(), "{formula} {flags:?}: {:?}", out.status);
    String::from_utf8(out.stdout).unwrap()
}

/// The lockstep run's items with the input line they followed (usize::MAX:
/// released by the end of the input).
fn reference(formula: &str) -> Vec<(Item, usize)> {
    let out = run(formula, &["-l"], INPUT.as_bytes(), None);
    let (mut released, mut pending, mut counted) = (Vec::new(), Vec::new(), 0);
    for line in out.lines() {
        if let Some(n) = line.strip_prefix("Event count ") {
            counted += 1;
            // Every line is one event, so the count is the line number.
            assert_eq!(n.parse::<usize>().unwrap(), counted, "{formula}: {out}");
            released.extend(pending.drain(..).map(|item| (item, counted)));
        } else if let Some(found) = items(line) {
            pending.extend(found);
        }
    }
    assert_eq!(counted, INPUT.lines().count(), "{formula}: {out}");
    released.extend(pending.drain(..).map(|item| (item, usize::MAX)));
    released
}

#[test]
fn progress_follows_what_the_lines_release() {
    let lines = INPUT.lines().count();
    for formula in FORMULAS {
        let expected = reference(formula);
        let mut verdicts_expected: Vec<&Item> =
            expected.iter().map(|(item, _)| item).filter(|(v, _)| v != "SETTLED").collect();
        verdicts_expected.sort();
        assert!(!verdicts_expected.is_empty(), "{formula}: no verdicts to check");
        let configs: [(&[&str], Option<Duration>); 4] = [
            (&["--progress"], None),
            (&["--progress", "-S", "1"], None),
            (&["--progress", "-S", "2"], None),
            (&["--progress", "--eager-steps"], Some(Duration::from_millis(15))),
        ];
        for (flags, pace) in configs {
            let out = run(formula, flags, INPUT.as_bytes(), pace);
            let mut printed: BTreeSet<Item> = BTreeSet::new();
            let mut verdicts: Vec<Item> = Vec::new();
            let mut reports = Vec::new();
            for line in out.lines() {
                if let Some(n) = line.strip_prefix("#progress ") {
                    let n: usize = n.parse().unwrap();
                    assert!(reports.last().map_or(true, |&last| n > last), "{formula} {flags:?}: {out}");
                    reports.push(n);
                    for (item, at) in &expected {
                        assert!(
                            *at > n || printed.contains(item),
                            "{formula} {flags:?}: {item:?} (released by line {at}) missing before #progress {n}:\n{out}"
                        );
                    }
                } else if let Some(found) = items(line) {
                    verdicts.extend(found.iter().filter(|(v, _)| v != "SETTLED").cloned());
                    printed.extend(found);
                }
            }
            assert_eq!(reports.last(), Some(&lines), "{formula} {flags:?}: {out}");
            verdicts.sort();
            assert_eq!(verdicts.iter().collect::<Vec<_>>(), verdicts_expected, "{formula} {flags:?}");
        }
    }
}

/// Lines that give nothing count too: a line that is not UTF-8, empty and
/// malformed lines, also after the last fact.
#[test]
fn progress_counts_every_line_read() {
    let mut input = b"p, tp=0, ts=0, x=1\n\xff\xfe\n\np, tp=1, ts=1, x=2\n".to_vec();
    input.extend_from_slice(b"not a fact\n\nnot a fact either\n");
    for flags in [&["--progress"][..], &["--progress", "-S", "1"], &["--progress", "--eager-steps"]] {
        let out = run("p(x)", flags, &input, None);
        let reports: Vec<usize> =
            out.lines().filter_map(|l| l.strip_prefix("#progress ")).map(|n| n.parse().unwrap()).collect();
        assert!(reports.windows(2).all(|w| w[0] < w[1]), "{flags:?}: {out}");
        assert_eq!(reports.last(), Some(&7), "{flags:?}: {out}");
    }
}

#[test]
fn progress_is_refused_with_lockstep_and_with_a_file() {
    let status = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(["p(x)", "-m", "1", "-l", "--progress"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("timelymon binary");
    assert_eq!(status.code(), Some(2));
    let status = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(["p(x)", "data/does_not_matter.csv", "-m", "1", "--progress"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("timelymon binary");
    assert_eq!(status.code(), Some(2));
}
