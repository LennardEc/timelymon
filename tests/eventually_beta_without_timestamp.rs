//! Bounded EVENTUALLY at a beta whose time point has no timestamp, through the
//! binary: the timestamps of the time points next to it bound its timestamp,
//! and the timestamp that makes its window known places it (extends its run
//! down to the positions now inside the window), in that timestamp's step.
//! Before, a new timestamp updated only the betas whose window reaches it, and
//! such a beta waited for an update that happened to find its key: a later
//! timestamp whose range reached the key's band, as long as an older run of
//! the key kept that band low. Once due windows removed the older run, the
//! verdict came later or never (found by differential testing).
//!
//! The input is such a case, fed line by line (`-S 1 --progress`); every
//! verdict must come once, before the `SETTLED` line that covers its time
//! point, and no later than the step of the line whose timestamp places it.
//! The batch run (`-S 1000`) must give the same set.

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

/// A run's verdicts, each with the number of input lines read before it was
/// printed (the last `#progress` value before it; 0 before the first).
struct Run {
    verdicts: Verdicts,
    read_before: Vec<(usize, String, usize)>,
}

fn time_points(tps: &str) -> std::ops::RangeInclusive<usize> {
    match tps.split_once('-') {
        Some((lo, hi)) => lo.parse().unwrap()..=hi.parse().unwrap(),
        None => tps.parse().unwrap()..=tps.parse().unwrap(),
    }
}

fn run(formula: &str, input: &str, step: &str) -> Run {
    let sig = format!("{}/data/Linear/sig.sig", env!("CARGO_MANIFEST_DIR"));
    let mut args = vec![formula, "-s", &sig, "-m", "1", "-w", "1", "-S", step];
    if step == "1" {
        args.push("--progress");
    }
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{formula} -S {step}: {}", output.status);
    let mut run = Run { verdicts: Verdicts::new(), read_before: Vec::new() };
    let mut settled: BTreeSet<usize> = BTreeSet::new();
    let mut read = 0;
    for line in String::from_utf8(output.stdout).unwrap().lines() {
        if let Some(n) = line.strip_prefix("#progress ") {
            read = n.trim().parse().unwrap();
            continue;
        }
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            settled.extend(time_points(tps));
            continue;
        }
        for tp in time_points(tps) {
            assert!(!settled.contains(&tp), "{formula}: {valuation} at {tp} after the SETTLED line covering it");
            assert!(run.verdicts.insert((tp, valuation.to_string())), "{formula}: {valuation} twice at {tp}");
            run.read_before.push((tp, valuation.to_string(), read));
        }
    }
    run
}

/// `formula` on `input` gives `want`, and the verdicts in `by` ((tp,
/// valuation, line)) come no later than the step of that input line.
fn check(formula: &str, input: &str, want: &[(usize, &str)], by: &[(usize, &str, usize)]) {
    let want: Verdicts = want.iter().map(|(tp, v)| (*tp, v.to_string())).collect();
    let stepped = run(formula, input, "1");
    assert_eq!(stepped.verdicts, want, "{formula} -S 1");
    for (tp, valuation, line) in by {
        let (_, _, read) = stepped
            .read_before
            .iter()
            .find(|(t, v, _)| t == tp && v == valuation)
            .unwrap();
        assert!(*read < *line, "{formula}: {valuation} at {tp} after line {read}, not by line {line}");
    }
    assert_eq!(run(formula, input, "1000").verdicts, want, "{formula} -S 1000");
}

/// B(1,3) at 72 arrives without a timestamp after 71 has one (103); 73's
/// timestamp (line 7) bounds it to [103, 104]: 70 (102) and 71 lie in its
/// window. 66's timestamp (line 8) reached it only through the run at 60,
/// which the watermark's due windows remove.
#[test]
fn a_timestamp_above_a_beta_without_one_extends_its_run() {
    let input = "C, tp=65, ts=96, x0=2, x1=1
B, tp=60, ts=89, x0=1, x1=3
A, tp=71, ts=103, x0=2, x1=3
>WATERMARK 65<
B, tp=72, x0=1, x1=3
B, tp=70, ts=102, x0=3, x1=2
A, tp=73, ts=104, x0=2, x1=2
A, tp=66, ts=96, x0=2, x1=1
";
    let want = [(60, "(1,3)"), (70, "(1,3)"), (70, "(3,2)"), (71, "(1,3)"), (72, "(1,3)")];
    check("EVENTUALLY [0,2] B(x0,x1)", input, &want, &[(70, "(1,3)", 7), (71, "(1,3)", 7)]);
}
