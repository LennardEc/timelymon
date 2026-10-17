//! Bounded EVENTUALLY at a beta whose time point has no timestamp, through the
//! binary: the dates of the time points next to it bound its timestamp, and
//! the date that makes its window known places it (extends its run down to
//! the positions now inside the window), in that date's step. Before, a date
//! updated only the betas whose window reaches it, and such a beta waited for
//! an update that happened to find its key: a later date whose range reached
//! the key's band, as long as an older run of the key kept that band low.
//! Once due windows removed the older run, the verdict came later or never
//! (cases found by differential testing).
//!
//! Each input is such a case, fed line by line
//! (`-S 1 --progress`); every verdict must come once, before the `SETTLED`
//! line that covers its time point, and no later than the step of the line
//! whose date places it. The batch run (`-S 1000`) must give the same set.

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

/// A(1,0) at 48 and 73, undated; the watermark settles 0..=54, and the
/// run at 48 with it. 72's and 74's dates (line 7) bound 73 to [127, 129]: 72
/// lies in its window. 70's date (line 8) is incidental; without it, the
/// verdict at 72 came on no binary.
const F7: &str = "A, tp=48, x0=1, x1=0
>ELAPSED 50<
>ELAPSED 54<
>WATERMARK 55<
A, tp=73, x0=1, x1=0
>ELAPSED 72<
B, tp=74, ts=129, x0=2, x1=2
>ELAPSED 70<
";

#[test]
#[ignore = "its ELAPSED claims gave tps 50, 54, 70 and 72 their only timestamps; a claim carries none now, so the verdict at 72 cannot be decided"]
fn a_date_above_an_undated_beta_places_it() {
    let want = [(48, "(1,0)"), (72, "(1,0)"), (73, "(1,0)")];
    check("EVENTUALLY [0,3] A(x0,x1)", F7, &want, &[(72, "(1,0)", 7)]);
    let without_70: String = F7.lines().take(7).map(|l| format!("{l}\n")).collect();
    check("EVENTUALLY [0,3] A(x0,x1)", &without_70, &want, &[(72, "(1,0)", 7)]);
}

#[test]
#[ignore = "its ELAPSED claims gave tps 50, 54, 70 and 72 their only timestamps; a claim carries none now, so the verdict at 72 cannot be decided"]
fn the_aggregation_counts_a_placed_undated_beta() {
    let want = [(48, "(1,0)"), (72, "(1,0)"), (73, "(1,0)")];
    check("z <- CNT x0; x1 (EVENTUALLY [0,3] A(x0,x1))", F7, &want, &[]);
}

/// A(2,0) at 30 arrives undated after 29 is dated (63); 31's date (line 6)
/// bounds it to [63, 64]: 29 lies in its window. The verdict came with 26's
/// date (line 7) while the run at 12 kept the key's band low, else with 30's
/// own (line 8).
#[test]
#[ignore = "its ELAPSED claims gave tps 22, 26, 29, 30 and 31 their only timestamps; a claim carries none now, so the verdict at 29 cannot be decided"]
fn a_date_above_an_undated_beta_emits_with_it() {
    let input = "A, tp=12, ts=21, x0=2, x1=0
>ELAPSED 22<
>WATERMARK 26<
>ELAPSED 29<
A, tp=30, x0=2, x1=0
>ELAPSED 31<
>ELAPSED 26<
>ELAPSED 30<
";
    let want = [(12, "(2,0)"), (29, "(2,0)"), (30, "(2,0)")];
    check("EVENTUALLY [0,2] A(x0,x1)", input, &want, &[(29, "(2,0)", 6)]);
}

/// A(1,0) at 24 arrives undated after 22 is dated (30); 25's date (line
/// 11) bounds it to [30, 32]: 22 and the undated 23 lie in its window.
#[test]
#[ignore = "its ELAPSED claims gave tps 11-14, 16, 17, 22, 24 and 25 their only timestamps; a claim carries none now, so the verdicts at 12-14, 22 and 23 cannot be decided"]
fn a_date_above_an_undated_beta_reaches_undated_positions() {
    let input = "C, tp=10, ts=11, x0=1, x1=0
>ELAPSED 13<
>ELAPSED 14<
>ELAPSED 12<
>ELAPSED 16<
A, tp=15, ts=19, x0=1, x1=0
>ELAPSED 15<
>ELAPSED 11<
>ELAPSED 22<
A, tp=24, x0=1, x1=0
>ELAPSED 25<
>ELAPSED 17<
>ELAPSED 24<
";
    let want = [(12, "(1,0)"), (13, "(1,0)"), (14, "(1,0)"), (15, "(1,0)"), (22, "(1,0)"), (23, "(1,0)"), (24, "(1,0)")];
    check("EVENTUALLY [0,3] A(x0,x1)", input, &want, &[(22, "(1,0)", 11), (23, "(1,0)", 11)]);
}

/// B(1,3) at 72 arrives undated after 71 is dated (103); 73's date
/// (line 7) bounds it to [103, 104]: 70 (102) and 71 lie in its window. 66's
/// date (line 8) reached it only through the run at 60, which the watermark's
/// due windows remove.
#[test]
fn a_date_above_an_undated_beta_extends_its_run() {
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
