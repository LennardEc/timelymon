//! Bounded ONCE at a beta whose time point has no timestamp, through the
//! binary: the dates of the time points next to it bound its timestamp, and
//! the date that makes its window known places it, in that date's step. A
//! date updated only the betas whose window reaches it, so such a beta waited
//! for an update that happened to find its key, which could come after a
//! watermark had settled its verdicts' time points: ONCE then printed a
//! verdict below its own output frontier. A consumer that trusts its input
//! frontier, as every settled-set reader does, lost what that verdict derives
//! (found by differential testing: EVENTUALLY [0,3] over ONCE [1,2], whose
//! history went b back from the settled stretch before the verdict came).
//!
//! The input is that case, fed line by line (`-S 1
//! --progress`); every verdict must come once, before the `SETTLED` line that
//! covers its time point, and no later than the step of the line whose date
//! places it. The batch run (`-S 1000`) must give the same set.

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

/// A(0,2) at 358 and A(2,1) at 357 arrive undated, 359 is dated 610 with
/// it; 357's date (line 5) bounds 358 to [609, 610], so 360 (611) lies in its
/// window for ONCE [1,2]. The watermark (line 7) settles 0..=361; the verdict
/// at 360 came with the fact at 370 (line 8).
const F8: &str = "A, tp=358, x0=0, x1=2
A, tp=357, x0=2, x1=1
A, tp=359, ts=610, x0=1, x1=1
>ELAPSED 360<
>ELAPSED 357<
>ELAPSED 361<
>WATERMARK 362<
A, tp=370, ts=622, x0=0, x1=1
";

#[test]
#[ignore = "its ELAPSED claims gave tps 357, 360 and 361 their only timestamps; a claim carries none now, so no verdict of this input can be decided"]
fn a_date_below_an_undated_beta_places_it() {
    let want = [(359, "(2,1)"), (360, "(0,2)"), (360, "(1,1)"), (360, "(2,1)")];
    check("ONCE [1,2] A(x0,x1)", F8, &want, &[(360, "(0,2)", 5)]);
}

/// The aggregation releases 360 once its window is settled (line 7), with the
/// placed beta counted; it came after its SETTLED line, at the end of input.
#[test]
#[ignore = "its ELAPSED claims gave tps 357, 360 and 361 their only timestamps; a claim carries none now, so no verdict of this input can be decided"]
fn the_aggregation_counts_a_placed_undated_beta() {
    let want = [(359, "(1,1)"), (360, "(1,2)"), (360, "(2,1)")];
    check("z <- CNT x0; x1 (ONCE [1,2] A(x0,x1))", F8, &want, &[(360, "(1,2)", 7)]);
}

/// The EVENTUALLY above it reads the verdict at 360 while 357..=359 are still
/// in its history.
#[test]
#[ignore = "its ELAPSED claims gave tps 357, 360 and 361 their only timestamps; a claim carries none now, so no verdict of this input can be decided"]
fn a_consumer_gets_the_verdict_before_its_frontier_passes() {
    let want: Vec<(usize, &str)> = (357..=360).flat_map(|tp| [(tp, "(0,2)"), (tp, "(1,1)"), (tp, "(2,1)")]).collect();
    check("EVENTUALLY [0,3] (ONCE [1,2] A(x0,x1))", F8, &want, &[]);
}
