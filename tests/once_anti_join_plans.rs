//! `A AND NOT ONCE_I B` through the binary under its three plans: the default
//! asked join (ONCE's family asked by A's facts at their own time points), the
//! plain plan of ONCE followed by the anti-join (`--eager-asked-joins`), and
//! the fused anti-join of `--merged-connectives`, which takes the asked join
//! too. Each case runs line by line (`-l`, stdin), reading after which input
//! line each verdict appears (`Event count n`). The verdicts are the same
//! under every plan at one and two workers; none comes after the SETTLED line
//! that covers its time point; and at one worker the asked join gives each
//! verdict no later than the plain plan does.

mod common;

use std::collections::BTreeMap;

use common::{capped_run, time_points};

/// (time point, rendered valuation) -> the input line after which it came.
type Timed = BTreeMap<(usize, String), usize>;

/// One lockstep run of `formula` over the signature file `sig` on `input`,
/// with the flags `flags`: every verdict with the input line it followed.
/// Checks that each verdict comes once, and before its SETTLED line.
fn lockstep(formula: &str, sig: &str, input: &str, workers: &str, flags: &[&str]) -> Timed {
    let mut args = vec!["-w", workers, "-m", "1", "-l"];
    args.extend(flags);
    let run = capped_run(formula, sig, &args, input, "60");
    assert_eq!(run.code, Some(0), "`{formula}` {flags:?} -w {workers}: {}", run.stderr);
    let (mut timed, mut pending) = (Timed::new(), Vec::new());
    let mut settled = std::collections::BTreeSet::new();
    for line in run.stdout.lines() {
        if let Some(n) = line.strip_prefix("Event count ") {
            let n: usize = n.trim().parse().unwrap();
            for verdict in pending.drain(..) {
                assert!(timed.insert(verdict, n).is_none(), "`{formula}` {flags:?}: a verdict twice");
            }
            continue;
        }
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            settled.extend(time_points(tps));
            continue;
        }
        for tp in time_points(tps) {
            assert!(!settled.contains(&tp), "`{formula}` {flags:?} -w {workers}: {valuation} at {tp} after its SETTLED line");
            pending.push((tp, valuation.to_string()));
        }
    }
    // Verdicts printed after the last line (at the end of input) come last.
    let end = usize::MAX;
    for verdict in pending {
        assert!(timed.insert(verdict, end).is_none(), "`{formula}` {flags:?}: a verdict twice");
    }
    timed
}

/// The three plans agree at one and two workers, and at one worker the
/// asked join is never later than the plain plan. Returns the verdicts.
fn check(formula: &str, sig: &str, input: &str) -> Timed {
    let asked = lockstep(formula, sig, input, "1", &[]);
    let plain = lockstep(formula, sig, input, "1", &["--eager-asked-joins"]);
    let merged = lockstep(formula, sig, input, "1", &["--merged-connectives"]);
    let verdicts = |t: &Timed| t.keys().cloned().collect::<Vec<_>>();
    assert_eq!(verdicts(&asked), verdicts(&plain), "`{formula}`: the asked join and the plain plan");
    assert_eq!(verdicts(&merged), verdicts(&plain), "`{formula}`: the fused plan and the plain plan");
    for flags in [&[][..], &["--eager-asked-joins"][..], &["--merged-connectives"][..]] {
        let two = lockstep(formula, sig, input, "2", flags);
        assert_eq!(verdicts(&two), verdicts(&plain), "`{formula}` {flags:?} at two workers");
    }
    for (verdict, line) in &asked {
        let plain_line = plain[verdict];
        assert!(*line <= plain_line, "`{formula}`: {verdict:?} after line {line} asked, {plain_line} plain");
    }
    asked
}

fn repo(path: &str) -> String {
    format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))
}

/// The cases of past_window_dated_boundary.rs: a late fact below the
/// question's time point that lies outside its window, inside it, and below a
/// time point without its timestamp. The verdict lines are those the plain
/// plan pins there (5, none, 5).
#[test]
fn the_dated_boundary_cases() {
    let dir = std::env::temp_dir().join(format!("tm_once_anti_join_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let sig = dir.join("pq.sig");
    std::fs::write(&sig, "p(x:int)\nq(x:int)\n").unwrap();
    let sig = sig.to_str().unwrap();
    let formula = "p(x) AND NOT ONCE[1,60] q(x)";
    let outside = "q, tp=0, ts=10, x=7\nq, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=10, x=8\n>ELAPSED 0<\n";
    let inside = "q, tp=0, ts=45, x=7\nq, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=45, x=1\n>ELAPSED 0<\n";
    let undated = "q, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=10, x=8\n>ELAPSED 0<\n";
    let one = |line| Timed::from([((2, "(1)".to_string()), line)]);
    assert_eq!(check(formula, sig, outside), one(5));
    assert_eq!(check(formula, sig, inside), Timed::new());
    assert_eq!(check(formula, sig, undated), one(5));
}

/// once-2's fixture: late facts below settled time points.
#[test]
fn the_late_fact_fixture() {
    let input = std::fs::read_to_string(repo("data/Regression/pf_straggler.csv")).unwrap();
    let sig = repo("data/Regression/pf_straggler.sig");
    for formula in ["A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))", "A(x0,x1) AND NOT (ONCE [1,2] B(x0,x1))"] {
        assert!(!check(formula, &sig, &input).is_empty(), "`{formula}`: no verdict");
    }
}

/// A random trace with watermarks: bounded and unbounded windows.
#[test]
fn the_random_watermarked_fixture() {
    let input = std::fs::read_to_string(repo("data/OpenBugs/t11_rand.csv")).unwrap();
    let sig = repo("data/Linear/sig.sig");
    for formula in [
        "A(x0,x1) AND NOT (ONCE [1,3] B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [0,0] B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [0,*) B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [2,*) B(x0,x1))",
    ] {
        check(formula, &sig, &input);
    }
}
