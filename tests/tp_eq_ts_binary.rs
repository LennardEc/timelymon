//! `--tp-eq-ts` through the binary: every time point of the trace (from the
//! lowest to the highest time point a fact, an ELAPSED claim or a WATERMARK
//! names while it is live) has its number as its timestamp. The verdicts are
//! those of the run without the flag on the same input with a line that gives
//! each of these time points its number first, so the empty time points and
//! the time points only a claim settles have a timestamp there too, at the
//! time points of the trace: without the flag a time point below the lowest
//! named one still exists, without a timestamp, and an operator whose window
//! holds whatever its timestamp gives a verdict there (EVENTUALLY [0,*)); under
//! the flag the trace starts at the lowest named time point. The library's
//! equivalence tests run in test builds, where the operators on the identity
//! still run their per-time-message sweep (to check that it changes nothing);
//! the binary is built without it and skips the sweep, which is what this
//! covers.
//!
//! Each case feeds a late-fact fixture (`pf_straggler.csv`,
//! `pf_straggler_mid.csv`) on stdin (`-w 1 -m 1 -S 1`): as it is, closed by a
//! WATERMARK above the trace, and moved up to start at 10 with and without a
//! leading WATERMARK; with ten empty time points that no line names, left
//! pending, closed by a WATERMARK, and without claims; and once without its
//! ELAPSED claims at the default step.

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::OnceLock;

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

const FORMULAS: [&str; 40] = [
    "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)",
    "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
    "B(x0,x1) AND ONCE [1,4] (C(x0,x1) AND ONCE [1,3] A(x0,x1))",
    "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)",
    "B(x0,x1) AND EVENTUALLY [2,5] A(x0,x1)",
    "B(x0,x1) AND NOT (EVENTUALLY [0,2] (ONCE [1,2] A(x0,x1)))",
    "(ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))) AND B(x0,x1)",
    "A(x0,x1) AND NOT (ONCE [0,3] (EVENTUALLY [2,5] B(x0,x1)))",
    "(EVENTUALLY [0,*) B(x0,x1)) AND NOT (EVENTUALLY [2,5] A(x0,x1))",
    "ONCE [2,5] A(x0,x1)",
    "EVENTUALLY [2,5] A(x0,x1)",
    "EVENTUALLY [0,3] (ONCE [2,4] A(x0,x1))",
    "ONCE [0,3] (EVENTUALLY [2,5] A(x0,x1))",
    "z <- SUM x; y (EVENTUALLY [0,3] (ONCE [0,2] A(x,y)))",
    "(NOT A(x0,x1)) UNTIL [0,4] (ONCE [1,2] B(x0,x1))",
    "(ONCE [0,20] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))",
    "(EVENTUALLY [0,20] A(x0,x1)) AND NOT (EVENTUALLY [2,5] B(x0,x1))",
    "(ONCE [0,*) A(x0,x1)) AND (EVENTUALLY [2,5] B(x0,x1))",
    "B(x0,x1) AND ONCE [1,3] (ONCE [0,20] A(x0,x1))",
    "B(x0,x1) AND EVENTUALLY [1,3] (EVENTUALLY [0,20] A(x0,x1))",
    "((ONCE [0,20] A(x0,x1)) AND NOT B(x0,x1)) AND (ONCE [1,3] C(x0,x1))",
    "B(x0,x1) AND ONCE [2,20] A(x0,x1)",
    "B(x0,x1) AND NOT EVENTUALLY [0,20] A(x0,x1)",
    "A(x0,x1) SINCE [0,4] B(x0,x1)",
    "A(x0,x1) SINCE [2,*) B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [1,3] B(x0,x1)",
    "C(x0,x1) AND ((NOT A(x0,x1)) SINCE [2,6] B(x0,x1))",
    "A(x0,x1) UNTIL [1,4] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [2,5] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [1,*) B(x0,x1)",
    "z <- CNT x; y (A(x,y) SINCE [0,4] B(x,y))",
    "z <- MAX x; y (A(x,y) UNTIL [1,4] B(x,y))",
    "z <- CNT x; y (EVENTUALLY [2,5] A(x,y))",
    "EVENTUALLY [0,*) A(x0,x1)",
    "NEXT [1,1] A(x0,x1)",
    // TRUE and `x = c` hold only inside the trace, and so do SINCE, its
    // negation and the lazy negated SINCE join over them.
    "TRUE",
    "(NOT A(1,1)) SINCE [2,5] TRUE",
    "A(1,1) SINCE [1,3] TRUE",
    "(NOT A(x0,x0)) SINCE [2,5] x0 = 1",
    "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [1,3] (x0 = 0 AND x1 = 0))",
];

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// Every time point and timestamp of a fixture moved up by `by`.
fn shifted(text: &str, by: usize) -> String {
    let mut out = String::new();
    for line in text.lines() {
        if let Some(claim) = line.strip_prefix(">ELAPSED ") {
            let tp: usize = claim.trim_end_matches('<').trim().parse().unwrap();
            out.push_str(&format!(">ELAPSED {}<\n", tp + by));
            continue;
        }
        // `A, tp=0, ts=0, x0=2, x1=1`
        let fields: Vec<String> = line
            .split(", ")
            .map(|f| match f.split_once('=') {
                Some((k @ ("tp" | "ts"), v)) => format!("{k}={}", v.parse::<usize>().unwrap() + by),
                _ => f.to_string(),
            })
            .collect();
        out.push_str(&fields.join(", "));
        out.push('\n');
    }
    out
}

/// The fixture without a line at the time points `lo..=hi`, to which no line
/// then gives a timestamp; with `watermark`, a WATERMARK above them right
/// after them.
fn gapped(text: &str, lo: usize, hi: usize, watermark: bool) -> String {
    let tp_of = |line: &str| -> usize {
        match line.strip_prefix(">ELAPSED ") {
            Some(claim) => claim.trim_end_matches('<').trim().parse().unwrap(),
            None => line.split(", ").find_map(|f| f.strip_prefix("tp=")).unwrap().parse().unwrap(),
        }
    };
    let mut out = String::new();
    let mut closed = !watermark;
    for line in text.lines() {
        let tp = tp_of(line);
        if (lo..=hi).contains(&tp) {
            continue;
        }
        if tp > hi && !closed {
            out.push_str(&format!(">WATERMARK {}<\n", hi + 1));
            closed = true;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

/// The time points `--tp-eq-ts` gives their number as their timestamp: from
/// the lowest to the highest time point a line names while it is live (not
/// settled by an earlier claim): a fact its own, an ELAPSED claim the one it
/// settles, a WATERMARK w the highest one it settles, w - 1. A WATERMARK
/// that does not advance is ignored.
fn trace_bounds(text: &str) -> Option<(usize, usize)> {
    let mut range: Option<(usize, usize)> = None;
    let mut claimed = BTreeSet::new();
    let mut watermark = 0usize;
    for line in text.lines() {
        let named = if let Some(w) = line.strip_prefix(">WATERMARK ") {
            let w: usize = w.trim_end_matches('<').trim().parse().unwrap();
            if w < watermark {
                continue;
            }
            let top = w.checked_sub(1);
            if top.is_some_and(|t| t < watermark || claimed.contains(&t)) {
                watermark = w;
                continue;
            }
            watermark = w;
            top
        } else if let Some(claim) = line.strip_prefix(">ELAPSED ") {
            let tp: usize = claim.trim_end_matches('<').trim().parse().unwrap();
            let live = tp >= watermark && claimed.insert(tp);
            live.then_some(tp)
        } else {
            let tp: usize = line.split(", ").find_map(|f| f.strip_prefix("tp=")).unwrap().parse().unwrap();
            (tp >= watermark && !claimed.contains(&tp)).then_some(tp)
        };
        if let Some(tp) = named {
            range = Some(range.map_or((tp, tp), |(lo, hi)| (lo.min(tp), hi.max(tp))));
        }
    }
    range
}

/// `text` with a line first for every time point of its trace,
/// which gives the time point its number as its timestamp: `Z` (declared in
/// [`signature`]) holds in no formula, so the line gives the run without the
/// flag the timestamps the flag gives.
fn with_identity_timestamps(text: &str) -> String {
    let mut out = String::new();
    if let Some((lo, hi)) = trace_bounds(text) {
        for tp in lo..=hi {
            out.push_str(&format!("Z, tp={tp}, ts={tp}\n"));
        }
    }
    out + text
}

/// The fixtures' signature and `Z()`, the predicate of the lines that give
/// the run without the flag the timestamps the flag gives: declared, a `Z`
/// line is a record like any other, not one the signature check drops.
fn signature() -> &'static str {
    static SIGNATURE: OnceLock<String> = OnceLock::new();
    SIGNATURE.get_or_init(|| {
        let path = std::env::temp_dir().join(format!("tp_eq_ts_binary_{}.sig", std::process::id()));
        std::fs::write(&path, format!("{}\nZ()\n", fixture("pf_straggler.sig").trim_end())).unwrap();
        path.to_string_lossy().into_owned()
    })
}

/// Every verdict of `policy` on `input`, with or without the flag.
fn run(policy: &str, input: &str, step: &str, tp_eq_ts: bool) -> Verdicts {
    run_with(policy, input, step, if tp_eq_ts { &["--tp-eq-ts"] } else { &[] })
}

/// Every verdict of `policy` on `input` with the flags `extra`.
fn run_with(policy: &str, input: &str, step: &str, extra: &[&str]) -> Verdicts {
    let mut args = vec![policy, "--sig-file", signature(), "-w", "1", "-m", "1", "-S", step];
    args.extend(extra);
    let tp_eq_ts = extra.contains(&"--tp-eq-ts");
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "`{policy}` (tp = ts {tp_eq_ts}): {}", output.status);
    let mut verdicts = Verdicts::new();
    for line in String::from_utf8(output.stdout).unwrap().lines() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            continue;
        }
        let (lo, hi) = match tps.split_once('-') {
            Some((lo, hi)) => (lo.parse().unwrap(), hi.parse().unwrap()),
            None => (tps.parse().unwrap(), tps.parse().unwrap()),
        };
        verdicts.extend((lo..=hi).map(|tp: usize| (tp, valuation.to_string())));
    }
    verdicts
}

/// Every formula on `input` gives the same verdicts with the flag as without
/// it on the input whose trace has its timestamps, at the time points of the
/// trace, and most give some.
fn same_verdicts(case: &str, input: &str, step: &str) {
    let completed = with_identity_timestamps(input);
    let (lowest, highest) = trace_bounds(input).expect("a trace");
    let mut nonempty = 0;
    for policy in FORMULAS {
        let expected: Verdicts =
            run(policy, &completed, step, false).into_iter().filter(|(tp, _)| (lowest..=highest).contains(tp)).collect();
        let tp_eq_ts = run(policy, input, step, true);
        assert_eq!(
            expected, tp_eq_ts,
            "`{policy}` on {case}: missing under --tp-eq-ts {:?}, extra {:?}",
            expected.difference(&tp_eq_ts).collect::<Vec<_>>(),
            tp_eq_ts.difference(&expected).collect::<Vec<_>>()
        );
        nonempty += !expected.is_empty() as usize;
    }
    assert!(nonempty > FORMULAS.len() / 2, "{case}: only {nonempty} formulas had verdicts");
}

#[test]
fn tp_eq_ts_binary_on_the_late_fact_fixtures() {
    for name in ["pf_straggler.csv", "pf_straggler_mid.csv"] {
        same_verdicts(name, &fixture(name), "1");
    }
}

/// The WATERMARK names tp 309: tps 300-309, which no fact names, have their
/// numbers as timestamps, and the time domain ends at 309.
#[test]
fn tp_eq_ts_binary_with_a_closing_watermark() {
    same_verdicts("pf_straggler_mid + WATERMARK 310", &(fixture("pf_straggler_mid.csv") + ">WATERMARK 310<\n"), "1");
}

/// No time point below 10 has a timestamp, but for 9 where the leading
/// WATERMARK names it.
#[test]
fn tp_eq_ts_binary_from_10() {
    let input = shifted(&fixture("pf_straggler_mid.csv"), 10);
    same_verdicts("pf_straggler_mid from 10", &input, "1");
    same_verdicts("pf_straggler_mid from 10 after WATERMARK 10", &(">WATERMARK 10<\n".to_string() + &input), "1");
}

/// Time points 100-109 have no line: they are empty time points of the trace,
/// each with its number as timestamp (without the flag their timestamps lie
/// in an interval).
#[test]
fn tp_eq_ts_binary_with_a_gap() {
    let text = fixture("pf_straggler_mid.csv");
    same_verdicts("pf_straggler_mid, gap pending", &gapped(&text, 100, 109, false), "1");
    same_verdicts("pf_straggler_mid, gap closed by WATERMARK 110", &gapped(&text, 100, 109, true), "1");
    let facts: String = text.lines().filter(|l| !l.starts_with('>')).map(|l| format!("{l}\n")).collect();
    same_verdicts("pf_straggler_mid without claims, gap", &gapped(&facts, 100, 109, false), "1");
}

/// The smallest gap: tps 2-4 have no line. Without the flag their timestamps
/// lie in [1,5], where ONCE [0,20] A holds and ONCE [1,3] B does not; under
/// the flag each has its number, both hold, and so does the join.
#[test]
fn tp_eq_ts_binary_window_next_to_a_window_across_a_gap() {
    let input = "A, tp=0, ts=0, x0=1, x1=1\nB, tp=1, ts=1, x0=1, x1=1\nA, tp=5, ts=5, x0=9, x1=9\n";
    let policy = "(ONCE [0,20] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))";
    assert_eq!(run(policy, input, "1", false), Verdicts::new());
    let joined: Verdicts = (2..=4).map(|tp| (tp, "(1,1)".to_string())).collect();
    assert_eq!(run(policy, input, "1", true), joined);
    assert_eq!(run(policy, &with_identity_timestamps(input), "1", false), joined);
}

/// A trace that starts at 10: TRUE and `x = c` hold from 10 on, not from 0,
/// and no verdict of SINCE, its negation or the negated SINCE joined with B
/// (lazily, and with `--eager-neg-since`) rests on a time point below 10.
#[test]
fn tp_eq_ts_binary_a_leaf_that_holds_everywhere_starts_with_the_trace() {
    let b_a_b = "B, tp=10, ts=10, x0=0, x1=0\nA, tp=12, ts=12, x0=1, x1=1\nB, tp=14, ts=14, x0=0, x1=0\n";
    let a_b = "A, tp=10, ts=10, x0=1, x1=1\nB, tp=12, ts=12, x0=0, x1=0\n";
    let b_a = "B, tp=10, ts=10, x0=0, x1=0\nA, tp=12, ts=12, x0=5, x1=5\n";
    let at = |valuation: &str, tps: std::ops::RangeInclusive<usize>| -> Verdicts {
        tps.map(|tp| (tp, valuation.to_string())).collect()
    };
    let lazy_join = "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [1,3] (x0 = 0 AND x1 = 0))";
    let cases: [(&str, &str, &[&str], Verdicts); 7] = [
        ("TRUE", b_a_b, &[], at("()", 10..=14)),
        ("x0 = 1", b_a_b, &[], at("(1)", 10..=14)),
        ("(NOT A(1,1)) SINCE [2,5] TRUE", b_a_b, &[], at("()", 14..=14)),
        ("A(1,1) SINCE [1,3] TRUE", a_b, &[], Verdicts::new()),
        ("(NOT A(x0,x0)) SINCE [2,5] x0 = 1", a_b, &[], at("(1)", 12..=12)),
        (lazy_join, b_a, &[], Verdicts::new()),
        (lazy_join, b_a, &["--eager-neg-since"], Verdicts::new()),
    ];
    for (policy, input, extra, expected) in cases {
        for step in ["1", "1000"] {
            let flags: Vec<&str> = extra.iter().copied().chain(["--tp-eq-ts"]).collect();
            assert_eq!(run_with(policy, input, step, &flags), expected, "`{policy}` {extra:?} -S {step}");
        }
    }
}

/// Facts alone give every time point its timestamp; no claim, the default step.
#[test]
fn tp_eq_ts_binary_without_claims() {
    let input: String = fixture("pf_straggler.csv")
        .lines()
        .filter(|l| !l.starts_with('>'))
        .map(|l| format!("{l}\n"))
        .collect();
    same_verdicts("pf_straggler without claims", &input, "1000");
}

/// One run of `policy` on `input` under the flag, through memcap at 256 MB
/// and 30 s, one fact per step: its exit code, its stdout and the highest
/// total footprint (MB).
fn capped(policy: &str, input: &str, workers: &str, extra: &[&str]) -> (Option<i32>, String, usize) {
    capped_with(policy, input, workers, "1", "30", extra)
}

/// [`capped`] with `-S step` and a time limit of `seconds`. The input is
/// written from a thread of its own, so a run that prints while it reads
/// cannot stall on a full pipe.
fn capped_with(
    policy: &str,
    input: &str,
    workers: &str,
    step: &str,
    seconds: &str,
    extra: &[&str],
) -> (Option<i32>, String, usize) {
    static RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let peak = std::env::temp_dir().join(format!("tp_eq_ts_binary_peak_{}_{run}", std::process::id()));
    let mut args = vec!["256", "256", seconds, "--peak", peak.to_str().unwrap(), "--", env!("CARGO_BIN_EXE_timelymon")];
    args.extend([policy, "--sig-file", signature(), "-w", workers, "-m", "1", "-S", step, "--tp-eq-ts"]);
    args.extend(extra);
    let mut child = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args(&args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("memcap");
    let mut stdin = child.stdin.take().unwrap();
    let input = input.to_string();
    let writer = std::thread::spawn(move || {
        // A run stopped by memcap closes the pipe early.
        let _ = stdin.write_all(input.as_bytes());
    });
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    let total = std::fs::read_to_string(&peak)
        .ok()
        .and_then(|p| p.split_whitespace().find_map(|f| f.strip_prefix("peak_total_mb=")?.parse().ok()))
        .unwrap_or(0);
    (output.status.code(), String::from_utf8(output.stdout).unwrap(), total)
}

/// The verdicts of `-m 1` output by valuation, as merged ranges: a range of
/// ten billion time points stays one pair.
fn merged_ranges(stdout: &str) -> std::collections::BTreeMap<String, Vec<(usize, usize)>> {
    let mut by_valuation: std::collections::BTreeMap<String, Vec<(usize, usize)>> = Default::default();
    for line in stdout.lines() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            continue;
        }
        let (lo, hi) = match tps.split_once('-') {
            Some((lo, hi)) => (lo.parse().unwrap(), hi.parse().unwrap()),
            None => (tps.parse().unwrap(), tps.parse().unwrap()),
        };
        by_valuation.entry(valuation.to_string()).or_default().push((lo, hi));
    }
    for ranges in by_valuation.values_mut() {
        ranges.sort_unstable();
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for (lo, hi) in ranges.drain(..) {
            match merged.last_mut() {
                Some((_, last)) if lo <= *last + 1 => *last = (*last).max(hi),
                _ => merged.push((lo, hi)),
            }
        }
        *ranges = merged;
    }
    by_valuation
}

/// A claim ten billion time points away adds them to the trace as one time
/// message: the run finishes under 256 MB with every verdict, the ones over
/// the claimed stretch as one range. A fact and a claim far above it closed by
/// a WATERMARK; the same claim before the fact (the time points between join
/// with the fact); and a WATERMARK far below a fact. At one and two workers.
/// Not here: a formula whose verdicts over the stretch feed another temporal
/// operator or a cross product, which take them time point by time point; and
/// the LETPAST below on the last input, whose cycle advances one time point
/// per round across the stretch below the fact (constant memory, about 10 us
/// a time point here, the same before time messages named ranges).
#[test]
fn tp_eq_ts_binary_claims_ten_billion_time_points_away_in_constant_memory() {
    const FAR: usize = 10_000_000_000;
    let fact = |p: &str, tp: usize| format!("{p}, tp={tp}, ts={tp}, x0=1, x1=1\n");
    let above = fact("A", 0) + &fact("B", 0) + &format!(">ELAPSED {FAR}<\n>WATERMARK {}<\n", FAR + 1);
    let before_the_fact = format!(">ELAPSED {FAR}<\n") + &fact("A", 0) + &fact("B", 0);
    let below = fact("B", FAR) + &fact("A", FAR) + ">WATERMARK 5<\n";
    let on = |valuation: &str, ranges: &[(usize, usize)]| (valuation.to_string(), ranges.to_vec());
    // (formula, verdicts after the fact at 0, verdicts with the fact at FAR)
    let cases: [(&str, Vec<(String, Vec<(usize, usize)>)>, Vec<(String, Vec<(usize, usize)>)>); 11] = [
        ("TRUE", vec![on("()", &[(0, FAR)])], vec![on("()", &[(4, FAR)])]),
        ("A(x0,x1)", vec![on("(1,1)", &[(0, 0)])], vec![on("(1,1)", &[(FAR, FAR)])]),
        ("ONCE [2,5] A(x0,x1)", vec![on("(1,1)", &[(2, 5)])], vec![]),
        ("ONCE [0,*) A(x0,x1)", vec![on("(1,1)", &[(0, FAR)])], vec![on("(1,1)", &[(FAR, FAR)])]),
        ("PREVIOUS A(x0,x1)", vec![on("(1,1)", &[(1, 1)])], vec![]),
        ("NEXT A(x0,x1)", vec![], vec![on("(1,1)", &[(FAR - 1, FAR - 1)])]),
        ("EVENTUALLY [0,3] A(x0,x1)", vec![on("(1,1)", &[(0, 0)])], vec![on("(1,1)", &[(FAR - 3, FAR)])]),
        ("A(x0,x1) SINCE [0,5] B(x0,x1)", vec![on("(1,1)", &[(0, 0)])], vec![on("(1,1)", &[(FAR, FAR)])]),
        ("(NOT A(x0,x1)) SINCE [0,*) B(x0,x1)", vec![on("(1,1)", &[(0, FAR)])], vec![on("(1,1)", &[(FAR, FAR)])]),
        ("c <- CNT x0 A(x0,x1)", vec![on("(0)", &[(1, FAR)]), on("(1)", &[(0, 0)])], vec![on("(0)", &[(4, FAR - 1)]), on("(1)", &[(FAR, FAR)])]),
        ("LETPAST r(x0) = A(x0,x0) AND NOT PREVIOUS r(x0) IN r(x0)", vec![on("(1)", &[(0, 0)])], vec![]),
    ];
    for (policy, at_zero, at_far) in cases {
        let inputs = [("above", &above, Some(at_zero.clone())), ("before the fact", &before_the_fact, Some(at_zero)), ("below", &below, (!policy.starts_with("LETPAST")).then_some(at_far))];
        for (name, input, expected) in inputs {
            let Some(expected) = expected else { continue };
            for workers in ["1", "2"] {
                let (code, stdout, total) = capped(policy, input, workers, &[]);
                assert_eq!(code, Some(0), "`{policy}` {name} -w {workers}: {stdout}");
                assert!(total < 64, "`{policy}` {name} -w {workers}: {total} MB");
                assert_eq!(merged_ranges(&stdout).into_iter().collect::<Vec<_>>(), expected, "`{policy}` {name} -w {workers}");
            }
        }
    }
}

/// A grouped count over a negated SINCE that holds its verdicts back until
/// the input ends: meanwhile the aggregation holds the time message of each
/// of the 20,000 time points, and then releases them all at once. Each one is
/// touched when it is heard and when it is released, and the operand's
/// message with the held-back verdicts stays held until then, so the run takes
/// about a second, as before the aggregations released by runs; at 5,000 time
/// points their first version took close to a minute. The count is 1 at every
/// time point. One worker only: at two the negated SINCE on its own takes more
/// than a minute already on 2,000 time points, with the first binary that
/// released by runs and before it.
#[test]
fn tp_eq_ts_binary_aggregation_over_a_held_back_operand_scales() {
    const N: usize = 20_000;
    let policy = "c <- CNT x0; x1 ((NOT A(x0,x1)) SINCE [0,100000] B(x0,x1))";
    let mut input = String::from("B, tp=0, ts=0, x0=1, x1=1\n");
    for tp in 0..N {
        input.push_str(&format!("C, tp={tp}, ts={tp}, x0=0, x1=0\n"));
    }
    // A debug build runs every operator's checks and takes many times longer.
    let seconds = if cfg!(debug_assertions) { "600" } else { "10" };
    let (code, stdout, total) = capped_with(policy, &input, "1", "1000", seconds, &[]);
    assert_eq!(code, Some(0), "`{policy}`: exit code (124 is the time limit, {seconds} s; 123 the memory limit)");
    assert!(total < 256, "`{policy}`: {total} MB");
    let expected = vec![("(1,1)".to_string(), vec![(0, N - 1)])];
    assert_eq!(merged_ranges(&stdout).into_iter().collect::<Vec<_>>(), expected, "`{policy}`");
}

/// `-m 0` under the flag prints every verdict with its time point's number as
/// its timestamp, also at an empty time point; no map of timestamps is kept.
#[test]
fn tp_eq_ts_binary_mode_0_prints_the_number_as_the_timestamp() {
    let input = "A, tp=3, ts=3, x0=1, x1=1\nA, tp=6, ts=6, x0=1, x1=1\n";
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(["ONCE [0,2] A(x0,x1)", "--sig-file", signature(), "-w", "1", "-m", "0", "--tp-eq-ts"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let expected: String = (3..=6).map(|tp| format!("@{tp} (time point {tp}): (1,1)\n")).collect();
    assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
}

/// `--merged-connectives` reads one time point per time message: with the
/// flag, whose time messages name ranges, the binary refuses the combination.
#[test]
fn tp_eq_ts_binary_refuses_the_merged_connectives() {
    let output = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args(["A(x0,x1)", "--sig-file", signature(), "--tp-eq-ts", "--merged-connectives"])
        .stdin(Stdio::null())
        .output()
        .expect("timelymon binary");
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--merged-connectives cannot be combined with --tp-eq-ts"));
}
