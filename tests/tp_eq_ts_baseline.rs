//! `--tp-eq-ts` before and after time messages named ranges: the binary
//! `TIMELYMON_BASELINE_BIN` names gives every time point that joins the trace
//! a time message of its own, this one names the time points that join
//! together with one message. Both must give the same verdicts under the
//! flag, below the trace too: ONCE and PREVIOUS (and every operator in a
//! LETPAST definition) answer as the store those per-time-point messages
//! filled. Skipped unless `TIMELYMON_BASELINE_BIN` is set.
//!
//! The formulas cover every operator family; the inputs are the late-fact
//! fixtures as they are, closed by claims and a WATERMARK, with empty time
//! points, and moved up to start at 10 (derived as `tp_eq_ts_binary.rs`
//! derives them). At one worker the verdicts are the same set, and at two
//! workers too, with two exceptions. A bounded NOT UNTIL over ONCE loses its
//! last verdicts in some runs at two workers on either binary: the union of
//! ten runs is compared. PREVIOUS and NEXT give wrong verdicts at two workers
//! on either binary, so that not even the unions of ten runs agree: they are
//! left out at two workers. PREVIOUS [0,2] A on pf_straggler_mid misses or
//! adds about 50 verdicts per run (20 runs each: 50.2 before, 52.5 after on
//! average); NEXT [0,2] A with ELAPSED 320 early gave (1,(0,1)) at two
//! workers in 26 of 40 runs before and 24 of 40 after, a verdict one worker
//! lost until NEXT kept the timestamp below its lowest live time point (a
//! baseline from before that gives one worker the three verdicts at 1 less).

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

const FORMULAS: [&str; 27] = [
    "A(x0,x1) SINCE [0,4] B(x0,x1)",
    "A(x0,x1) SINCE [2,*) B(x0,x1)",
    "z <- CNT x; y (A(x,y) SINCE [0,4] B(x,y))",
    "A(x0,x1) UNTIL [1,4] B(x0,x1)",
    "A(x0,x1) UNTIL [1,*) B(x0,x1)",
    "z <- MAX x; y (A(x,y) UNTIL [1,4] B(x,y))",
    "(NOT A(x0,x1)) SINCE [1,3] B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [2,*) B(x0,x1)",
    "C(x0,x1) AND ((NOT A(x0,x1)) SINCE [2,6] B(x0,x1))",
    "(NOT A(x0,x1)) UNTIL [2,5] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [1,*) B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [0,4] (ONCE [1,2] B(x0,x1))",
    "EVENTUALLY [2,5] A(x0,x1)",
    "EVENTUALLY [0,*) A(x0,x1)",
    "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)",
    "z <- CNT x; y (EVENTUALLY [2,5] A(x,y))",
    "NEXT [1,1] A(x0,x1)",
    "NEXT [0,2] A(x0,x1)",
    "NEXT [0,3] (ONCE [2,4] A(x0,x1))",
    "ONCE [2,5] A(x0,x1)",
    "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)",
    "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
    "ONCE [2,*) A(x0,x1)",
    "c <- CNT x0; x1 ONCE [0,3] A(x0,x1)",
    "PREVIOUS [0,2] A(x0,x1)",
    "PREVIOUS [0,3] A(x0,x1)",
    "PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6] A(x,y)))",
];

/// The bounded NOT UNTIL over ONCE, compared as the union of ten runs at two
/// workers.
fn varies_at_two_workers(policy: &str) -> bool {
    policy.contains("UNTIL [0,4] (ONCE")
}

/// PREVIOUS and NEXT, left out at two workers.
fn wrong_at_two_workers(policy: &str) -> bool {
    policy.starts_with("PREVIOUS") || policy.starts_with("NEXT")
}

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// The time point a line names.
fn tp_of(line: &str) -> usize {
    match line.strip_prefix(">ELAPSED ") {
        Some(claim) => claim.trim_end_matches('<').trim().parse().unwrap(),
        None => line.split(", ").find_map(|f| f.strip_prefix("tp=")).unwrap().parse().unwrap(),
    }
}

/// Every time point and timestamp moved up by `by`.
fn shifted(text: &str, by: usize) -> String {
    let mut out = String::new();
    for line in text.lines() {
        if line.starts_with(">ELAPSED ") {
            out.push_str(&format!(">ELAPSED {}<\n", tp_of(line) + by));
            continue;
        }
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

/// Without a line at `lo..=hi`; with `watermark`, a WATERMARK above them
/// right after them.
fn gapped(text: &str, lo: usize, hi: usize, watermark: bool) -> String {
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

/// `claim` right after the line `after`.
fn inserted(text: &str, after: &str, claim: &str) -> String {
    let mut out = String::new();
    for line in text.lines() {
        out.push_str(line);
        out.push('\n');
        if line == after {
            out.push_str(claim);
            out.push('\n');
        }
    }
    out
}

fn inputs() -> Vec<(&'static str, String)> {
    let mid = fixture("pf_straggler_mid.csv");
    let facts: String = mid.lines().filter(|l| !l.starts_with('>')).map(|l| format!("{l}\n")).collect();
    vec![
        ("pf_straggler_mid", mid.clone()),
        ("pf_straggler", fixture("pf_straggler.csv")),
        ("closed by WATERMARK 310", mid.clone() + ">WATERMARK 310<\n"),
        ("ELAPSED 320 last", mid.clone() + ">ELAPSED 320<\n"),
        ("ELAPSED 320 early", inserted(&mid, ">ELAPSED 1<", ">ELAPSED 320<")),
        ("empty 100-109", gapped(&mid, 100, 109, false)),
        ("empty 100-109 closed by WATERMARK 110", gapped(&mid, 100, 109, true)),
        ("empty 100-109 without claims", gapped(&facts, 100, 109, false)),
        ("from 10", shifted(&mid, 10)),
        ("from 10 after WATERMARK 10", ">WATERMARK 10<\n".to_string() + &shifted(&mid, 10)),
        ("from 10 after WATERMARK 5", ">WATERMARK 5<\n".to_string() + &shifted(&mid, 10)),
        ("A at 0, B at 1, A at 5", "A, tp=0, ts=0, x0=1, x1=1\nB, tp=1, ts=1, x0=1, x1=1\nA, tp=5, ts=5, x0=9, x1=9\n".to_string()),
    ]
}

/// Every verdict of `policy` on `input` under the flag, from `binary`.
fn verdicts(binary: &str, policy: &str, input: &str, workers: &str) -> Verdicts {
    let sig = format!("{}/data/Regression/pf_straggler.sig", env!("CARGO_MANIFEST_DIR"));
    let mut child = Command::new(binary)
        .args([policy, "--sig-file", &sig, "-w", workers, "-m", "1", "--tp-eq-ts"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{binary} `{policy}`: {}", output.status);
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

#[test]
fn tp_eq_ts_gives_the_verdicts_of_one_message_per_time_point() {
    let Ok(baseline) = std::env::var("TIMELYMON_BASELINE_BIN") else {
        eprintln!("skipped: TIMELYMON_BASELINE_BIN is not set");
        return;
    };
    let current = env!("CARGO_BIN_EXE_timelymon");
    let mut differences = Vec::new();
    for (name, input) in inputs() {
        for policy in FORMULAS {
            let before = verdicts(&baseline, policy, &input, "1");
            let after = verdicts(current, policy, &input, "1");
            if before != after {
                differences.push(format!(
                    "`{policy}` on {name}, one worker: missing {:?}, extra {:?}",
                    before.difference(&after).collect::<Vec<_>>(),
                    after.difference(&before).collect::<Vec<_>>()
                ));
            }
            if wrong_at_two_workers(policy) {
                continue;
            }
            let runs = if varies_at_two_workers(policy) { 10 } else { 1 };
            let union = |binary: &str| -> Verdicts {
                (0..runs).flat_map(|_| verdicts(binary, policy, &input, "2")).collect()
            };
            let (mut before, mut after) = (union(&baseline), union(current));
            // A ONCE [0,b] outside a LETPAST still races at two workers, about
            // one run in 300, on either binary: a differing run is repeated.
            for _ in 1..3 {
                if before == after {
                    break;
                }
                before = union(&baseline);
                after = union(current);
            }
            if before != after {
                differences.push(format!(
                    "`{policy}` on {name}, two workers ({runs} run(s)): missing {:?}, extra {:?}",
                    before.difference(&after).collect::<Vec<_>>(),
                    after.difference(&before).collect::<Vec<_>>()
                ));
            }
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}
