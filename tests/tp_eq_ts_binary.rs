//! `--tp-eq-ts` through the binary: the same verdicts as without the flag on
//! input that keeps the promise. The library's equivalence tests run in test
//! builds, where a bounded ONCE or EVENTUALLY that dates by the identity still
//! runs its per-time-event sweep (to check that it changes nothing); the binary
//! is built without it and skips the sweep, which is what this covers.
//!
//! Each case feeds a straggler fixture on stdin (`-w 1 -m 1 -S 1`): as it is,
//! closed by a WATERMARK above the trace, and moved up to start at 10 with and
//! without a leading WATERMARK; and once without its ELAPSED claims at the
//! default step. The formulas date by the identity (a window joined with, or
//! negated under, a fact) or stay dated under the flag (a window alone or
//! nested in another, whose verdicts outside the time domain would reach the
//! output).

use std::collections::BTreeSet;
use std::io::Write;
use std::process::{Command, Stdio};

/// (time point, rendered valuation)
type Verdicts = BTreeSet<(usize, String)>;

const FORMULAS: [&str; 15] = [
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
];

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// Every time point and timestamp of a fixture moved up by `by`.
fn shifted(text: &str, by: usize) -> String {
    let mut out = String::new();
    for line in text.lines() {
        if let Some(claim) = line.strip_prefix(">ELAPSED ") {
            let (tp, ts) = claim.trim_end_matches('<').split_once(" @ ").unwrap();
            let (tp, ts): (usize, usize) = (tp.trim().parse().unwrap(), ts.trim().parse().unwrap());
            out.push_str(&format!(">ELAPSED {} @ {}<\n", tp + by, ts + by));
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

/// Every verdict of `policy` on `input`, with or without the flag.
fn run(policy: &str, input: &str, step: &str, tp_eq_ts: bool) -> Verdicts {
    let sig = format!("{}/data/Regression/pf_straggler.sig", env!("CARGO_MANIFEST_DIR"));
    let mut args = vec![policy, "--sig-file", &sig, "-w", "1", "-m", "1", "-S", step];
    if tp_eq_ts {
        args.push("--tp-eq-ts");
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

/// Every formula on `input` gives the same verdicts with and without the flag,
/// and most give some.
fn same_verdicts(case: &str, input: &str, step: &str) {
    let mut nonempty = 0;
    for policy in FORMULAS {
        let dated = run(policy, input, step, false);
        let tp_eq_ts = run(policy, input, step, true);
        assert_eq!(
            dated, tp_eq_ts,
            "`{policy}` on {case}: missing under --tp-eq-ts {:?}, extra {:?}",
            dated.difference(&tp_eq_ts).collect::<Vec<_>>(),
            tp_eq_ts.difference(&dated).collect::<Vec<_>>()
        );
        nonempty += !dated.is_empty() as usize;
    }
    assert!(nonempty > FORMULAS.len() / 2, "{case}: only {nonempty} formulas had verdicts");
}

#[test]
fn tp_eq_ts_binary_on_the_straggler_fixtures() {
    for name in ["pf_straggler.csv", "pf_straggler_mid.csv"] {
        same_verdicts(name, &fixture(name), "1");
    }
}

/// The time points after the last one elapse undated: the time domain ends at
/// tp 299 all the same.
#[test]
fn tp_eq_ts_binary_with_a_closing_watermark() {
    same_verdicts("pf_straggler_mid + WATERMARK 310", &(fixture("pf_straggler_mid.csv") + ">WATERMARK 310<\n"), "1");
}

/// No time point below 10 is ever dated.
#[test]
fn tp_eq_ts_binary_from_10() {
    let input = shifted(&fixture("pf_straggler_mid.csv"), 10);
    same_verdicts("pf_straggler_mid from 10", &input, "1");
    same_verdicts("pf_straggler_mid from 10 after WATERMARK 10", &(">WATERMARK 10<\n".to_string() + &input), "1");
}

/// Facts alone date every time point; no claim, the default step.
#[test]
fn tp_eq_ts_binary_without_claims() {
    let input: String = fixture("pf_straggler.csv")
        .lines()
        .filter(|l| !l.starts_with('>'))
        .map(|l| format!("{l}\n"))
        .collect();
    same_verdicts("pf_straggler without claims", &input, "1000");
}
