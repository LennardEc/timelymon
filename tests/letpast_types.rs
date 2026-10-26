//! A recursive LETPAST binding has the types its alpha gives it, and each
//! recursive use meets what it is joined with under those types, as in
//! VeriMon's type check. A MED or AVG over an Int column binds a Float, so
//! `A(x,y) OR rec(x,y)` gives `x` two types and the formula is refused when
//! the plan is built (exit 2). Before, MED aborted a worker on Int + Float and
//! AVG ran on.

use std::process::{Command, Stdio};

const SIG: &str = "A(int,int)\nC(int,int)\n";
const LOG: &str = "A, tp=0, ts=0, x=1, y=2\nA, tp=1, ts=1, x=2, y=2\nC, tp=2, ts=2, x=1, y=2\n";

fn run(agg: &str) -> (Option<i32>, String) {
    let formula = format!(
        "LETPAST rec(z,y) = (z <- {agg} x; y (ONCE [1,5] ((A(x,y) OR rec(x,y)) AND (NOT C(x,y))))) IN rec(z,y)"
    );
    let dir = std::env::temp_dir().join(format!("tm_letpast_types_{}_{agg}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (sig, log) = (dir.join("t.sig"), dir.join("t.csv"));
    std::fs::write(&sig, SIG).unwrap();
    std::fs::write(&log, LOG).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .args([formula.as_str(), log.to_str().unwrap(), "-s", sig.to_str().unwrap(), "-m", "3"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    (output.status.code(), String::from_utf8_lossy(&output.stderr).into_owned())
}

#[test]
fn a_float_aggregate_fed_back_into_an_int_column_is_refused() {
    for agg in ["MED", "AVG"] {
        let (code, stderr) = run(agg);
        assert_eq!(code, Some(2), "{agg}: {stderr}");
        assert!(stderr.contains("'x' has the type"), "{agg}: {stderr}");
        assert!(!stderr.contains("panicked"), "{agg}: {stderr}");
    }
}

#[test]
fn an_aggregate_of_the_column_type_is_monitored() {
    for agg in ["SUM", "CNT", "MIN", "MAX"] {
        let (code, stderr) = run(agg);
        assert_eq!(code, Some(0), "{agg}: {stderr}");
    }
}
