//! A bounded NOT UNTIL whose beta another operator derives, through the
//! binary. The derived beta comes in records stamped by ranges: with the whole
//! input in one step (`-S 100000`), ONCE [1,2] B hands on its verdicts at time
//! points 1-2 and 5-6 in one record stamped from 1. The sweep of NOT UNTIL
//! reads up to an end of stream that lies above every time point a record
//! holds, so the betas at 5 and 6 give their verdicts at the end of the
//! stream. With the end one past the first time point of the stamp, they
//! stayed parked and the clean-up at the end of the stream dropped them: the
//! run gave (1,1) at 0-1 only. VeriMon on the same trace gives (1,1) at time
//! points 0 to 5, as does the run that reads one line per step (`-S 1`).

mod common;

use common::{capped_with, merged_ranges};

/// B(1,1) at time points 0 and 4, and timestamp lines for 0 to 6 (each
/// timestamp its time point).
const INPUT: &str = "B, tp=0, ts=0, x0=1, x1=1\ntp=1, ts=1\ntp=2, ts=2\ntp=3, ts=3\n\
                     B, tp=4, ts=4, x0=1, x1=1\ntp=5, ts=5\ntp=6, ts=6\n";

#[test]
fn a_bounded_neg_until_over_a_derived_beta_gives_its_last_verdicts() {
    let policy = "(NOT A(x0,x1)) UNTIL [1,3] (ONCE [1,2] B(x0,x1))";
    for step in ["100000", "1"] {
        let (code, stdout, _) = capped_with(policy, INPUT, "1", step, "30", &[]);
        assert_eq!(code, Some(0), "-S {step}: {stdout}");
        let got: Vec<(String, Vec<(usize, usize)>)> = merged_ranges(&stdout).into_iter().collect();
        assert_eq!(got, vec![("(1,1)".to_string(), vec![(0, 5)])], "-S {step}: {stdout}");
    }
}
