//! Helpers of the integration tests that run the binary.
#![allow(dead_code)]

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::OnceLock;

/// A file of `data/Regression`.
pub fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{}/data/Regression/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// The fixtures' signature and `Z()`, the predicate of the lines that give
/// the run without the flag the timestamps the flag gives: declared, a `Z`
/// line is a record like any other, not one the signature check drops.
pub fn signature() -> &'static str {
    static SIGNATURE: OnceLock<String> = OnceLock::new();
    SIGNATURE.get_or_init(|| {
        let path = std::env::temp_dir().join(format!("timelymon_tests_{}.sig", std::process::id()));
        std::fs::write(&path, format!("{}\nZ()\n", fixture("pf_straggler.sig").trim_end())).unwrap();
        path.to_string_lossy().into_owned()
    })
}

/// One run of `policy` on `input` under `--tp-eq-ts` and the flags `extra`,
/// through memcap at 256 MB and 30 s, one fact per step: its exit code, its
/// stdout and the highest total footprint (MB).
pub fn capped(policy: &str, input: &str, workers: &str, extra: &[&str]) -> (Option<i32>, String, usize) {
    let flags: Vec<&str> = ["--tp-eq-ts"].into_iter().chain(extra.iter().copied()).collect();
    capped_with(policy, input, workers, "1", "30", &flags)
}

/// One run of `policy` on `input` with the flags `flags`, through memcap at
/// 256 MB, with `-S step` and a time limit of `seconds`. The input is written
/// from a thread of its own, so a run that prints while it reads cannot stall
/// on a full pipe.
pub fn capped_with(
    policy: &str,
    input: &str,
    workers: &str,
    step: &str,
    seconds: &str,
    flags: &[&str],
) -> (Option<i32>, String, usize) {
    static RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let peak = std::env::temp_dir().join(format!("timelymon_tests_peak_{}_{run}", std::process::id()));
    let mut args = vec!["256", "256", seconds, "--peak", peak.to_str().unwrap(), "--", env!("CARGO_BIN_EXE_timelymon")];
    args.extend([policy, "--sig-file", signature(), "-w", workers, "-m", "1", "-S", step]);
    args.extend(flags);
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
pub fn merged_ranges(stdout: &str) -> std::collections::BTreeMap<String, Vec<(usize, usize)>> {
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
