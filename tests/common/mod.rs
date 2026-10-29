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
/// 256 MB, with `-S step` and a time limit of `seconds`.
pub fn capped_with(
    policy: &str,
    input: &str,
    workers: &str,
    step: &str,
    seconds: &str,
    flags: &[&str],
) -> (Option<i32>, String, usize) {
    let mut args = vec!["-w", workers, "-m", "1", "-S", step];
    args.extend(flags);
    let run = capped_run(policy, signature(), &args, input, seconds);
    (run.code, run.stdout, run.peak_total_mb)
}

/// What a capped run of the binary gave.
pub struct CappedRun {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    /// The highest total footprint (MB).
    pub peak_total_mb: usize,
}

/// One run of `policy` over the signature file `sig` with the arguments
/// `args`, through memcap at 256 MB and a time limit of `seconds`, `input` on
/// stdin. The input is written from a thread of its own, so a run that
/// prints while it reads cannot stall on a full pipe.
pub fn capped_run(policy: &str, sig: &str, args: &[&str], input: &str, seconds: &str) -> CappedRun {
    static RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let peak = std::env::temp_dir().join(format!("timelymon_tests_peak_{}_{run}", std::process::id()));
    let mut memcap_args = vec!["256", "256", seconds, "--peak", peak.to_str().unwrap(), "--", env!("CARGO_BIN_EXE_timelymon")];
    memcap_args.extend([policy, "--sig-file", sig]);
    memcap_args.extend(args);
    let mut child = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args(&memcap_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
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
    let peak_total_mb = std::fs::read_to_string(&peak)
        .ok()
        .and_then(|p| p.split_whitespace().find_map(|f| f.strip_prefix("peak_total_mb=")?.parse().ok()))
        .unwrap_or(0);
    CappedRun {
        code: output.status.code(),
        stdout: String::from_utf8(output.stdout).unwrap(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        peak_total_mb,
    }
}

/// Verdicts as (time point, rendered valuation).
pub type Verdicts = std::collections::BTreeSet<(usize, String)>;

/// A run's verdicts, each with the number of input lines read before it was
/// printed (the last `#progress` value before it; 0 before the first).
pub struct Stepped {
    pub verdicts: Verdicts,
    pub read_before: Vec<(usize, String, usize)>,
}

/// One run of `policy` on the CSV `log` over the signature `sig`, both
/// written to files of their own, one worker, `-m 1`, through memcap at
/// 256 MB and 30 s: its exit code, its verdicts and its stderr.
pub fn run_typed(sig: &str, log: &str, policy: &str) -> (Option<i32>, Verdicts, String) {
    static RUNS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let run = RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("timelymon_tests_typed_{}_{run}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (sig_path, log_path) = (dir.join("t.sig"), dir.join("t.csv"));
    std::fs::write(&sig_path, sig).unwrap();
    std::fs::write(&log_path, log).unwrap();
    let args = [log_path.to_str().unwrap(), "-m", "1", "-w", "1"];
    let run = capped_run(policy, sig_path.to_str().unwrap(), &args, "", "30");
    let mut verdicts = Verdicts::new();
    for line in run.stdout.lines() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation != "SETTLED" {
            verdicts.extend(time_points(tps).map(|tp| (tp, valuation.to_string())));
        }
    }
    (run.code, verdicts, run.stderr)
}

/// The time points of a `-m 1` range, `a` or `a-b`.
pub fn time_points(tps: &str) -> std::ops::RangeInclusive<usize> {
    match tps.split_once('-') {
        Some((lo, hi)) => lo.parse().unwrap()..=hi.parse().unwrap(),
        None => tps.parse().unwrap()..=tps.parse().unwrap(),
    }
}

/// One run of `formula` over `data/Linear/sig.sig` on `input` from stdin,
/// one worker, `-m 1 -S step` (with `--progress` at step 1). Every verdict
/// must come once, before the `SETTLED` line that covers its time point.
pub fn stepped(formula: &str, input: &str, step: &str) -> Stepped {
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
    let mut run = Stepped { verdicts: Verdicts::new(), read_before: Vec::new() };
    let mut settled: std::collections::BTreeSet<usize> = Default::default();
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

/// `formula` on `input` gives `want`, line by line (`-S 1 --progress`) and
/// in one step (`-S 1000`), and the verdicts in `by` ((tp, valuation, line))
/// come no later than the step of that input line.
pub fn check_stepped(formula: &str, input: &str, want: &[(usize, &str)], by: &[(usize, &str, usize)]) {
    let want: Verdicts = want.iter().map(|(tp, v)| (*tp, v.to_string())).collect();
    let lines = stepped(formula, input, "1");
    assert_eq!(lines.verdicts, want, "{formula} -S 1");
    for (tp, valuation, line) in by {
        let (_, _, read) = lines.read_before.iter().find(|(t, v, _)| t == tp && v == valuation).unwrap();
        assert!(*read < *line, "{formula}: {valuation} at {tp} after line {read}, not by line {line}");
    }
    assert_eq!(stepped(formula, input, "1000").verdicts, want, "{formula} -S 1000");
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

/// The text `-m 1` prints between a valuation and its time points.
const VERDICT_SEPARATOR: &str = ": Time point(s) ";

/// A `-m 1` verdict line: a valuation and its time points, the valuation
/// neither SETTLED nor a `#` note.
fn is_verdict(line: &str) -> bool {
    line.rfind(VERDICT_SEPARATOR).is_some_and(|at| &line[..at] != "SETTLED" && !line.starts_with('#'))
}

/// A `-m 0` line (`(time point tp): (..) (..)`, from a baseline that
/// printed timestamps `@ts (time point tp): ..`) without the timestamp and
/// with its tuples sorted; any other line as it is. A tuple ends at the `)`
/// that closes its `(`, outside quotes.
pub fn with_sorted_tuples(line: &str) -> String {
    let line = match line.strip_prefix('@').and_then(|rest| rest.split_once(' ')) {
        Some((_, rest)) if rest.starts_with("(time point ") => rest,
        _ => line,
    };
    let Some(at) = line.find("): ").filter(|_| line.starts_with("(time point ")) else {
        return line.to_string();
    };
    let (head, rest) = line.split_at(at + 3);
    let mut tuples = Vec::new();
    let (mut depth, mut quoted, mut start) = (0usize, false, 0);
    for (i, c) in rest.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted && depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    tuples.push(rest[start..=i].trim());
                    start = i + 1;
                }
            }
            _ => {}
        }
    }
    let tail = rest[start..].trim();
    if !tail.is_empty() {
        tuples.push(tail);
    }
    tuples.sort_unstable();
    format!("{head}{}", tuples.join(" "))
}

/// `stdout` as the comparison reads it: its lines in order, each run of
/// verdict lines that no other line separates sorted, and each `-m 0` line's
/// tuples sorted. A run goes out after the same input, so its order carries
/// nothing; every other line bounds the runs and keeps its place.
pub fn blocks(stdout: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(stdout);
    let mut out = Vec::new();
    let mut run: Vec<&str> = Vec::new();
    for line in text.lines() {
        if is_verdict(line) {
            run.push(line);
            continue;
        }
        run.sort_unstable();
        out.extend(run.drain(..).map(str::to_string));
        out.push(with_sorted_tuples(line));
    }
    run.sort_unstable();
    out.extend(run.drain(..).map(str::to_string));
    out
}

