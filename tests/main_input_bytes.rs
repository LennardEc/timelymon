//! The monitor's input loops after their extraction into `InputFeeder` answer
//! as a baseline binary does: the same exit code, the same stderr bytes and
//! the same stdout blocks for every case in every input mode. Skipped unless
//! `TIMELYMON_BASELINE_BIN` names the baseline `timelymon` (e.g. a build of
//! 292eba6d).
//!
//! Stdout is compared as [`blocks`]: every line in its place, except that the
//! order of verdicts printed after the same input is not compared. A run of
//! verdict lines no other line separates (SETTLED, `#progress`, `Event count`)
//! is compared as a multiset, and so are the tuples of one `-m 0` line. A
//! verdict that moves past any such line still differs. A `-m 0` line is
//! read without the `@ts ` a baseline that printed timestamps puts in front.
//!
//! `TIMELYMON_BASELINE_SPELLING` says how the baseline spells ELAPSED claims:
//! - unset or `old`: `>ELAPSED tp @ ts<`, as a baseline before the claims
//!   lost their timestamp (292eba6d) reads them, while this binary reads
//!   `>ELAPSED tp<`. Each gets the spelling it reads, the timestamp written
//!   back from the fact line that gave it before the claim. A case with a
//!   claim no such fact line precedes is not compared: the old claim was its
//!   time point's only timestamp, so the two binaries do not get the same
//!   input. Those cases are listed in [`NOT_COMPARABLE`], and any other such
//!   case fails the test.
//! - `current`: `>ELAPSED tp<`, as this binary (a baseline built at or after
//!   the claims lost their timestamp). The baseline gets every input
//!   unchanged, and every case is compared, those in [`NOT_COMPARABLE`] too.
//!
//! Each case runs the baseline twice; a case whose baseline is not
//! self-identical is reported, not compared. Left out on purpose:
//! `--eager-steps` (its step points depend on timing), file mode with the
//! timestamp warm-up (`main.rs` draws it unseeded) and more than one worker.

use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use ooomonitor::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
use ooomonitor::tools::external_inputs::{agreed, Root};
use ooomonitor::tools::prefixed::strip_due_prefix;
use ooomonitor::tools::verify::process::run_with_deadline_fed;

/// Where a case's input comes from.
enum Input {
    /// A file: stdin is the file, and file mode reads it.
    File(PathBuf),
    /// Lines prepared in memory (a prefix, or prefixes stripped): stdin only.
    Text(Vec<u8>),
}

/// `text` in the baseline's spelling: each `>ELAPSED tp<` written as
/// `>ELAPSED tp @ ts<` with the timestamp a fact line gave `tp` before the
/// claim; every other line unchanged. `Err` names the claimed time points no
/// fact line gave a timestamp before their claim.
fn baseline_spelling(text: &str) -> Result<String, Vec<usize>> {
    let mut timestamps = HashMap::new();
    let mut out = String::with_capacity(text.len() + text.len() / 8);
    let mut lost = Vec::new();
    for line in text.split_inclusive('\n') {
        let content = line.trim_end_matches(['\n', '\r']);
        match parser_extended_wrapper(content) {
            ParserReturn::Data(tp, Some(ts), _) => {
                timestamps.entry(tp).or_insert(ts);
            }
            ParserReturn::Elapsed(tp) => {
                assert_eq!(content, format!(">ELAPSED {tp}<"), "a claim in another spelling");
                match timestamps.get(&tp) {
                    Some(ts) => {
                        out.push_str(&format!(">ELAPSED {tp} @ {ts}<{}", &line[content.len()..]));
                        continue;
                    }
                    None => lost.push(tp),
                }
            }
            _ => {}
        }
        out.push_str(line);
    }
    if lost.is_empty() {
        Ok(out)
    } else {
        Err(lost)
    }
}

/// How the baseline spells ELAPSED claims (`TIMELYMON_BASELINE_SPELLING`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BaselineSpelling {
    /// `>ELAPSED tp @ ts<` (unset or `old`).
    Old,
    /// `>ELAPSED tp<`, as this binary (`current`).
    Current,
}

impl BaselineSpelling {
    fn from_env() -> BaselineSpelling {
        match std::env::var("TIMELYMON_BASELINE_SPELLING").as_deref() {
            Err(_) | Ok("") | Ok("old") => BaselineSpelling::Old,
            Ok("current") => BaselineSpelling::Current,
            Ok(other) => panic!("TIMELYMON_BASELINE_SPELLING is `old` or `current`, not `{other}`"),
        }
    }

    /// The cases this spelling leaves out of the comparison.
    fn not_comparable(self) -> Vec<(&'static str, Vec<usize>)> {
        match self {
            BaselineSpelling::Old => NOT_COMPARABLE.iter().map(|(name, tps)| (*name, tps.to_vec())).collect(),
            BaselineSpelling::Current => Vec::new(),
        }
    }
}

/// The baseline's input for `input`: the same lines in its spelling, in a
/// temporary file (listed in `made`) where the input is a file with claims.
/// In the current spelling, the input as it is.
fn baseline_input(input: &Input, name: &str, spelling: BaselineSpelling, made: &mut Vec<PathBuf>) -> Result<Input, Vec<usize>> {
    if spelling == BaselineSpelling::Current {
        return Ok(match input {
            Input::File(p) => Input::File(p.clone()),
            Input::Text(bytes) => Input::Text(bytes.clone()),
        });
    }
    match input {
        Input::Text(bytes) => {
            Ok(Input::Text(baseline_spelling(std::str::from_utf8(bytes).unwrap())?.into_bytes()))
        }
        Input::File(p) => {
            let text = std::fs::read_to_string(p).unwrap();
            let old = baseline_spelling(&text)?;
            if old == text {
                return Ok(Input::File(p.clone()));
            }
            let slug: String = name.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
            let path = std::env::temp_dir().join(format!("main_input_bytes_{}_{slug}.csv", std::process::id()));
            std::fs::write(&path, old).unwrap();
            made.push(path.clone());
            Ok(Input::File(path))
        }
    }
}

/// The cases with a claimed time point no fact line gives a timestamp before
/// its claim, and those time points: they are not compared in the old
/// spelling.
const NOT_COMPARABLE: &[(&str, &[usize])] = &[("lazy neg-since soak_flake_168 (ELAPSED without facts)", &[37])];

struct Case {
    name: &'static str,
    formula: String,
    sig: Option<PathBuf>,
    input: Input,
    extra: &'static [&'static str],
}

/// (label, flags, file mode)
const MODES: &[(&str, &[&str], bool)] = &[
    ("stdin -m 1 -S 1", &["-m", "1", "-S", "1"], false),
    ("stdin -m 1", &["-m", "1"], false),
    ("stdin -m 0", &["-m", "0"], false),
    ("stdin -m 1 --progress", &["-m", "1", "--progress"], false),
    ("-l -m 1", &["-l", "-m", "1"], false),
    ("file -t 0 -m 1 -S 1", &["-t", "0", "-m", "1", "-S", "1"], true),
];

fn repo(rel: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel)
}

fn cases() -> Vec<Case> {
    let s = || Some(repo("data/Linear/sig.sig"));
    let mut cases = vec![
        Case {
            name: "once-join t11_rand",
            formula: "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)".into(),
            sig: s(),
            input: Input::File(repo("data/OpenBugs/t11_rand.csv")),
            extra: &[],
        },
        Case {
            name: "neg-since t11_rand",
            formula: "(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)".into(),
            sig: s(),
            input: Input::File(repo("data/OpenBugs/t11_rand.csv")),
            extra: &[],
        },
        Case {
            name: "until t3_ties",
            formula: "A(x0,x1) UNTIL [1,7] B(x0,x1)".into(),
            sig: s(),
            input: Input::File(repo("data/OpenBugs/t3_ties.csv")),
            extra: &[],
        },
        Case {
            name: "letpast letpast_cov",
            formula: "LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT B(x,y)))) IN rec(x,y)".into(),
            sig: s(),
            input: Input::File(repo("data/Regression/letpast_cov.csv")),
            extra: &[],
        },
        Case {
            name: "anti-once pf_straggler (ELAPSED)",
            formula: "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))".into(),
            sig: Some(repo("data/Regression/pf_straggler.sig")),
            input: Input::File(repo("data/Regression/pf_straggler.csv")),
            extra: &[],
        },
        Case {
            name: "lazy neg-since soak_flake_168 (ELAPSED without facts)",
            formula: "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))".into(),
            sig: s(),
            input: Input::File(repo("data/OpenBugs/soak_flake_168.csv")),
            extra: &[],
        },
        Case {
            name: "malformed_input (warnings)",
            formula: "A(x0,x1)".into(),
            sig: Some(repo("data/Regression/malformed_input.sig")),
            input: Input::File(repo("data/Regression/malformed_input.csv")),
            extra: &[],
        },
    ];
    let live = Root::WikimediaLive.dir();
    let r7 = live.join("open_loop_both_week/formulas/R8_mass_deletion.mfotl");
    let rca = Root::RcExcerpts.dir().join("rc_a600_1M.log");
    if r7.exists() && rca.exists() && live.join("recentchange.sig").exists() {
        use std::io::BufRead;
        let mut prefix = String::new();
        for line in std::io::BufReader::new(File::open(&rca).unwrap()).lines().take(40_000) {
            prefix.push_str(&line.unwrap());
            prefix.push('\n');
        }
        cases.push(Case {
            name: "R7 --tp-eq-ts rc_a600 first 40,000 lines",
            formula: r7.to_string_lossy().into_owned(),
            sig: Some(live.join("recentchange.sig")),
            input: Input::Text(prefix.into_bytes()),
            extra: &["--tp-eq-ts"],
        });
    } else {
        eprintln!("note: R7 case skipped (Wikimedia inputs not present)");
    }
    let nokia = Root::NokiaSynthetic.dir();
    let n4 = nokia.join("policies/N4_no_recopy.mfotl");
    let stream = agreed::NOKIA_STREAM_ELAPSED_NO_TS.path();
    if n4.exists() && stream.exists() {
        let text = std::fs::read_to_string(&stream).unwrap();
        let stripped: String = text.lines().flat_map(|l| [strip_due_prefix(l), "\n"]).collect();
        cases.push(Case {
            name: "N4 stream.prefixed (prefix stripped)",
            formula: n4.to_string_lossy().into_owned(),
            sig: Some(nokia.join("nokia.sig")),
            input: Input::Text(stripped.into_bytes()),
            extra: &[],
        });
    } else {
        eprintln!("note: N4 case skipped (Nokia inputs not present)");
    }
    cases
}

fn run(bin: &str, case: &Case, input: &Input, flags: &[&str], file_mode: bool) -> Output {
    let mut cmd = Command::new(bin);
    cmd.arg(&case.formula);
    let mut fed = None;
    match (input, file_mode) {
        (Input::File(p), true) => {
            cmd.arg(p).stdin(Stdio::null());
        }
        (Input::File(p), false) => {
            cmd.stdin(File::open(p).unwrap());
        }
        (Input::Text(bytes), false) => fed = Some(bytes.clone()),
        (Input::Text(_), true) => unreachable!("file mode needs a file"),
    }
    cmd.args(["-w", "1"]).args(flags).args(case.extra);
    if let Some(sig) = &case.sig {
        cmd.arg("-s").arg(sig);
    }
    run_with_deadline_fed(cmd, fed, Some(Duration::from_secs(300)))
        .unwrap_or_else(|e| panic!("{} ({bin}): {e}", case.name))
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
fn with_sorted_tuples(line: &str) -> String {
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
fn blocks(stdout: &[u8]) -> Vec<String> {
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

fn same(a: &Output, b: &Output) -> bool {
    a.status.code() == b.status.code() && a.stderr == b.stderr && blocks(&a.stdout) == blocks(&b.stdout)
}

#[test]
fn order_is_left_out_only_inside_a_block() {
    let base = "(1,0): Time point(s) 3\n(2,0): Time point(s) 3\nSETTLED: Time point(s) 3\n(4,1): Time point(s) 4\n";
    let swapped = "(2,0): Time point(s) 3\n(1,0): Time point(s) 3\nSETTLED: Time point(s) 3\n(4,1): Time point(s) 4\n";
    let moved = "(1,0): Time point(s) 3\nSETTLED: Time point(s) 3\n(2,0): Time point(s) 3\n(4,1): Time point(s) 4\n";
    assert_eq!(blocks(base.as_bytes()), blocks(swapped.as_bytes()));
    assert_ne!(blocks(base.as_bytes()), blocks(moved.as_bytes()));

    let line = "(time point 4): (1,0) ('a) (b',2) (5,1)\n(time point 5): true\n";
    let reordered = "(time point 4): (5,1) (1,0) ('a) (b',2)\n(time point 5): true\n";
    let lines_swapped = "(time point 5): true\n(time point 4): (1,0) ('a) (b',2) (5,1)\n";
    let with_timestamps = "@8 (time point 4): (5,1) (1,0) ('a) (b',2)\n@? (time point 5): true\n";
    assert_eq!(blocks(line.as_bytes()), blocks(reordered.as_bytes()));
    assert_eq!(blocks(line.as_bytes()), blocks(with_timestamps.as_bytes()));
    assert_ne!(blocks(line.as_bytes()), blocks(lines_swapped.as_bytes()));
    assert_eq!(with_sorted_tuples("(time point 4): (5,1) ('a) (b',2) (1,0)"), "(time point 4): ('a) (b',2) (1,0) (5,1)");
    assert_eq!(with_sorted_tuples("@8 (time point 4): (5,1) (1,0)"), "(time point 4): (1,0) (5,1)");

    let other = "Event count 1\n(1,0): Time point(s) 1\nEvent count 2\n(2,0): Time point(s) 1\n";
    let across = "Event count 1\n(2,0): Time point(s) 1\nEvent count 2\n(1,0): Time point(s) 1\n";
    assert_ne!(blocks(other.as_bytes()), blocks(across.as_bytes()));
}

#[test]
fn main_input_loops_answer_as_the_baseline_does() {
    let Ok(baseline) = std::env::var("TIMELYMON_BASELINE_BIN") else {
        eprintln!("skipped: set TIMELYMON_BASELINE_BIN to a baseline timelymon binary");
        return;
    };
    let candidate = env!("CARGO_BIN_EXE_timelymon");
    let spelling = BaselineSpelling::from_env();
    let mut compared = 0;
    let mut unstable = Vec::new();
    let mut lost = Vec::new();
    let mut differ = Vec::new();
    let mut made = Vec::new();
    for case in cases() {
        let old = match baseline_input(&case.input, case.name, spelling, &mut made) {
            Ok(old) => old,
            Err(tps) => {
                lost.push((case.name, tps));
                continue;
            }
        };
        for (label, flags, file_mode) in MODES {
            if *file_mode && matches!(case.input, Input::Text(_)) {
                continue;
            }
            let b1 = run(&baseline, &case, &old, flags, *file_mode);
            let b2 = run(&baseline, &case, &old, flags, *file_mode);
            if !same(&b1, &b2) {
                unstable.push(format!("{} / {label}", case.name));
                continue;
            }
            let c = run(candidate, &case, &case.input, flags, *file_mode);
            compared += 1;
            if !same(&b1, &c) {
                differ.push(format!(
                    "{} / {label}: exit {:?} vs {:?}, stdout {} vs {} bytes ({}), stderr {} vs {} bytes ({})",
                    case.name,
                    b1.status.code(),
                    c.status.code(),
                    b1.stdout.len(),
                    c.stdout.len(),
                    if blocks(&b1.stdout) == blocks(&c.stdout) { "same blocks" } else { "blocks differ" },
                    b1.stderr.len(),
                    c.stderr.len(),
                    if b1.stderr == c.stderr { "equal" } else { "differ" },
                ));
            }
        }
    }
    for path in made {
        let _ = std::fs::remove_file(path);
    }
    eprintln!(
        "compared {compared} case/mode pairs (baseline spelling {spelling:?}); baseline not self-identical: {}",
        unstable.len()
    );
    for u in &unstable {
        eprintln!("  not compared (baseline unstable): {u}");
    }
    for (name, tps) in &lost {
        eprintln!("  not compared (a claim was the only timestamp of its time point): {name}: tp {tps:?}");
    }
    assert!(differ.is_empty(), "candidate differs from the baseline:\n{}", differ.join("\n"));
    assert_eq!(lost, spelling.not_comparable(), "the cases left out of the comparison are not the known ones");
    assert!(compared > 0, "nothing compared");
}
