//! Every output mode prints a run's whole output. `-m 2` prints the lines
//! `-m 1` prints, in the same order: a batch once `-b` lines have gathered,
//! and the lines left once the input has ended. `-m 0` prints the verdicts
//! of `-m 1` by time point, and `-m 3` prints nothing. One worker, except
//! where more are named.
//!
//! Stdout is compared as [`blocks`]: the order of the verdict lines printed
//! after the same input is not compared, every other line keeps its place.
//! `Event count` lines are left out first: `-l` prints one after each input
//! line, and a batch goes out after them.
//!
//! The SETTLED lines of `-m 1` and `-m 2`, at one, two and four workers
//! ([`announced`]): every time point from 0 to the highest one the input
//! named is announced exactly once, none after it, and no verdict follows the
//! SETTLED line that covers its time point.

mod common;

use common::{blocks, capped_run, time_points, CappedRun};
use ooomonitor::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
use ooomonitor::tools::verdicts::VerdictMultiset;

/// A formula on a trace of the repository, over `data/Linear/sig.sig`.
struct Case {
    formula: &'static str,
    trace: &'static str,
}

const CASES: &[Case] = &[
    // Three verdict lines and one SETTLED line, all printed when the input ends.
    Case { formula: "A(x0,x1) UNTIL [1,7] B(x0,x1)", trace: "data/OpenBugs/t3_ties.csv" },
    // Verdict and SETTLED lines all along the input.
    Case { formula: "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)", trace: "data/OpenBugs/t11_rand.csv" },
];

/// How the input is given: (label, flags, file mode).
type Input = (&'static str, &'static [&'static str], bool);

const INPUTS: &[Input] = &[
    ("file -t 0 -S 1", &["-t", "0", "-S", "1"], true),
    ("stdin -S 1", &["-S", "1"], false),
    ("stdin", &[], false),
    ("-l", &["-l"], false),
];

/// Batch sizes: none (printed as one line, never as an empty line), one
/// line, short of the first case's four lines, exactly four, more than four,
/// and more than either case prints.
const BATCHES: &[&str] = &["0", "1", "3", "4", "5", "100000"];

fn repo(rel: &str) -> String {
    format!("{}/{rel}", env!("CARGO_MANIFEST_DIR"))
}

/// One run of `case` at `-w workers` with the output flags `output`, the
/// input given as `input` says. It must end with exit code 0.
fn run(case: &Case, workers: &str, output: &[&str], input: &Input) -> CappedRun {
    let (label, flags, file_mode) = input;
    let trace = repo(case.trace);
    let mut args = vec!["-w", workers];
    args.extend(output);
    args.extend(*flags);
    let stdin = if *file_mode {
        args.push(&trace);
        String::new()
    } else {
        std::fs::read_to_string(&trace).unwrap()
    };
    let run = capped_run(case.formula, &repo("data/Linear/sig.sig"), &args, &stdin, "60");
    assert_eq!(run.code, Some(0), "{} -w {workers} {output:?} ({label}): {}", case.formula, run.stderr);
    run
}

/// The output as the comparison reads it, without `Event count` lines.
fn printed(run: &CappedRun) -> Vec<String> {
    let kept: String =
        run.stdout.lines().filter(|l| !l.starts_with("Event count ")).flat_map(|l| [l, "\n"]).collect();
    blocks(kept.as_bytes())
}

/// The verdicts of `-m 1` or `-m 2` output.
fn verdicts(run: &CappedRun) -> VerdictMultiset {
    VerdictMultiset::from_m1_text(run.stdout.as_bytes()).unwrap().0
}

/// The verdicts of `-m 0` output, one `(time point tp): (..) (..)` line per
/// time point. The traces here hold integers only, so a tuple is a word.
fn by_time_point(run: &CappedRun) -> VerdictMultiset {
    let mut verdicts = VerdictMultiset::default();
    for line in run.stdout.lines() {
        let Some(rest) = line.strip_prefix("(time point ") else { continue };
        let (tp, tuples) = rest.split_once("): ").unwrap();
        for tuple in tuples.split_whitespace() {
            verdicts.insert_rendered(tp.parse().unwrap(), tuple, 1);
        }
    }
    verdicts
}

#[test]
fn batches_print_the_lines_of_m1_up_to_the_last_one() {
    for case in CASES {
        for input in INPUTS {
            let lines = printed(&run(case, "1", &["-m", "1"], input));
            assert!(
                lines.last().is_some_and(|l| l.starts_with("SETTLED: ")),
                "{} ({}): -m 1 ends without a SETTLED line: {lines:?}",
                case.formula,
                input.0
            );
            for b in BATCHES {
                let batched = printed(&run(case, "1", &["-m", "2", "-b", b], input));
                assert_eq!(batched, lines, "{} ({}): -m 2 -b {b} against -m 1", case.formula, input.0);
            }
        }
    }
}

#[test]
fn batches_of_two_workers_print_every_verdict_and_a_settled_line() {
    for case in CASES {
        let want = verdicts(&run(case, "1", &["-m", "1"], &INPUTS[0]));
        assert!(!want.is_empty(), "{}: no verdicts", case.formula);
        for b in BATCHES {
            let two = run(case, "2", &["-m", "2", "-b", b], &INPUTS[0]);
            let (got, lines) = VerdictMultiset::from_m1_text(two.stdout.as_bytes()).unwrap();
            assert_eq!(got, want, "{}: -w 2 -m 2 -b {b} against -w 1 -m 1", case.formula);
            assert!(lines.settled_lines > 0, "{}: -w 2 -m 2 -b {b} prints no SETTLED line", case.formula);
        }
    }
}

#[test]
fn the_collected_mode_prints_the_verdicts_of_m1_and_the_silent_mode_nothing() {
    for case in CASES {
        for input in INPUTS {
            let want = verdicts(&run(case, "1", &["-m", "1"], input));
            let collected = by_time_point(&run(case, "1", &["-m", "0"], input));
            assert_eq!(collected, want, "{} ({}): -m 0 against -m 1", case.formula, input.0);
            let silent = printed(&run(case, "1", &["-m", "3"], input));
            assert!(silent.is_empty(), "{} ({}): -m 3 printed {silent:?}", case.formula, input.0);
        }
    }
}

/// The highest time point `trace` names: a fact's, a timestamp line's, a
/// claim's, or below a WATERMARK the highest it settles.
fn highest_named(trace: &str) -> usize {
    let text = std::fs::read_to_string(repo(trace)).unwrap();
    text.lines()
        .filter_map(|line| match parser_extended_wrapper(line) {
            ParserReturn::Data(tp, ..) | ParserReturn::Timestamp(tp, _) | ParserReturn::Elapsed(tp) => Some(tp),
            ParserReturn::Watermark(wm) => usize::try_from(wm).ok()?.checked_sub(1),
            _ => None,
        })
        .max()
        .unwrap()
}

/// Reads `stdout` line by line: every SETTLED line announces time points not
/// announced before, all of them in `0..=top`, and no verdict comes for a
/// time point announced before it. `Err` names the first line that breaks
/// either rule, or the time points never announced.
fn announced(stdout: &str, top: usize) -> Result<(), String> {
    let mut announced = vec![false; top + 1];
    for (n, line) in stdout.lines().enumerate() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        for tp in time_points(tps) {
            let settled = announced.get(tp).copied().ok_or_else(|| format!("line {n} `{line}`: {tp} lies after {top}"))?;
            match (valuation, settled) {
                ("SETTLED", true) => return Err(format!("line {n} `{line}`: {tp} announced twice")),
                ("SETTLED", false) => announced[tp] = true,
                (_, true) => return Err(format!("line {n} `{line}`: a verdict at {tp} after its SETTLED line")),
                (_, false) => {}
            }
        }
    }
    let never: Vec<usize> = (0..=top).filter(|&tp| !announced[tp]).collect();
    if never.is_empty() {
        Ok(())
    } else {
        Err(format!("never announced: {never:?}"))
    }
}

/// The output flags of the announcement tests.
const PRINTING: &[&[&str]] = &[&["-m", "1"], &["-m", "2", "-b", "1"], &["-m", "2", "-b", "10"], &["-m", "2", "-b", "1000"]];

/// The inputs of the announcement tests: the file and stdin (default step).
const FILE_AND_STDIN: [&Input; 2] = [&INPUTS[0], &INPUTS[2]];

/// `runs` runs of each case at `-w workers` in each printing mode and input:
/// each announces every time point from 0 to the highest named once, none
/// after it, never before a verdict at it, and gives the verdicts of one
/// worker under `-m 1`.
fn announces_every_time_point_once(workers: &str, runs: usize) {
    for case in CASES {
        let top = highest_named(case.trace);
        let want = verdicts(&run(case, "1", &["-m", "1"], &INPUTS[0]));
        for input in FILE_AND_STDIN {
            for output in PRINTING {
                for i in 0..runs {
                    let got = run(case, workers, output, input);
                    let context = format!("{} -w {workers} {output:?} ({}), run {i}", case.formula, input.0);
                    if let Err(e) = announced(&got.stdout, top) {
                        panic!("{context}: {e}\n{}", got.stdout);
                    }
                    assert_eq!(verdicts(&got), want, "{context}: against -w 1 -m 1");
                }
            }
        }
    }
}

/// The UNTIL case's last verdict lies at 13 and its input names 15: 14 and
/// 15 are announced too, at the end of the input.
#[test]
fn every_time_point_is_announced_once_after_its_verdicts_at_one_worker() {
    let case = &CASES[0];
    let stdout = run(case, "1", &["-m", "1"], &INPUTS[0]).stdout;
    assert!(stdout.lines().any(|l| l.ends_with("Time point(s) 10-13")), "{stdout}");
    assert_eq!(highest_named(case.trace), 15);
    announces_every_time_point_once("1", 1);
}

#[test]
fn every_time_point_is_announced_once_after_its_verdicts_at_two_workers() {
    announces_every_time_point_once("2", 20);
}

#[test]
fn every_time_point_is_announced_once_after_its_verdicts_at_four_workers() {
    announces_every_time_point_once("4", 20);
}

/// `announced` itself: a second announcement, a verdict after its SETTLED
/// line, a time point after the top and one never announced each fail.
#[test]
fn the_announcement_check_refuses_each_breach() {
    assert_eq!(announced("(1): Time point(s) 2\nSETTLED: Time point(s) 0-3\n", 3), Ok(()));
    let breaches = [
        ("SETTLED: Time point(s) 0-2\nSETTLED: Time point(s) 2-3\n", "announced twice"),
        ("SETTLED: Time point(s) 0-2\n(1): Time point(s) 1-2\nSETTLED: Time point(s) 3\n", "after its SETTLED line"),
        ("SETTLED: Time point(s) 0-4\n", "lies after 3"),
        ("(1): Time point(s) 3\nSETTLED: Time point(s) 0-2\n", "never announced: [3]"),
    ];
    for (stdout, why) in breaches {
        let err = announced(stdout, 3).unwrap_err();
        assert!(err.contains(why), "{stdout:?}: {err}");
    }
}
