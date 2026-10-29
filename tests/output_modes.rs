//! Every output mode prints a run's whole output. `-m 2` prints the lines
//! `-m 1` prints, in the same order: a batch once `-b` lines have gathered,
//! and the lines left once the input has ended. `-m 0` prints the verdicts
//! of `-m 1` by time point, and `-m 3` prints nothing. One worker, except
//! where two are named.
//!
//! Stdout is compared as [`blocks`]: the order of the verdict lines printed
//! after the same input is not compared, every other line keeps its place.
//! `Event count` lines are left out first: `-l` prints one after each input
//! line, and a batch goes out after them.

mod common;

use common::{blocks, capped_run, CappedRun};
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
