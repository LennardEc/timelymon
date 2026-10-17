//! A claim in the old spelling `>ELAPSED tp @ ts<` stops the monitor: on
//! stdin, under `-l` and in file mode the first such line ends the run with
//! exit code 2 and an error on stderr that names the line and the reason. The
//! same input with the claim spelled `>ELAPSED tp<` runs to its end.

use std::io::Write;
use std::process::{Command, Output, Stdio};

use ooomonitor::parser::csv_parser::ELAPSED_WITH_TIMESTAMP;

const OLD: &str = "A, tp=0, ts=0, x0=1, x1=2\n>ELAPSED 0 @ 0<\nA, tp=1, ts=1, x0=3, x1=4\n>ELAPSED 1<\n";
const NEW: &str = "A, tp=0, ts=0, x0=1, x1=2\n>ELAPSED 0<\nA, tp=1, ts=1, x0=3, x1=4\n>ELAPSED 1<\n";

/// (label, flags, file mode)
const MODES: &[(&str, &[&str], bool)] = &[
    ("stdin", &["-m", "1", "-S", "1"], false),
    ("-l", &["-l", "-m", "1"], false),
    ("file", &["-t", "0", "-m", "1"], true),
];

fn run(input: &str, flags: &[&str], file_mode: bool, tag: &str) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_timelymon"));
    cmd.arg("A(x0,x1)").args(["-w", "1"]).args(flags);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    if file_mode {
        let path = std::env::temp_dir().join(format!("elapsed_old_spelling_{}_{tag}.csv", std::process::id()));
        std::fs::write(&path, input).unwrap();
        let out = cmd.arg(&path).stdin(Stdio::null()).output().unwrap();
        std::fs::remove_file(&path).unwrap();
        return out;
    }
    let mut child = cmd.stdin(Stdio::piped()).spawn().unwrap();
    // The monitor may stop before it has read everything; a broken pipe is
    // expected then.
    let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
    child.wait_with_output().unwrap()
}

#[test]
fn the_old_claim_spelling_stops_the_run() {
    for (label, flags, file_mode) in MODES {
        let out = run(OLD, flags, *file_mode, "old");
        let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert_eq!(out.status.code(), Some(2), "{label}: stdout {stdout:?}, stderr {stderr:?}");
        let line = if *file_mode { "log line 2" } else { "input line 2" };
        let want = format!("error: cannot read {line}: `>ELAPSED 0 @ 0<`: {ELAPSED_WITH_TIMESTAMP}\n");
        assert!(stderr.ends_with(&want), "{label}: stderr {stderr:?}");
        assert!(!stdout.contains("Time point(s) 1"), "{label}: the run went on past the line: {stdout:?}");
        if *label == "-l" {
            assert!(stdout.contains("Event count 1\n") && !stdout.contains("Event count 2"), "{label}: {stdout:?}");
        }

        let out = run(NEW, flags, *file_mode, "new");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(out.status.code(), Some(0), "{label}: {}", String::from_utf8_lossy(&out.stderr));
        assert!(stdout.contains("(3,4): Time point(s) 1"), "{label}: {stdout:?}");
    }
}
