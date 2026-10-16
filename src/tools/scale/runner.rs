//! One measured process: `/usr/bin/time -l -o <file> <monitor> <args>` in its own
//! process group, its stdin fed as the lane says (`Feed`), its stdout read into
//! a `VerdictMultiset` while it runs, its stderr in a file, and a deadline after
//! which the group gets SIGTERM and, 5 s later, SIGKILL.

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use super::lanes::Feed;
use super::timing::TimeL;
use crate::tools::prefixed::strip_due_prefix;
use crate::tools::verdicts::{M1Stats, VerdictMultiset};

/// The resource meter every process runs under.
pub const TIME_BIN: &str = "/usr/bin/time";
/// The driver's `event-count` response delimiter, matched ASCII
/// case-insensitively (`response_collection.rs` `contains_delimiter`); TimelyMon
/// `-l` prints `Event count N` after every input line.
pub const LOCKSTEP_DELIMITER: &str = "event count";
/// Between SIGTERM and SIGKILL to the process group on a timeout.
const KILL_GRACE: Duration = Duration::from_secs(5);
/// How often the deadline wait looks at the process.
const POLL: Duration = Duration::from_millis(50);
/// `/usr/bin/time`'s note when the measured command died of a signal; it then
/// exits with 128 + the signal.
const TIME_ABNORMAL: &str = "command terminated abnormally";

/// What to run and where its files go.
#[derive(Clone, Debug)]
pub struct ProcessSpec {
    pub binary: PathBuf,
    /// The monitor's arguments (`Lane::monitor_args`).
    pub args: Vec<OsString>,
    pub input: PathBuf,
    pub feed: Feed,
    pub timeout: Duration,
    /// `time -l -o` target.
    pub time_file: PathBuf,
    /// The process's stderr; removed after a clean run that wrote nothing to it.
    pub stderr_file: PathBuf,
}

/// How the input reached the monitor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FeedReport {
    /// Lines written to the monitor; `None` when the file itself is stdin.
    pub lines: Option<u64>,
    /// Why feeding stopped early (a write to a monitor that exited, a read error).
    pub error: Option<String>,
}

/// How the process ended, as `/usr/bin/time`'s status tells it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Termination {
    /// Exit code of `/usr/bin/time` (the monitor's code, or 128 + its signal).
    pub exit: Option<i32>,
    /// The signal that ended the monitor (or `/usr/bin/time` itself).
    pub signal: Option<i32>,
}

impl Termination {
    /// A signal that ended `time` itself, or the monitor's signal from `time`'s
    /// 128 + N exit with its "command terminated abnormally" note.
    fn of(status: Option<ExitStatus>, stderr_tail: &str) -> Termination {
        let Some(status) = status else {
            return Termination::default();
        };
        if let Some(signal) = status.signal() {
            return Termination { exit: None, signal: Some(signal) };
        }
        match status.code() {
            Some(code) if code > 128 && stderr_tail.contains(TIME_ABNORMAL) => {
                Termination { exit: Some(code), signal: Some(code - 128) }
            }
            exit => Termination { exit, signal: None },
        }
    }

    fn clean(&self) -> bool {
        self.exit == Some(0) && self.signal.is_none()
    }
}

/// `VerdictMultiset::from_m1_text` over the process's stdout.
pub type VerdictsRead = Result<(VerdictMultiset, M1Stats), String>;

/// The result of one process.
#[derive(Debug)]
pub struct ProcessOutcome {
    pub termination: Termination,
    pub timed_out: bool,
    pub time: Result<TimeL, String>,
    pub verdicts: VerdictsRead,
    pub feed: FeedReport,
    /// The stderr file, when it was kept.
    pub stderr_kept: Option<PathBuf>,
}

impl ProcessOutcome {
    /// Exit 0, no signal, no timeout, and every figure read.
    pub fn ok(&self) -> bool {
        self.termination.clean()
            && !self.timed_out
            && self.time.is_ok()
            && self.verdicts.is_ok()
            && self.feed.error.is_none()
    }

    /// The errors of this process, `; `-joined (empty when there are none).
    pub fn notes(&self) -> String {
        let mut notes: Vec<String> = Vec::new();
        if self.timed_out {
            // `/usr/bin/time` is in the terminated group, so it usually writes no figures.
            notes.push("timed out: the process group was terminated".to_string());
        }
        if let Err(e) = &self.time {
            notes.push(format!("time: {e}"));
        }
        if let Err(e) = &self.verdicts {
            notes.push(format!("stdout: {e}"));
        }
        if let Some(e) = &self.feed.error {
            notes.push(format!("feed: {e}"));
        }
        notes.join("; ")
    }
}

/// What the pipe threads of one process found.
struct PipeResults {
    verdicts: VerdictsRead,
    feed: FeedReport,
}

/// The threads that serve a process's pipes, by feed.
enum Pipes {
    /// stdin is the file itself; one thread reads stdout.
    File { stdout: JoinHandle<VerdictsRead> },
    /// One thread writes the stripped input, one reads stdout.
    Streamed { stdin: JoinHandle<FeedReport>, stdout: JoinHandle<VerdictsRead> },
    /// One thread writes a line per answer and reads the answers.
    Lockstep { both: JoinHandle<PipeResults> },
}

impl Pipes {
    fn start(feed: Feed, child: &mut Child, input: &Path) -> io::Result<Pipes> {
        let stdout = BufReader::new(child.stdout.take().expect("stdout is piped"));
        let open_lines = || File::open(input).map(|f| BufReader::new(f).lines());
        let take_stdin = |child: &mut Child| child.stdin.take().expect("stdin is piped for a streamed feed");
        Ok(match feed {
            Feed::File => Pipes::File { stdout: std::thread::spawn(move || read_verdicts(stdout)) },
            Feed::StripPrefix => {
                let lines = open_lines()?;
                let stdin = take_stdin(child);
                Pipes::Streamed {
                    stdin: std::thread::spawn(move || stream_stripped(lines, stdin)),
                    stdout: std::thread::spawn(move || read_verdicts(stdout)),
                }
            }
            Feed::Lockstep => {
                let lines = open_lines()?;
                let stdin = take_stdin(child);
                Pipes::Lockstep {
                    both: std::thread::spawn(move || {
                        let mut lockstep = Lockstep::new(stdout, stdin, lines);
                        let verdicts = read_verdicts(&mut lockstep);
                        PipeResults { verdicts, feed: lockstep.into_report() }
                    }),
                }
            }
        })
    }

    fn join(self) -> PipeResults {
        let panicked = |what: &str| format!("{what} thread panicked");
        let read = |h: JoinHandle<VerdictsRead>| h.join().unwrap_or_else(|_| Err(panicked("stdout")));
        match self {
            Pipes::File { stdout } => PipeResults { verdicts: read(stdout), feed: FeedReport::default() },
            Pipes::Streamed { stdin, stdout } => PipeResults {
                verdicts: read(stdout),
                feed: stdin
                    .join()
                    .unwrap_or_else(|_| FeedReport { lines: None, error: Some(panicked("stdin")) }),
            },
            Pipes::Lockstep { both } => both.join().unwrap_or_else(|_| PipeResults {
                verdicts: Err(panicked("lockstep")),
                feed: FeedReport { lines: None, error: Some(panicked("lockstep")) },
            }),
        }
    }
}

/// How the wait for a process ended.
struct Waited {
    status: Option<ExitStatus>,
    timed_out: bool,
}

/// A spawned process and the threads that serve its pipes.
pub struct ProcessRun {
    child: Child,
    spec: ProcessSpec,
    started: Instant,
    pipes: Pipes,
}

impl ProcessRun {
    /// Spawns the process and its pipe threads. The input is opened before
    /// the spawn for a file feed; a streamed feed's input is opened right after
    /// it (an error then terminates the spawned group).
    pub fn start(spec: &ProcessSpec) -> io::Result<ProcessRun> {
        let mut cmd = Command::new(TIME_BIN);
        cmd.arg("-l").arg("-o").arg(&spec.time_file).arg(&spec.binary).args(&spec.args);
        cmd.process_group(0);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::from(File::create(&spec.stderr_file)?));
        match spec.feed {
            Feed::File => cmd.stdin(Stdio::from(File::open(&spec.input)?)),
            Feed::StripPrefix | Feed::Lockstep => cmd.stdin(Stdio::piped()),
        };
        if !spec.input.is_file() {
            return Err(io::Error::new(io::ErrorKind::NotFound, format!("{}: no such input", spec.input.display())));
        }
        let mut child = cmd.spawn()?;
        let started = Instant::now();
        match Pipes::start(spec.feed, &mut child, &spec.input) {
            Ok(pipes) => Ok(ProcessRun { child, spec: spec.clone(), started, pipes }),
            Err(e) => {
                signal_group(child.id() as libc::pid_t, libc::SIGKILL);
                let _ = child.wait();
                Err(e)
            }
        }
    }

    /// Waits for the process (deadline, then SIGTERM and SIGKILL to its group),
    /// joins the pipe threads and reads the time file.
    pub fn finish(mut self) -> ProcessOutcome {
        let waited = self.wait_with_deadline();
        let PipeResults { verdicts, feed } = self.pipes.join();
        let termination = Termination::of(waited.status, &stderr_tail(&self.spec.stderr_file));
        let mut outcome = ProcessOutcome {
            termination,
            timed_out: waited.timed_out,
            time: TimeL::read(&self.spec.time_file),
            verdicts,
            feed,
            stderr_kept: None,
        };
        let empty_stderr = std::fs::metadata(&self.spec.stderr_file).map_or(false, |m| m.len() == 0);
        if outcome.ok() && empty_stderr {
            let _ = std::fs::remove_file(&self.spec.stderr_file);
        } else {
            outcome.stderr_kept = Some(self.spec.stderr_file.clone());
        }
        outcome
    }

    fn wait_with_deadline(&mut self) -> Waited {
        loop {
            match self.child.try_wait() {
                Ok(Some(status)) => return Waited { status: Some(status), timed_out: false },
                Ok(None) => {}
                Err(_) => return Waited { status: self.child.wait().ok(), timed_out: false },
            }
            if self.started.elapsed() >= self.spec.timeout {
                return Waited { status: self.terminate_group(), timed_out: true };
            }
            std::thread::sleep(POLL);
        }
    }

    /// SIGTERM to the group; SIGKILL once the grace period ends with any member left.
    fn terminate_group(&mut self) -> Option<ExitStatus> {
        let group = self.child.id() as libc::pid_t;
        signal_group(group, libc::SIGTERM);
        let grace_end = Instant::now() + KILL_GRACE;
        let mut status = None;
        loop {
            if status.is_none() {
                status = self.child.try_wait().ok().flatten();
            }
            if status.is_some() && !group_alive(group) {
                return status;
            }
            if Instant::now() >= grace_end {
                signal_group(group, libc::SIGKILL);
                return status.or_else(|| self.child.wait().ok());
            }
            std::thread::sleep(POLL);
        }
    }
}

/// Runs one process to its end.
pub fn run_process(spec: &ProcessSpec) -> io::Result<ProcessOutcome> {
    Ok(ProcessRun::start(spec)?.finish())
}

fn signal_group(group: libc::pid_t, signal: libc::c_int) {
    // SAFETY: kill with a negative pid signals the process group; no memory is touched.
    unsafe {
        libc::kill(-group, signal);
    }
}

fn group_alive(group: libc::pid_t) -> bool {
    // SAFETY: signal 0 only checks whether the group has a member.
    unsafe { libc::kill(-group, 0) == 0 }
}

fn read_verdicts<R: BufRead>(r: R) -> VerdictsRead {
    VerdictMultiset::from_m1_text(r).map_err(|e| e.to_string())
}


/// The last 4 KiB of the stderr file (where `time` writes its note).
fn stderr_tail(path: &Path) -> String {
    let Ok(mut f) = File::open(path) else {
        return String::new();
    };
    let len = f.metadata().map_or(0, |m| m.len());
    let _ = f.seek(SeekFrom::Start(len.saturating_sub(4096)));
    let mut bytes = Vec::new();
    let _ = f.read_to_end(&mut bytes);
    String::from_utf8_lossy(&bytes).into_owned()
}

/// One input line as the monitor gets it: the line without its due prefix and
/// with a newline (the driver's `strip` and `format_input_line`).
fn monitor_line(line: &str) -> String {
    let mut out = String::with_capacity(line.len() + 1);
    out.push_str(strip_due_prefix(line));
    out.push('\n');
    out
}

/// `Feed::StripPrefix`: every line of the input, stripped, in one stream.
fn stream_stripped<I: Iterator<Item = io::Result<String>>>(lines: I, stdin: ChildStdin) -> FeedReport {
    let mut report = FeedReport { lines: Some(0), error: None };
    let mut out = BufWriter::new(stdin);
    for line in lines {
        let written = line.and_then(|l| out.write_all(monitor_line(&l).as_bytes()));
        if let Err(e) = written {
            report.error = Some(e.to_string());
            return report;
        }
        report.lines = report.lines.map(|n| n + 1);
    }
    if let Err(e) = out.flush() {
        report.error = Some(e.to_string());
    }
    report
}

/// The driver's lockstep (`--mode accelerated --response-mode event-count
/// --input-aggregation-number 1`, TimelyMon `-l`): one stripped input line is
/// written, the monitor's output is read up to a line containing
/// `LOCKSTEP_DELIMITER`, then the next line is written; after the last line the
/// monitor's stdin is closed and its output read to the end.
///
/// It is a `BufRead` over the monitor's output, so `VerdictMultiset::from_m1_text`
/// reads every output line (delimiter lines count as other lines) while the
/// input is paced by it. The first line is written on the first read. A write
/// that fails (the monitor has exited) ends the input; the output is still read
/// to its end.
pub struct Lockstep<R, W, I> {
    output: R,
    input: Option<W>,
    lines: I,
    line: Vec<u8>,
    pos: usize,
    started: bool,
    report: FeedReport,
}

impl<R: BufRead, W: Write, I: Iterator<Item = io::Result<String>>> Lockstep<R, W, I> {
    pub fn new(output: R, input: W, lines: I) -> Self {
        Lockstep {
            output,
            input: Some(input),
            lines,
            line: Vec::new(),
            pos: 0,
            started: false,
            report: FeedReport { lines: Some(0), error: None },
        }
    }

    pub fn into_report(self) -> FeedReport {
        self.report
    }

    /// Writes the next input line, or closes the input after the last one.
    fn send_next(&mut self) {
        let Some(input) = self.input.as_mut() else {
            return;
        };
        let sent = match self.lines.next() {
            None => {
                self.input = None;
                return;
            }
            Some(line) => line.and_then(|l| {
                input.write_all(monitor_line(&l).as_bytes())?;
                input.flush()
            }),
        };
        match sent {
            Ok(()) => self.report.lines = self.report.lines.map(|n| n + 1),
            Err(e) => {
                self.report.error = Some(e.to_string());
                self.input = None;
            }
        }
    }
}

fn is_delimiter(line: &[u8]) -> bool {
    let needle = LOCKSTEP_DELIMITER.as_bytes();
    line.windows(needle.len()).any(|w| w.eq_ignore_ascii_case(needle))
}

impl<R: BufRead, W: Write, I: Iterator<Item = io::Result<String>>> BufRead for Lockstep<R, W, I> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.pos >= self.line.len() {
            if !self.started {
                self.started = true;
                self.send_next();
            }
            self.line.clear();
            self.pos = 0;
            self.output.read_until(b'\n', &mut self.line)?;
            if is_delimiter(&self.line) {
                self.send_next();
            }
        }
        Ok(&self.line[self.pos..])
    }

    fn consume(&mut self, amt: usize) {
        self.pos = (self.pos + amt).min(self.line.len());
    }
}

impl<R: BufRead, W: Write, I: Iterator<Item = io::Result<String>>> Read for Lockstep<R, W, I> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let available = self.fill_buf()?;
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::rc::Rc;

    /// A fake `-l` monitor: each complete input line it receives is answered by
    /// the closure's output lines plus `Event count N`; on close it prints its
    /// tail. The reader side hands out what was answered so far; reading with
    /// nothing answered and the input still open means the lockstep loop read
    /// before writing, which the fake reports as a test failure.
    struct FakeMonitor {
        out: VecDeque<u8>,
        pending: Vec<u8>,
        received: Vec<String>,
        closed: bool,
        answer: fn(&str) -> Vec<String>,
    }

    struct FakeStdin(Rc<RefCell<FakeMonitor>>);
    struct FakeStdout(Rc<RefCell<FakeMonitor>>);

    impl Write for FakeStdin {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut m = self.0.borrow_mut();
            m.pending.extend_from_slice(buf);
            while let Some(end) = m.pending.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = m.pending.drain(..=end).collect();
                let line = String::from_utf8(line[..line.len() - 1].to_vec()).unwrap();
                let mut reply = (m.answer)(&line);
                m.received.push(line);
                reply.push(format!("Event count {}", m.received.len()));
                for r in reply {
                    m.out.extend(r.bytes());
                    m.out.push_back(b'\n');
                }
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Drop for FakeStdin {
        fn drop(&mut self) {
            let mut m = self.0.borrow_mut();
            m.closed = true;
            m.out.extend(b"('tail'): Time point(s) 99\n");
        }
    }

    impl Read for FakeStdout {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let mut m = self.0.borrow_mut();
            assert!(!m.out.is_empty() || m.closed, "lockstep read while the monitor waits for input");
            let n = buf.len().min(m.out.len());
            for (slot, byte) in buf.iter_mut().zip(m.out.drain(..n)) {
                *slot = byte;
            }
            Ok(n)
        }
    }

    fn fake(answer: fn(&str) -> Vec<String>) -> Rc<RefCell<FakeMonitor>> {
        Rc::new(RefCell::new(FakeMonitor {
            out: VecDeque::new(),
            pending: Vec::new(),
            received: Vec::new(),
            closed: false,
            answer,
        }))
    }

    fn lines(text: &str) -> impl Iterator<Item = io::Result<String>> + '_ {
        text.lines().map(|l| Ok(l.to_string()))
    }

    #[test]
    fn one_line_per_answer_prefix_stripped_and_tail_read() {
        let monitor = fake(|line| {
            if line.starts_with('A') {
                vec![format!("('{line}'): Time point(s) 1"), "SETTLED: Time point(s) 0".into()]
            } else {
                Vec::new()
            }
        });
        let input = "17\tA1\n18\t>ELAPSED 0 @ 17<\nA2\n";
        let mut lockstep = Lockstep::new(
            BufReader::with_capacity(3, FakeStdout(monitor.clone())),
            FakeStdin(monitor.clone()),
            lines(input),
        );
        let (verdicts, stats) = VerdictMultiset::from_m1_text(&mut lockstep).unwrap();
        let report = lockstep.into_report();
        assert_eq!(report, FeedReport { lines: Some(3), error: None });
        assert_eq!(monitor.borrow().received, vec!["A1", ">ELAPSED 0 @ 17<", "A2"]);
        let got: Vec<String> = verdicts.iter().map(|(k, c)| format!("{} {} {c}", k.tp, k.valuation)).collect();
        assert_eq!(got, vec!["1 ('A1') 1", "1 ('A2') 1", "99 ('tail') 1"]);
        assert_eq!(stats, M1Stats { verdict_lines: 3, settled_lines: 2, other_lines: 3 });
    }

    #[test]
    fn delimiter_matches_case_insensitively_like_the_driver() {
        assert!(is_delimiter(b"Event count 12\n"));
        assert!(is_delimiter(b"EVENT COUNT"));
        assert!(!is_delimiter(b"('event','x'): Time point(s) 3"));
    }

    #[test]
    fn empty_input_closes_at_once() {
        let monitor = fake(|_| Vec::new());
        let mut lockstep =
            Lockstep::new(BufReader::new(FakeStdout(monitor.clone())), FakeStdin(monitor.clone()), lines(""));
        let (verdicts, _) = VerdictMultiset::from_m1_text(&mut lockstep).unwrap();
        assert_eq!(lockstep.into_report().lines, Some(0));
        assert_eq!(verdicts.total(), 1); // the tail printed on close
    }

    #[test]
    fn status_decoding_reads_times_abnormal_exit() {
        let exited = |code: i32| Some(ExitStatus::from_raw(code << 8));
        let t = |exit, signal| Termination { exit, signal };
        assert_eq!(Termination::of(exited(0), ""), t(Some(0), None));
        assert!(Termination::of(exited(0), "").clean());
        let abnormal = Termination::of(exited(134), "time: command terminated abnormally\n");
        assert_eq!(abnormal, t(Some(134), Some(6)));
        assert!(!abnormal.clean());
        assert_eq!(Termination::of(exited(134), ""), t(Some(134), None));
        assert_eq!(Termination::of(Some(ExitStatus::from_raw(15)), ""), t(None, Some(15)));
        assert_eq!(Termination::of(None, ""), t(None, None));
    }
}
