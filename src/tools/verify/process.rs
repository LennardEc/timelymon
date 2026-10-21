//! Wall-clock limits for verify's subprocesses and in-process runs (moved
//! from `src/bin/verify.rs`).

use std::path::Path;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::tools::deadline::{Deadline, Stop};

/// Run a child to completion under a wall-clock deadline, returning what
/// `Command::output()` would have.
///
/// stdout and stderr are drained by THREADS rather than after the wait. The
/// obvious shape -- poll `try_wait`, then read the pipes -- deadlocks as soon
/// as the child outgrows the pipe buffer: it blocks writing while we block
/// waiting, and the run then "times out" for a reason that is not a hang at
/// all. VeriMon emits one line per time-point, so any real oracle passes that
/// buffer immediately.
///
/// A deadline hit returns `ErrorKind::TimedOut` after killing the child, so
/// the caller can tell a hang apart from a missing binary. Only the child is
/// killed: a child that leaves descendants holding its pipes (a wrapper script
/// that does not `exec`) delays the return until they exit, so run the binary
/// itself.
pub fn run_with_deadline(cmd: Command, limit: Option<Duration>) -> std::io::Result<Output> {
    run_with_deadline_fed(cmd, None, limit)
}

/// [`run_with_deadline`], with `input` written to the child's stdin by a
/// thread of its own (closed when written); `None` leaves stdin as `cmd` set it.
pub fn run_with_deadline_fed(mut cmd: Command, input: Option<Vec<u8>>, limit: Option<Duration>) -> std::io::Result<Output> {
    use std::io::{Read, Write};
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let feed = input.map(|bytes| {
        let mut pipe = child.stdin.take().expect("piped stdin");
        // A child that exits early closes the pipe; the write error is moot.
        std::thread::spawn(move || {
            let _ = pipe.write_all(&bytes);
        })
    });
    let mut out_pipe = child.stdout.take().expect("piped stdout");
    let mut err_pipe = child.stderr.take().expect("piped stderr");
    let drain_out = std::thread::spawn(move || {
        let mut b = Vec::new();
        let _ = out_pipe.read_to_end(&mut b);
        b
    });
    let drain_err = std::thread::spawn(move || {
        let mut b = Vec::new();
        let _ = err_pipe.read_to_end(&mut b);
        b
    });

    let status = wait_or_kill(&mut child, limit)?;
    // After a kill the drains (and the feed) end on their own once the
    // child's pipes close.
    if let Some(f) = feed {
        let _ = f.join();
    }
    let stdout = drain_out.join().unwrap_or_default();
    let stderr = drain_err.join().unwrap_or_default();
    match status {
        Some(status) => Ok(Output { status, stdout, stderr }),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("no exit within {}s", limit.map_or(0, |l| l.as_secs())),
        )),
    }
}

/// Waits for `child` until `limit`; at the deadline it is killed and reaped,
/// and the result is `None`.
fn wait_or_kill(child: &mut Child, limit: Option<Duration>) -> std::io::Result<Option<ExitStatus>> {
    let waited = Deadline::start(limit, Duration::from_millis(10), Stop::Kill).wait(child)?;
    Ok(waited.status.filter(|_| !waited.timed_out))
}

/// Runs `cmd` with stdin and stdout closed and stderr written to `stderr`
/// (a file, so nothing has to be drained), under a deadline. `None` = killed
/// at the deadline. verify's child runs report through a record file.
pub fn run_to_file(mut cmd: Command, stderr: &Path, limit: Option<Duration>) -> std::io::Result<Option<ExitStatus>> {
    let err = std::fs::File::create(stderr)?;
    let mut child = cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(err).spawn()?;
    wait_or_kill(&mut child, limit)
}

/// Block until `done` is set or `limit` elapses. `true` means the deadline
/// won, i.e. the watched work never finished.
///
/// Split out from the watchdog thread purely so the timing can be tested: the
/// thread itself ends in `abort`, which no in-process test can survive.
pub fn wait_for_deadline(done: &AtomicBool, limit: Duration) -> bool {
    let started = Instant::now();
    while started.elapsed() < limit {
        if done.load(Ordering::SeqCst) {
            return false;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    !done.load(Ordering::SeqCst)
}

/// Aborts the process if one monitored run does not finish in time.
///
/// TimelyMon runs IN-PROCESS here, so a wedged timely worker cannot be
/// interrupted cooperatively -- there is no point in its loop that would check
/// a flag. The honest options are to hang or to abort, and hanging with no
/// output is the thing this exists to stop. `abort` rather than `exit` for the
/// same reason the worker-panic hook in `main` uses it: `exit` runs atexit
/// handlers and can itself block on a lock the wedged worker holds.
///
/// Disarmed by `Drop`, so bind it to a NAMED local. `let _ = RunWatchdog::arm(..)`
/// drops it immediately and watches nothing.
pub struct RunWatchdog {
    done: Arc<AtomicBool>,
}

impl RunWatchdog {
    pub fn arm(limit: Option<Duration>, detail: String) -> Self {
        let done = Arc::new(AtomicBool::new(false));
        if let Some(limit) = limit {
            let flag = Arc::clone(&done);
            std::thread::spawn(move || {
                if wait_for_deadline(&flag, limit) {
                    eprintln!("\nerror: {detail}");
                    std::process::abort();
                }
            });
        }
        Self { done }
    }
}

impl Drop for RunWatchdog {
    fn drop(&mut self) {
        self.done.store(true, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod oracle_deadline {
    use super::run_with_deadline;
    use std::process::Command;
    use std::time::{Duration, Instant};

    fn sh(script: &str) -> Command {
        let mut c = Command::new("/bin/sh");
        c.arg("-c").arg(script);
        c
    }

    /// The ordinary path: a child that exits is reported exactly as
    /// `Command::output()` would have reported it.
    #[test]
    fn returns_output_when_the_child_exits() {
        let out = run_with_deadline(sh("printf hello; printf oops >&2"), Some(Duration::from_secs(30)))
            .expect("child ran");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout), "hello");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "oops");
    }

    /// The whole point: a child that never finishes is killed at the deadline
    /// and reported as TimedOut, rather than blocking for ever the way
    /// `Command::output()` does.
    #[test]
    fn kills_the_child_at_the_deadline() {
        let started = Instant::now();
        // `exec`: the child is the sleep itself, as with VeriMon, also under a
        // `sh` (dash) that would otherwise fork it and keep the pipes open.
        let err = run_with_deadline(sh("exec sleep 60"), Some(Duration::from_secs(1)))
            .expect_err("should have timed out");
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut, "{err}");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "returned after {:?}, so it waited on the child rather than the deadline",
            started.elapsed()
        );
    }

    /// A child whose output outgrows the pipe buffer must still complete. Read
    /// after the wait instead of by a drain thread, this deadlocks: the child
    /// blocks writing while the parent blocks polling, and the run reports a
    /// timeout for a child that was never hung. VeriMon emits a line per
    /// time-point, so any real oracle is past 64K at once.
    #[test]
    fn survives_more_output_than_the_pipe_buffer() {
        let out = run_with_deadline(
            sh("head -c 4000000 /dev/zero"),
            Some(Duration::from_secs(60)),
        )
        .expect("child ran");
        assert!(out.status.success());
        assert_eq!(out.stdout.len(), 4_000_000);
    }

    /// Fed stdin reaches the child, and a child that reads more than a pipe
    /// buffer of it still completes.
    #[test]
    fn feeds_stdin() {
        let input: Vec<u8> = (0..300_000u32).flat_map(|i| format!("{i}\n").into_bytes()).collect();
        let out = super::run_with_deadline_fed(sh("wc -l"), Some(input), Some(Duration::from_secs(60)))
            .expect("child ran");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "300000");
    }

    /// A child run's stderr lands in its file; the deadline kills a hang.
    #[test]
    fn run_to_file_keeps_stderr_and_kills_at_the_deadline() {
        let dir = std::env::temp_dir().join(format!("verify_run_to_file_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let err = dir.join("child.stderr");
        let status = super::run_to_file(sh("echo out; echo boom >&2; exit 3"), &err, Some(Duration::from_secs(30)))
            .expect("child ran")
            .expect("child exited");
        assert_eq!(status.code(), Some(3));
        assert_eq!(std::fs::read_to_string(&err).unwrap(), "boom\n");
        let started = Instant::now();
        let killed = super::run_to_file(sh("sleep 60"), &err, Some(Duration::from_millis(300))).expect("child ran");
        assert!(killed.is_none());
        assert!(started.elapsed() < Duration::from_secs(20));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `--oracle-timeout 0` means no limit, and must not be read as an
    /// already-expired deadline that kills the child instantly.
    #[test]
    fn no_limit_does_not_expire() {
        let out = run_with_deadline(sh("sleep 1; printf done"), None).expect("child ran");
        assert!(out.status.success());
        assert_eq!(String::from_utf8_lossy(&out.stdout), "done");
    }
}

#[cfg(test)]
mod run_deadline {
    use super::{wait_for_deadline, RunWatchdog};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Work that finishes releases the watchdog, and does so PROMPTLY -- it
    /// must not sit out the rest of the limit before noticing.
    #[test]
    fn released_when_the_work_finishes() {
        let done = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&done);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            flag.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        assert!(!wait_for_deadline(&done, Duration::from_secs(30)));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "waited {:?}, so it sat out the limit instead of noticing the release",
            started.elapsed()
        );
    }

    /// Work that never finishes hits the deadline, which is what makes the
    /// thread abort.
    #[test]
    fn expires_when_the_work_never_finishes() {
        let done = AtomicBool::new(false);
        let started = Instant::now();
        assert!(wait_for_deadline(&done, Duration::from_millis(300)));
        assert!(started.elapsed() >= Duration::from_millis(300));
    }

    /// `Drop` must disarm. There is no assertion to write here: if it does not,
    /// the armed thread calls `abort` half a second from now and takes this
    /// whole test binary with it, which is a louder failure than any assert.
    /// The `let _ = ...` spelling is exactly the mistake that would cause the
    /// opposite bug -- a watchdog that disarms before the run it guards -- so
    /// the named binding is deliberate.
    #[test]
    fn drop_disarms_before_the_deadline() {
        {
            let _watchdog =
                RunWatchdog::arm(Some(Duration::from_millis(500)), "must not fire".into());
        }
        std::thread::sleep(Duration::from_millis(1200));
    }

    /// A limit of `None` (`--run-timeout 0`) arms nothing at all.
    #[test]
    fn no_limit_arms_nothing() {
        let watchdog = RunWatchdog::arm(None, "must not fire".into());
        std::thread::sleep(Duration::from_millis(300));
        drop(watchdog);
    }
}
