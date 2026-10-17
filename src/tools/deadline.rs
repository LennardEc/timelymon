//! Waiting for a child process under a wall-clock deadline, for verify's
//! subprocesses and scale's monitor processes: poll `try_wait` until the child
//! exits or the deadline passes, then stop the child by the caller's rule.

use std::io;
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

/// How a child is stopped at its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// SIGKILL to the child alone (`Child::kill`), then reap it.
    Kill,
    /// SIGTERM to the child's process group (the child leads its own group,
    /// `CommandExt::process_group(0)`); SIGKILL to the group once `grace` ends
    /// with any member left.
    TerminateGroup { grace: Duration },
}

/// How a wait ended: the status when the child was reaped, and whether the
/// deadline stopped it.
#[derive(Clone, Copy, Debug)]
pub struct Waited {
    pub status: Option<ExitStatus>,
    pub timed_out: bool,
}

/// A deadline that started at a point in time; no limit never expires.
#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    started: Instant,
    limit: Option<Duration>,
    poll: Duration,
    stop: Stop,
}

impl Deadline {
    /// A deadline `limit` from now, checked every `poll`.
    pub fn start(limit: Option<Duration>, poll: Duration, stop: Stop) -> Deadline {
        assert!(poll > Duration::ZERO, "Deadline: a zero poll interval spins");
        Deadline { started: Instant::now(), limit, poll, stop }
    }

    pub fn expired(&self) -> bool {
        self.limit.is_some_and(|l| self.started.elapsed() >= l)
    }

    /// Waits for `child` until the deadline, then stops it by the deadline's
    /// rule. An error of `try_wait` ends the wait with that error.
    pub fn wait(&self, child: &mut Child) -> io::Result<Waited> {
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(Waited { status: Some(status), timed_out: false });
            }
            if self.expired() {
                let status = match self.stop {
                    Stop::Kill => {
                        let _ = child.kill();
                        child.wait().ok()
                    }
                    Stop::TerminateGroup { grace } => terminate_group(child, grace, self.poll),
                };
                return Ok(Waited { status, timed_out: true });
            }
            std::thread::sleep(self.poll);
        }
    }
}

/// SIGTERM to the child's group; SIGKILL once `grace` ends with any member left.
fn terminate_group(child: &mut Child, grace: Duration, poll: Duration) -> Option<ExitStatus> {
    let group = child.id() as libc::pid_t;
    signal_group(group, libc::SIGTERM);
    let grace_end = Instant::now() + grace;
    let mut status = None;
    loop {
        if status.is_none() {
            status = child.try_wait().ok().flatten();
        }
        if status.is_some() && !group_alive(group) {
            return status;
        }
        if Instant::now() >= grace_end {
            signal_group(group, libc::SIGKILL);
            return status.or_else(|| child.wait().ok());
        }
        std::thread::sleep(poll);
    }
}

/// Sends `signal` to every member of the process group `group`.
pub fn signal_group(group: libc::pid_t, signal: libc::c_int) {
    // SAFETY: kill with a negative pid signals the process group; no memory is touched.
    unsafe {
        libc::kill(-group, signal);
    }
}

fn group_alive(group: libc::pid_t) -> bool {
    // SAFETY: signal 0 only checks whether the group has a member.
    unsafe { libc::kill(-group, 0) == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::{CommandExt, ExitStatusExt};
    use std::process::Command;

    const POLL: Duration = Duration::from_millis(10);

    fn sh(script: &str) -> Command {
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c").arg(script);
        cmd
    }

    #[test]
    fn an_exit_before_the_deadline_is_its_status() {
        let mut child = sh("exit 3").spawn().unwrap();
        let waited = Deadline::start(Some(Duration::from_secs(30)), POLL, Stop::Kill).wait(&mut child).unwrap();
        assert!(!waited.timed_out);
        assert_eq!(waited.status.and_then(|s| s.code()), Some(3));
    }

    #[test]
    fn kill_stops_the_child_at_the_deadline() {
        let mut child = sh("sleep 30").spawn().unwrap();
        let started = Instant::now();
        let waited = Deadline::start(Some(Duration::from_millis(100)), POLL, Stop::Kill).wait(&mut child).unwrap();
        assert!(waited.timed_out);
        assert_eq!(waited.status.and_then(|s| s.signal()), Some(libc::SIGKILL));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn terminate_group_reaches_the_grandchildren() {
        // SIGTERM goes to the shell and both sleeps; nothing of the group may remain.
        let mut cmd = sh("sleep 30 & sleep 30; wait");
        cmd.process_group(0);
        let mut child = cmd.spawn().unwrap();
        let group = child.id() as libc::pid_t;
        let stop = Stop::TerminateGroup { grace: Duration::from_secs(5) };
        let waited = Deadline::start(Some(Duration::from_millis(100)), POLL, stop).wait(&mut child).unwrap();
        assert!(waited.timed_out);
        assert!(waited.status.is_some(), "the group leader is reaped");
        let gone = Instant::now() + Duration::from_secs(5);
        while group_alive(group) && Instant::now() < gone {
            std::thread::sleep(POLL);
        }
        assert!(!group_alive(group), "a group member survived");
    }

    #[test]
    fn no_limit_never_expires() {
        let deadline = Deadline::start(None, POLL, Stop::Kill);
        assert!(!deadline.expired());
        let mut child = sh("sleep 0.2; exit 0").spawn().unwrap();
        assert!(!deadline.wait(&mut child).unwrap().timed_out);
    }
}
