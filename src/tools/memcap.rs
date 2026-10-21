//! A watchdog for runs whose memory can grow without bound (`src/bin/memcap.rs`):
//! it runs a command and kills every process of the run when one of them has
//! a physical footprint above a per-process limit, when their footprints sum
//! to more than a total limit, or when the time limit passes. macOS does not
//! enforce `ulimit -v` or `ulimit -d`, hence this.
//!
//! The processes of a run are the command's process group (the command leads
//! a new one) and every descendant of the command, also one that leads a
//! process group of its own (as scale's monitor processes do). The footprint
//! is, on macOS, what Activity Monitor shows (resident and compressed memory,
//! `ri_phys_footprint`), on Linux resident plus swapped memory (`VmRSS` +
//! `VmSwap`). On other systems it is not measured and only the time limit
//! holds.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::process::CommandExt;
use std::process::{Command, ExitStatus};
use std::time::Duration;

use crate::tools::deadline::{Deadline, Stop};

/// One mebibyte, the unit of the command line's limits.
pub const MB: u64 = 1 << 20;

/// What a run may use.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Bytes of footprint one process may have.
    pub per_process: u64,
    /// Bytes of footprint all processes of the run may have together.
    pub total: u64,
    /// Wall time from the start.
    pub time: Duration,
}

/// How a run ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ending {
    /// The command exited, or a signal from elsewhere ended it.
    Exited(ExitStatus),
    /// A memory limit was passed: which one, by how much.
    Memory(String),
    /// The time limit passed.
    Time,
    /// The watchdog itself received this signal, and stopped the run.
    Signal(i32),
}

impl Ending {
    /// The exit code of the watchdog: the command's own; 123 when a memory
    /// limit stopped the run, 124 when the time limit did; 128 + n when
    /// signal n ended the command or the watchdog.
    pub fn exit_code(&self) -> i32 {
        use std::os::unix::process::ExitStatusExt;
        match self {
            Ending::Exited(status) => status.code().unwrap_or_else(|| 128 + status.signal().unwrap_or(0)),
            Ending::Memory(_) => 123,
            Ending::Time => 124,
            Ending::Signal(sig) => 128 + sig,
        }
    }
}

/// The highest footprints seen during a run, in bytes: of one process, and
/// of all processes of the run together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Peak {
    pub process: u64,
    pub total: u64,
}

/// A finished run.
#[derive(Clone, Debug)]
pub struct Outcome {
    pub ending: Ending,
    pub peak: Peak,
}

/// Runs `command` under `limits`, measuring every `poll`. `stop` is asked at
/// every measurement whether to stop the run anyway (the binary answers with
/// a signal it received). Whatever ends the run, no process of it outlives
/// this call: the command's process group and every descendant are killed
/// (SIGKILL), also after the command exited by itself.
pub fn run(mut command: Command, limits: Limits, poll: Duration, stop: impl Fn() -> Option<i32>) -> io::Result<Outcome> {
    let mut child = command.process_group(0).spawn()?;
    let root = child.id() as i32;
    let deadline = Deadline::start(Some(limits.time), poll, Stop::Kill);
    let mut peak = Peak::default();
    // The processes of the run at the last measurement: a descendant in a
    // group of its own is no longer found from the command once the command
    // has exited and been reaped.
    let mut last = Members::default();
    loop {
        if let Some(status) = child.try_wait()? {
            kill_run(root, &last);
            return Ok(Outcome { ending: Ending::Exited(status), peak });
        }
        let mut total = 0u64;
        let mut over = None;
        last = Members::of(root);
        for &pid in last.0.keys() {
            let Some(footprint) = platform::footprint(pid) else { continue };
            total += footprint;
            peak.process = peak.process.max(footprint);
            if footprint > limits.per_process && over.is_none() {
                over = Some(format!(
                    "pid {pid} footprint {} MB > {} MB",
                    footprint / MB,
                    limits.per_process / MB
                ));
            }
        }
        peak.total = peak.total.max(total);
        if total > limits.total && over.is_none() {
            over = Some(format!("total footprint {} MB > {} MB", total / MB, limits.total / MB));
        }
        let ending = match (over, stop()) {
            (Some(why), _) => Some(Ending::Memory(why)),
            (None, Some(sig)) => Some(Ending::Signal(sig)),
            (None, None) if deadline.expired() => Some(Ending::Time),
            (None, None) => None,
        };
        if let Some(ending) = ending {
            kill_run(root, &last);
            child.wait()?;
            kill_run(root, &last);
            return Ok(Outcome { ending, peak });
        }
        std::thread::sleep(poll);
    }
}

/// Processes of a run, each with its start time, which tells it apart from
/// a later process that reuses its pid.
#[derive(Clone, Debug, Default)]
struct Members(BTreeMap<i32, u64>);

impl Members {
    /// The processes of the run `root` leads that still run.
    fn of(root: i32) -> Members {
        Members(platform::run_processes(root).into_iter().filter_map(|pid| Some((pid, platform::start_time(pid)?))).collect())
    }

    /// Those of `self` that still run as the same process.
    fn still_running(&self) -> impl Iterator<Item = (i32, u64)> + '_ {
        self.0.iter().map(|(&pid, &start)| (pid, start)).filter(|&(pid, start)| platform::start_time(pid) == Some(start))
    }
}

/// SIGKILL to the run's process group and to every process of the run, also
/// one of `last` that the command no longer leads to (its parent exited),
/// until none is left (bounded: a process that forks as fast as it is killed
/// is not chased for ever). The processes are found before the first signal:
/// once a parent is killed, its children are no longer found from it. The
/// command itself is left to its parent's wait.
fn kill_run(root: i32, last: &Members) {
    let mut targets = Members::of(root);
    targets.0.extend(last.still_running());
    for _ in 0..20 {
        targets.0.remove(&root);
        // SAFETY: killpg and kill only send a signal; no memory is touched.
        unsafe {
            libc::killpg(root, libc::SIGKILL);
        }
        for &pid in targets.0.keys() {
            // SAFETY: as above.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        std::thread::sleep(Duration::from_millis(10));
        let mut left = Members::of(root);
        left.0.extend(targets.still_running());
        left.0.remove(&root);
        if left.0.is_empty() {
            return;
        }
        targets = left;
    }
}

/// Whether this system's footprints are measured (see the module doc).
pub fn measures_memory() -> bool {
    platform::MEASURES
}

/// The footprint of `pid` in bytes, if this system measures it.
pub fn footprint(pid: i32) -> Option<u64> {
    platform::footprint(pid)
}

/// The processes of the run that `root` leads: its process group and every
/// descendant (see the module doc).
pub fn run_processes(root: i32) -> Vec<i32> {
    platform::run_processes(root)
}

#[cfg(target_os = "macos")]
mod platform {
    use std::collections::BTreeSet;
    use std::os::raw::{c_int, c_void};

    pub const MEASURES: bool = true;

    // <sys/proc_info.h>: which processes proc_listpids lists.
    const PROC_PGRP_ONLY: u32 = 2;
    const PROC_PPID_ONLY: u32 = 6;

    /// The pids proc_listpids lists for `kind` and `of`.
    fn list(kind: u32, of: i32) -> Vec<i32> {
        let mut buf = vec![0i32; 256];
        loop {
            let size = (buf.len() * std::mem::size_of::<i32>()) as c_int;
            // SAFETY: the buffer holds `size` bytes; the call writes at most that.
            let bytes = unsafe { libc::proc_listpids(kind, of as u32, buf.as_mut_ptr() as *mut c_void, size) };
            if bytes <= 0 {
                return Vec::new();
            }
            let n = bytes as usize / std::mem::size_of::<i32>();
            if n < buf.len() {
                buf.truncate(n);
                buf.retain(|&pid| pid > 0);
                return buf;
            }
            buf.resize(buf.len() * 2, 0);
        }
    }

    pub fn run_processes(root: i32) -> Vec<i32> {
        let mut found: BTreeSet<i32> = list(PROC_PGRP_ONLY, root).into_iter().collect();
        let mut todo: Vec<i32> = found.iter().copied().chain([root]).collect();
        while let Some(pid) = todo.pop() {
            for child in list(PROC_PPID_ONLY, pid) {
                if found.insert(child) {
                    todo.push(child);
                }
            }
        }
        found.into_iter().collect()
    }

    /// The usage record of a process that still runs (not one that exited
    /// and waits for its parent).
    fn usage(pid: i32) -> Option<libc::rusage_info_v0> {
        // SAFETY: rusage_info_v0 is plain data; the call fills it for
        // RUSAGE_INFO_V0 (libc types the buffer as `*mut rusage_info_t`).
        let mut info: libc::rusage_info_v0 = unsafe { std::mem::zeroed() };
        let r = unsafe {
            libc::proc_pid_rusage(
                pid,
                libc::RUSAGE_INFO_V0,
                &mut info as *mut libc::rusage_info_v0 as *mut libc::rusage_info_t,
            )
        };
        (r == 0 && info.ri_proc_exit_abstime == 0).then_some(info)
    }

    pub fn footprint(pid: i32) -> Option<u64> {
        usage(pid).map(|u| u.ri_phys_footprint)
    }

    pub fn start_time(pid: i32) -> Option<u64> {
        usage(pid).map(|u| u.ri_proc_start_abstime)
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use std::collections::{BTreeMap, BTreeSet};

    pub const MEASURES: bool = true;

    /// (pid, parent, process group) of every process in /proc.
    fn processes() -> Vec<(i32, i32, i32)> {
        let Ok(dir) = std::fs::read_dir("/proc") else { return Vec::new() };
        dir.filter_map(|entry| {
            let pid: i32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
            // `pid (comm) state ppid pgrp ...`; comm may hold spaces and parentheses.
            let mut fields = stat[stat.rfind(')')? + 1..].split_whitespace().skip(1);
            let parent: i32 = fields.next()?.parse().ok()?;
            let group: i32 = fields.next()?.parse().ok()?;
            Some((pid, parent, group))
        })
        .collect()
    }

    pub fn run_processes(root: i32) -> Vec<i32> {
        let all = processes();
        let mut children: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
        for &(pid, parent, _) in &all {
            children.entry(parent).or_default().push(pid);
        }
        let mut found: BTreeSet<i32> = all.iter().filter(|p| p.2 == root).map(|p| p.0).collect();
        let mut todo: Vec<i32> = found.iter().copied().chain([root]).collect();
        while let Some(pid) = todo.pop() {
            for &child in children.get(&pid).into_iter().flatten() {
                if found.insert(child) {
                    todo.push(child);
                }
            }
        }
        found.into_iter().collect()
    }

    pub fn footprint(pid: i32) -> Option<u64> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        let kb = |key: &str| -> u64 {
            status
                .lines()
                .find_map(|l| l.strip_prefix(key))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
                .unwrap_or(0)
        };
        // A zombie has no VmRSS line: it holds no memory and does not run.
        status.lines().any(|l| l.starts_with("VmRSS:")).then(|| (kb("VmRSS:") + kb("VmSwap:")) * 1024)
    }

    pub fn start_time(pid: i32) -> Option<u64> {
        footprint(pid)?;
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // starttime is field 22; the fields after `(comm)` start at field 3.
        stat[stat.rfind(')')? + 1..].split_whitespace().nth(19)?.parse().ok()
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod platform {
    pub const MEASURES: bool = false;

    pub fn run_processes(_root: i32) -> Vec<i32> {
        Vec::new()
    }

    pub fn footprint(_pid: i32) -> Option<u64> {
        None
    }

    pub fn start_time(_pid: i32) -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn this_process_has_a_footprint() {
        if measures_memory() {
            assert!(footprint(std::process::id() as i32).is_some_and(|f| f > 0));
        }
    }

    /// The processes of a run reach a grandchild in a process group of its own.
    #[test]
    fn the_run_reaches_a_descendant_in_its_own_group() {
        if !measures_memory() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("memcap_tree_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pid_file = dir.join("grandchild");
        let script = format!("set -m; sleep 30 & echo $! > {}; sleep 30", pid_file.display());
        // A session of its own (so also a group of its own): with a controlling
        // terminal, `set -m` in a background group would be stopped by SIGTTOU.
        let mut cmd = Command::new("/bin/sh");
        // SAFETY: setsid is async-signal-safe and touches no memory of the parent.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        let mut child = cmd.arg("-c").arg(&script).spawn().unwrap();
        let root = child.id() as i32;
        let started = std::time::Instant::now();
        let grandchild: i32 = loop {
            if let Some(pid) = std::fs::read_to_string(&pid_file).ok().and_then(|s| s.trim().parse().ok()) {
                break pid;
            }
            assert!(started.elapsed() < Duration::from_secs(10), "no grandchild");
            std::thread::sleep(Duration::from_millis(10));
        };
        let mut found = run_processes(root);
        for _ in 0..100 {
            if found.contains(&grandchild) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
            found = run_processes(root);
        }
        kill_run(root, &Members::default());
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(&dir);
        assert!(found.contains(&root) && found.contains(&grandchild), "{found:?} (root {root}, grandchild {grandchild})");
        assert!(platform::start_time(grandchild).is_none(), "the grandchild survived the kill");
    }

    #[test]
    fn the_exit_code_says_what_ended_the_run() {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(Ending::Exited(ExitStatus::from_raw(3 << 8)).exit_code(), 3);
        assert_eq!(Ending::Exited(ExitStatus::from_raw(libc::SIGKILL)).exit_code(), 128 + libc::SIGKILL);
        assert_eq!(Ending::Memory(String::new()).exit_code(), 123);
        assert_eq!(Ending::Time.exit_code(), 124);
        assert_eq!(Ending::Signal(libc::SIGTERM).exit_code(), 128 + libc::SIGTERM);
    }
}
