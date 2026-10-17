//! The idle guard: before each measured process, check that no other monitor,
//! build or harness runs and that the load is low; record what was seen, and
//! check the processes again once the measured one has ended.

use std::process::Command;
use std::time::Duration;

/// Basenames of processes that disturb a measurement (prefix match, so renamed
/// copies such as `timelymon_292eba6d` count too).
pub const FOREIGN_NAMES: &[&str] = &[
    "timelymon",
    "monpoly",
    "main.exe",
    "OnlineExperimentDriver",
    "verimon",
    "verify",
    "scale",
    "cargo",
    "rustc",
    "dejavu",
    "ooomon",
    "java",
];

/// `--guard wait|record|off`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuardMode {
    /// Poll until idle, at most the configured wait; then record unclean and go on.
    Wait,
    /// Check and record, never wait.
    Record,
    /// No checks.
    Off,
}

impl GuardMode {
    pub fn parse(s: &str) -> Option<GuardMode> {
        match s {
            "wait" => Some(GuardMode::Wait),
            "record" => Some(GuardMode::Record),
            "off" => Some(GuardMode::Off),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            GuardMode::Wait => "wait",
            GuardMode::Record => "record",
            GuardMode::Off => "off",
        }
    }
}

/// What the guard saw around one process.
#[derive(Clone, Debug, PartialEq)]
pub struct GuardState {
    pub mode: GuardMode,
    pub waited_s: u64,
    pub load: LoadAverage,
    /// `pid:name` of foreign processes at the start.
    pub foreign_before: Vec<String>,
    /// `pid:name` of foreign processes once the measured process ended.
    pub foreign_after: Vec<String>,
    /// No foreign process before or after, and load1 below the limit at the start.
    /// Always false under `GuardMode::Off` (nothing was checked).
    pub clean: bool,
}

/// One row of `ps -Ao pid=,ppid=,comm=`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessEntry {
    pub pid: u32,
    pub ppid: u32,
    /// Basename of the executable.
    pub name: String,
}

/// A snapshot of the process table.
#[derive(Clone, Debug, Default)]
pub struct ProcessTable {
    entries: Vec<ProcessEntry>,
}

impl ProcessTable {
    pub fn snapshot() -> Result<ProcessTable, String> {
        let out = Command::new("/bin/ps")
            .args(["-Ao", "pid=,ppid=,comm="])
            .output()
            .map_err(|e| format!("cannot run ps: {e}"))?;
        if !out.status.success() {
            return Err(format!("ps failed: {}", out.status));
        }
        Ok(ProcessTable::parse(&String::from_utf8_lossy(&out.stdout)))
    }

    /// `pid ppid comm` per line; comm may contain spaces (a path). Lines that do
    /// not parse are skipped.
    pub fn parse(text: &str) -> ProcessTable {
        let entries = text
            .lines()
            .filter_map(|line| {
                let mut rest = line.trim_start();
                let mut field = || {
                    let (head, tail) = rest.split_once(char::is_whitespace)?;
                    rest = tail.trim_start();
                    head.parse::<u32>().ok()
                };
                let pid = field()?;
                let ppid = field()?;
                let comm = rest.trim();
                let name = comm.rsplit('/').next().unwrap_or(comm).to_string();
                (!name.is_empty()).then_some(ProcessEntry { pid, ppid, name })
            })
            .collect();
        ProcessTable { entries }
    }

    /// `pid:name` of every process whose basename starts with one of
    /// `FOREIGN_NAMES`, except `me`, its ancestors (a `cargo run` that started
    /// it) and its descendants (its own measured processes).
    pub fn foreign(&self, me: u32) -> Vec<String> {
        let parent_of = |pid: u32| self.entries.iter().find(|e| e.pid == pid).map(|e| e.ppid);
        let mut own: Vec<u32> = vec![me];
        let mut up = me;
        while let Some(ppid) = parent_of(up) {
            if ppid == 0 || own.contains(&ppid) {
                break;
            }
            own.push(ppid);
            up = ppid;
        }
        let descends_from_me = |pid: u32| {
            let mut at = pid;
            for _ in 0..self.entries.len() {
                match parent_of(at) {
                    Some(p) if p == me => return true,
                    Some(p) if p != 0 && p != at => at = p,
                    _ => return false,
                }
            }
            false
        };
        self.entries
            .iter()
            .filter(|e| FOREIGN_NAMES.iter().any(|n| e.name.starts_with(n)))
            .filter(|e| !own.contains(&e.pid) && !descends_from_me(e.pid))
            .map(|e| format!("{}:{}", e.pid, e.name))
            .collect()
    }
}

/// The 1- and 5-minute load averages.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LoadAverage {
    pub load1: f64,
    pub load5: f64,
}

impl LoadAverage {
    /// By `getloadavg`.
    pub fn read() -> Result<LoadAverage, String> {
        let mut loads = [0.0f64; 3];
        // SAFETY: getloadavg writes at most `nelem` (3) doubles into the buffer.
        let n = unsafe { libc::getloadavg(loads.as_mut_ptr(), 3) };
        if n < 2 {
            return Err("getloadavg failed".to_string());
        }
        Ok(LoadAverage { load1: loads[0], load5: loads[1] })
    }

    /// Unknown (a failed read): never below a limit.
    pub fn unknown() -> LoadAverage {
        LoadAverage { load1: f64::NAN, load5: f64::NAN }
    }
}

/// One look at the machine: the foreign processes and the load.
#[derive(Clone, Debug)]
struct Observation {
    foreign: Vec<String>,
    load: LoadAverage,
}

impl Observation {
    fn take(me: u32) -> Observation {
        let foreign = match ProcessTable::snapshot() {
            Ok(table) => table.foreign(me),
            Err(e) => vec![format!("ps-error:{e}")],
        };
        let load = LoadAverage::read().unwrap_or_else(|e| {
            eprintln!("scale: {e}");
            LoadAverage::unknown()
        });
        Observation { foreign, load }
    }

    /// No foreign process and load1 below the limit (NaN is never below).
    fn idle(&self, max_load: f64) -> bool {
        self.foreign.is_empty() && self.load.load1 < max_load
    }
}

/// The default load limit: half the online CPUs.
pub fn default_max_load() -> f64 {
    0.5 * std::thread::available_parallelism().map_or(1, |n| n.get()) as f64
}

/// The idle guard of one scale run.
#[derive(Clone, Debug)]
pub struct IdleGuard {
    mode: GuardMode,
    max_load: f64,
    max_wait: Duration,
    poll: Duration,
    me: u32,
}

impl IdleGuard {
    pub fn new(mode: GuardMode, max_load: f64, max_wait: Duration) -> IdleGuard {
        assert!(max_load > 0.0, "IdleGuard: load limit {max_load} is not positive");
        IdleGuard { mode, max_load, max_wait, poll: Duration::from_secs(10), me: std::process::id() }
    }

    pub fn mode(&self) -> GuardMode {
        self.mode
    }

    pub fn max_load(&self) -> f64 {
        self.max_load
    }

    /// Before a process: under `Wait`, poll every 10 s until no foreign process
    /// runs and load1 < the limit, at most `max_wait`; under `Record`, check
    /// once; under `Off`, check nothing. A failing `ps` or `getloadavg` counts
    /// as not idle (reported on stderr).
    pub fn wait(&self) -> GuardState {
        let mut state = GuardState {
            mode: self.mode,
            waited_s: 0,
            load: LoadAverage::unknown(),
            foreign_before: Vec::new(),
            foreign_after: Vec::new(),
            clean: false,
        };
        if self.mode == GuardMode::Off {
            return state;
        }
        loop {
            let seen = Observation::take(self.me);
            state.clean = seen.idle(self.max_load);
            state.load = seen.load;
            state.foreign_before = seen.foreign;
            let waited = Duration::from_secs(state.waited_s);
            if state.clean || self.mode == GuardMode::Record || waited >= self.max_wait {
                return state;
            }
            if state.waited_s % 300 == 0 {
                eprintln!(
                    "scale: waiting for an idle machine (load1 {:.2}, limit {:.2}; foreign: {})",
                    state.load.load1,
                    self.max_load,
                    state.foreign_before.join(" ")
                );
            }
            std::thread::sleep(self.poll);
            state.waited_s += self.poll.as_secs();
        }
    }

    /// After the process: record the foreign processes again; any makes the
    /// state unclean.
    pub fn recheck(&self, state: &mut GuardState) {
        if self.mode == GuardMode::Off {
            return;
        }
        state.foreign_after = Observation::take(self.me).foreign;
        state.clean &= state.foreign_after.is_empty();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PS: &str = "    1     0 /sbin/launchd
  100     1 /usr/bin/zsh
  200   100 /Users/x/.cargo/bin/cargo
  300   200 /tmp/target/release/scale
  400   300 /usr/bin/time
  401   400 /tmp/scale_dev/timelymon_292eba6d
  500     1 /tmp/target/release/timelymon
  600     1 /Applications/My App.app/Contents/MacOS/My App
  700     1 rustc
";

    #[test]
    fn parses_ps_rows_with_spaces_in_paths() {
        let t = ProcessTable::parse(PS);
        assert_eq!(t.entries.len(), 9);
        assert_eq!(t.entries[7], ProcessEntry { pid: 600, ppid: 1, name: "My App".into() });
        assert_eq!(t.entries[8].name, "rustc");
    }

    #[test]
    fn foreign_excludes_self_ancestors_and_descendants() {
        let t = ProcessTable::parse(PS);
        assert_eq!(t.foreign(300), vec!["500:timelymon", "700:rustc"]);
        // Seen from elsewhere, the scale run, its cargo and its monitor are foreign.
        assert_eq!(t.foreign(600), vec!["200:cargo", "300:scale", "401:timelymon_292eba6d", "500:timelymon", "700:rustc"]);
    }

    #[test]
    fn modes_parse() {
        for m in [GuardMode::Wait, GuardMode::Record, GuardMode::Off] {
            assert_eq!(GuardMode::parse(m.name()), Some(m));
        }
        assert_eq!(GuardMode::parse("x"), None);
    }

    #[test]
    fn off_checks_nothing_and_is_never_clean() {
        let guard = IdleGuard::new(GuardMode::Off, 1.0, Duration::ZERO);
        let mut state = guard.wait();
        guard.recheck(&mut state);
        assert!(!state.clean && state.foreign_before.is_empty() && state.load.load1.is_nan());
    }

    #[test]
    fn load_average_reads() {
        let load = LoadAverage::read().unwrap();
        assert!(load.load1 >= 0.0 && load.load5 >= 0.0);
        assert!(default_max_load() >= 0.5);
        let unknown = Observation { foreign: Vec::new(), load: LoadAverage::unknown() };
        assert!(!unknown.idle(f64::MAX), "an unknown load is never idle");
        let quiet = Observation { foreign: Vec::new(), load: LoadAverage { load1: 0.1, load5: 0.1 } };
        assert!(quiet.idle(0.5) && !quiet.idle(0.1));
    }
}
