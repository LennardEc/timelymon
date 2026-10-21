//! The resource figures of one measured process, and the meter that takes them.
//!
//! macOS: `/usr/bin/time -l -o <file>`. The first line holds
//! `<real> real <user> user <sys> sys`, every further line `<value>  <key>`.
//!
//! Linux: `perf stat -x , -e instructions:u,cycles:u -o <file>.perf --
//! /usr/bin/time -o <file> -f <LINUX_TIME_FORMAT>`. GNU time writes the same
//! first line and the maximum resident set size in KiB; perf writes the user-space
//! instruction and cycle counts as CSV. Linux has no peak memory footprint, so
//! the maximum resident set size stands in for it.
//!
//! `TimeL` keeps the keys a scalability comparison reads; `Metric` names them.
//! Figures are compared only between arms measured on the same host.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The resource figures of one process.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TimeL {
    pub real_s: f64,
    pub user_s: f64,
    pub sys_s: f64,
    pub max_rss_bytes: u64,
    pub instructions: u64,
    pub cycles: u64,
    pub peak_footprint_bytes: u64,
}

const MAX_RSS: &str = "maximum resident set size";
const INSTRUCTIONS: &str = "instructions retired";
const CYCLES: &str = "cycles elapsed";
const PEAK_FOOTPRINT: &str = "peak memory footprint";

impl TimeL {
    /// Parses `time -l` text. A missing key is an error that names every
    /// missing key.
    pub fn parse(text: &str) -> Result<TimeL, String> {
        let mut times: Option<(f64, f64, f64)> = None;
        let mut values: [Option<u64>; 4] = [None; 4];
        let keys = [MAX_RSS, INSTRUCTIONS, CYCLES, PEAK_FOOTPRINT];
        for line in text.lines() {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if let [real, "real", user, "user", sys, "sys", ..] = tokens.as_slice() {
                let secs = |s: &str| s.parse::<f64>().map_err(|e| format!("`{line}`: {e}"));
                times = Some((secs(real)?, secs(user)?, secs(sys)?));
                continue;
            }
            let Some((value, key)) = line.trim().split_once(char::is_whitespace) else {
                continue;
            };
            if let Some(slot) = keys.iter().position(|k| *k == key.trim()) {
                values[slot] = Some(value.parse().map_err(|e| format!("`{line}`: {e}"))?);
            }
        }
        let mut missing: Vec<&str> = keys
            .iter()
            .zip(values.iter())
            .filter(|(_, v)| v.is_none())
            .map(|(k, _)| *k)
            .collect();
        if times.is_none() {
            missing.insert(0, "real/user/sys");
        }
        match (times, values) {
            (Some((real_s, user_s, sys_s)), [Some(rss), Some(instr), Some(cyc), Some(foot)]) => {
                Ok(TimeL {
                    real_s,
                    user_s,
                    sys_s,
                    max_rss_bytes: rss,
                    instructions: instr,
                    cycles: cyc,
                    peak_footprint_bytes: foot,
                })
            }
            _ => Err(format!("time -l output lacks: {}", missing.join(", "))),
        }
    }

    pub fn read(path: &Path) -> Result<TimeL, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        TimeL::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    /// Parses GNU time's `LINUX_TIME_FORMAT` text and perf's CSV. Lines GNU time
    /// adds before its figures ("Command exited with non-zero status N",
    /// "Command terminated by signal N") are skipped. A missing figure is an
    /// error that names every missing figure.
    pub fn parse_linux(time_text: &str, perf_csv: &str) -> Result<TimeL, String> {
        let mut times: Option<(f64, f64, f64)> = None;
        let mut rss_kib: Option<u64> = None;
        for line in time_text.lines() {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if let [real, "real", user, "user", sys, "sys", ..] = tokens.as_slice() {
                let secs = |s: &str| s.parse::<f64>().map_err(|e| format!("`{line}`: {e}"));
                times = Some((secs(real)?, secs(user)?, secs(sys)?));
            } else if let Some(value) = line.strip_suffix(LINUX_MAX_RSS_KIB) {
                rss_kib = Some(value.trim().parse().map_err(|e| format!("`{line}`: {e}"))?);
            }
        }
        let mut counts: [Option<u64>; 2] = [None; 2];
        for line in perf_csv.lines().filter(|l| !l.starts_with('#')) {
            let fields: Vec<&str> = line.split(',').collect();
            let (Some(value), Some(event)) = (fields.first(), fields.get(2)) else {
                continue;
            };
            if let Some(slot) = PERF_EVENTS.iter().position(|e| e == event) {
                // perf writes `<not counted>` or `<not supported>` for a count it could not take.
                counts[slot] = value.parse().ok();
            }
        }
        let mut missing: Vec<&str> = Vec::new();
        if times.is_none() {
            missing.push("real/user/sys");
        }
        if rss_kib.is_none() {
            missing.push(LINUX_MAX_RSS_KIB);
        }
        missing.extend(PERF_EVENTS.iter().zip(counts.iter()).filter(|(_, c)| c.is_none()).map(|(e, _)| *e));
        match (times, rss_kib, counts) {
            (Some((real_s, user_s, sys_s)), Some(kib), [Some(instructions), Some(cycles)]) => Ok(TimeL {
                real_s,
                user_s,
                sys_s,
                max_rss_bytes: kib * 1024,
                instructions,
                cycles,
                peak_footprint_bytes: kib * 1024,
            }),
            _ => Err(format!("time/perf output lacks: {}", missing.join(", "))),
        }
    }
}

/// GNU time's line for the maximum resident set size, after its value.
const LINUX_MAX_RSS_KIB: &str = " maximum resident set size (KiB)";
/// GNU time's `-f` format; its first line matches `time -l`'s.
pub const LINUX_TIME_FORMAT: &str = "%e real %U user %S sys\n%M maximum resident set size (KiB)";
/// The perf events, in `TimeL` order: user-space instructions, then cycles.
const PERF_EVENTS: [&str; 2] = ["instructions:u", "cycles:u"];

/// Wraps a measured process in this host's meter and reads its figures back.
pub struct Meter;

impl Meter {
    /// The signal note the meter leaves when the measured command died of a
    /// signal (it then exits with 128 + the signal): BSD time writes it to
    /// stderr, GNU time to its output file.
    pub const SIGNAL_NOTE: &'static str =
        if cfg!(target_os = "linux") { "Command terminated by signal" } else { "command terminated abnormally" };

    /// The meter command for `binary args`, writing its figures next to `time_file`.
    pub fn command(time_file: &Path, binary: &Path, args: &[OsString]) -> Command {
        if cfg!(target_os = "linux") {
            let mut cmd = Command::new("perf");
            cmd.args(["stat", "-x", ",", "-e"]).arg(PERF_EVENTS.join(",")).arg("-o").arg(perf_file(time_file));
            cmd.args(["--", "/usr/bin/time", "-o"]).arg(time_file).args(["-f", LINUX_TIME_FORMAT]);
            cmd.arg(binary).args(args);
            cmd
        } else {
            let mut cmd = Command::new("/usr/bin/time");
            cmd.arg("-l").arg("-o").arg(time_file).arg(binary).args(args);
            cmd
        }
    }

    /// The figures of a process run under `Meter::command`.
    pub fn read(time_file: &Path) -> Result<TimeL, String> {
        if !cfg!(target_os = "linux") {
            return TimeL::read(time_file);
        }
        let read = |p: &Path| std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()));
        let perf = perf_file(time_file);
        TimeL::parse_linux(&read(time_file)?, &read(&perf)?).map_err(|e| format!("{}: {e}", time_file.display()))
    }

    /// Where the meter left a note on how the process ended: the output file
    /// on Linux, else nothing beyond stderr.
    pub fn note_file(time_file: &Path) -> Option<&Path> {
        cfg!(target_os = "linux").then_some(time_file)
    }
}

/// perf's CSV next to the time file.
fn perf_file(time_file: &Path) -> PathBuf {
    let mut name = time_file.as_os_str().to_owned();
    name.push(".perf");
    PathBuf::from(name)
}

/// A figure compared between arms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Metric {
    Instructions,
    Cycles,
    PeakFootprint,
    MaxRss,
    Wall,
}

impl Metric {
    pub const ALL: [Metric; 5] =
        [Metric::Instructions, Metric::Cycles, Metric::PeakFootprint, Metric::MaxRss, Metric::Wall];

    pub fn name(self) -> &'static str {
        match self {
            Metric::Instructions => "instructions",
            Metric::Cycles => "cycles",
            Metric::PeakFootprint => "peak_footprint",
            Metric::MaxRss => "max_rss",
            Metric::Wall => "wall_s",
        }
    }

    pub fn parse(name: &str) -> Option<Metric> {
        Metric::ALL.into_iter().find(|m| m.name() == name)
    }

    pub fn of(self, t: &TimeL) -> f64 {
        match self {
            Metric::Instructions => t.instructions as f64,
            Metric::Cycles => t.cycles as f64,
            Metric::PeakFootprint => t.peak_footprint_bytes as f64,
            Metric::MaxRss => t.max_rss_bytes as f64,
            Metric::Wall => t.real_s,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `/usr/bin/time -l -o f /bin/echo hi` on macOS 27 (Apple silicon).
    const SAMPLE: &str = "        0.04 real         0.00 user         0.00 sys
             1081344  maximum resident set size
                   0  average shared memory size
                   0  average unshared data size
                   0  average unshared stack size
                 218  page reclaims
                   1  page faults
                   0  swaps
                   0  block input operations
                   0  block output operations
                   0  messages sent
                   0  messages received
                   0  signals received
                   0  voluntary context switches
                  22  involuntary context switches
            12206516  instructions retired
            12810085  cycles elapsed
             1114352  peak memory footprint
";

    #[test]
    fn parses_the_macos_block() {
        let t = TimeL::parse(SAMPLE).unwrap();
        assert_eq!(
            t,
            TimeL {
                real_s: 0.04,
                user_s: 0.0,
                sys_s: 0.0,
                max_rss_bytes: 1_081_344,
                instructions: 12_206_516,
                cycles: 12_810_085,
                peak_footprint_bytes: 1_114_352,
            }
        );
        assert_eq!(Metric::Instructions.of(&t), 12_206_516.0);
        assert_eq!(Metric::Wall.of(&t), 0.04);
    }

    #[test]
    fn a_missing_key_is_an_error_naming_it() {
        let without: String =
            SAMPLE.lines().filter(|l| !l.contains("instructions retired")).map(|l| format!("{l}\n")).collect();
        let err = TimeL::parse(&without).unwrap_err();
        assert!(err.contains("instructions retired") && !err.contains("cycles"), "{err}");
        let err = TimeL::parse("").unwrap_err();
        assert!(err.contains("real/user/sys") && err.contains("peak memory footprint"), "{err}");
    }

    /// `perf stat -x , -e instructions:u,cycles:u -o p -- /usr/bin/time -o t
    /// -f LINUX_TIME_FORMAT sh -c "exit 3"` on WSL2 Ubuntu 20.04 (GNU time 1.7).
    const LINUX_TIME: &str = "Command exited with non-zero status 3
0.00 real 0.00 user 0.00 sys
1532 maximum resident set size (KiB)
";
    const LINUX_PERF: &str = "# started on Wed Oct 21 23:53:29 2026

600474,,instructions:u,975300,100.00,0.61,insn per cycle
988818,,cycles:u,975300,100.00,,
";

    #[test]
    fn parses_the_linux_files() {
        let t = TimeL::parse_linux(LINUX_TIME, LINUX_PERF).unwrap();
        assert_eq!(
            t,
            TimeL {
                real_s: 0.0,
                user_s: 0.0,
                sys_s: 0.0,
                max_rss_bytes: 1532 * 1024,
                instructions: 600_474,
                cycles: 988_818,
                peak_footprint_bytes: 1532 * 1024,
            }
        );
    }

    #[test]
    fn a_missing_or_uncounted_linux_figure_is_an_error_naming_it() {
        let uncounted = LINUX_PERF.replace("600474,", "<not counted>,");
        let err = TimeL::parse_linux(LINUX_TIME, &uncounted).unwrap_err();
        assert!(err.contains("instructions:u") && !err.contains("cycles:u"), "{err}");
        let err = TimeL::parse_linux("", "").unwrap_err();
        assert!(err.contains("real/user/sys") && err.contains("maximum resident") && err.contains("cycles:u"), "{err}");
    }

    /// The host's meter runs a process, passes its exit code through and
    /// leaves figures `Meter::read` takes. Skipped on a Linux host without perf.
    #[test]
    fn the_host_meter_measures_a_process() {
        if cfg!(target_os = "linux") && Command::new("perf").arg("--version").output().is_err() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("scale_meter_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let time_file = dir.join("t.time");
        let args: Vec<OsString> = ["-c", "exit 3"].iter().map(OsString::from).collect();
        let status = Meter::command(&time_file, Path::new("/bin/sh"), &args).output().unwrap().status;
        let figures = Meter::read(&time_file);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(status.code(), Some(3));
        let t = figures.unwrap();
        assert!(t.instructions > 0 && t.cycles > 0 && t.max_rss_bytes > 0, "{t:?}");
    }

    #[test]
    fn the_perf_file_sits_next_to_the_time_file() {
        assert_eq!(perf_file(Path::new("/r/time/0001_R2_baseline.time")), Path::new("/r/time/0001_R2_baseline.time.perf"));
    }

    #[test]
    fn metric_names_round_trip() {
        for m in Metric::ALL {
            assert_eq!(Metric::parse(m.name()), Some(m));
        }
    }
}
