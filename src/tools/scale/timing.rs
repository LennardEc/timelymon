//! `/usr/bin/time -l -o <file>` output (macOS): the first line holds
//! `<real> real <user> user <sys> sys`, every further line `<value>  <key>`.
//! `TimeL` keeps the keys a scalability comparison reads; `Metric` names them.

use std::path::Path;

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

    #[test]
    fn metric_names_round_trip() {
        for m in Metric::ALL {
            assert_eq!(Metric::parse(m.name()), Some(m));
        }
    }
}
