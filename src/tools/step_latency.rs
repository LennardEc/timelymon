//! Step latency of an open-loop replay (the OnlineExperimentDriver's
//! `--open-loop`, as run_online.py runs it): per step, how long the monitor
//! took from the moment the step could start to its answer, in wall seconds,
//! never scaled by the replay speed. The p50 / p99 / p99.9 columns of the
//! TACAS paper's Wikimedia table, in ms.
//!
//! - A step is the input one answer finishes: TimelyMon's lines between two
//!   `#progress N` answers (N = the input lines finished so far), MonPoly's one
//!   block per `Current timepoint: k` answer (block k is input line k + 1).
//! - latency = answer - start, start = max(previous answer, slot of the step's
//!   first line), slot of line n = offset + (due_n - due_1) / speed, with the
//!   dues from the run's `.rx` file.
//! - The offset pins the run's clock to its schedule: it is the smallest bound
//!   from the driver's `[Sent] n ns` marks (a line is written at its slot or
//!   later) and from the answers (nothing is answered before it is due).
//! - The first step (start-up) is left out.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use crate::tools::claims::json_str;
use crate::tools::driver_log::{parse_number, DriverLine, LogLines};

/// The due time of every input line of a replay: the `.rx` file, 13 digits of
/// ms and a newline per line (run_online.py's `Arrivals`).
pub struct Dues {
    ms: Vec<u64>,
}

/// Bytes per `.rx` line.
const RX_WIDTH: usize = 14;

impl Dues {
    pub fn read(path: &Path) -> Result<Dues, String> {
        let f = File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
        Dues::from_reader(f).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn from_reader<R: Read>(mut r: R) -> Result<Dues, String> {
        let mut ms = Vec::new();
        let mut buf = vec![0u8; RX_WIDTH << 16];
        let mut filled = 0;
        loop {
            let n = r.read(&mut buf[filled..]).map_err(|e| format!("read error: {e}"))?;
            if n == 0 {
                break;
            }
            filled += n;
            let whole = filled / RX_WIDTH * RX_WIDTH;
            for line in buf[..whole].chunks_exact(RX_WIDTH) {
                match (line[RX_WIDTH - 1] == b'\n').then(|| parse_number(&line[..RX_WIDTH - 1])).flatten() {
                    Some(due) => ms.push(due),
                    None => return Err(format!("line {}: not 13 digits and a newline", ms.len() + 1)),
                }
            }
            buf.copy_within(whole..filled, 0);
            filled -= whole;
        }
        if filled != 0 {
            return Err(format!("line {}: cut short (not 13 digits and a newline)", ms.len() + 1));
        }
        if ms.is_empty() {
            return Err("no lines".into());
        }
        Ok(Dues { ms })
    }

    pub fn lines(&self) -> usize {
        self.ms.len()
    }

    /// Wall seconds from the first line's slot to the slot of line `line`
    /// (1-based) at `speed`.
    fn since_first_s(&self, line: usize, speed: f64) -> f64 {
        (self.ms[line - 1] as f64 - self.ms[0] as f64) / 1000.0 / speed
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Monitor {
    TimelyMon,
    MonPoly,
}

impl Monitor {
    pub fn name(self) -> &'static str {
        match self {
            Monitor::TimelyMon => "TimelyMon",
            Monitor::MonPoly => "MonPoly",
        }
    }

    /// The input lines an answer says are finished: `#progress N` finishes
    /// lines 1..=N, `Current timepoint: k` block k, input line k + 1.
    fn answer(text: &[u8]) -> Option<(Monitor, usize)> {
        if let Some(n) = text.strip_prefix(b"#progress ") {
            return parse_number(n).map(|n| (Monitor::TimelyMon, n as usize));
        }
        let k = text.strip_prefix(b"Current timepoint: ")?;
        parse_number(k).map(|k| (Monitor::MonPoly, (k as usize).saturating_add(1)))
    }
}

/// The monitor finished the input lines 1..=`upto` at `at_ns`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answer {
    pub at_ns: u64,
    pub upto: usize,
}

/// The answers and send marks of a driver log.
#[derive(Debug, Default)]
pub struct Replay {
    pub monitor: Option<Monitor>,
    pub answers: Vec<Answer>,
    /// `(line, at_ns)` of each `[Sent]` mark.
    pub sent: Vec<(usize, u64)>,
}

impl Replay {
    /// Every answer must finish at least one input line and further input
    /// than the one before it, no earlier than it, and all answers must be of
    /// one monitor.
    pub fn read(lines: LogLines) -> Result<Replay, String> {
        let mut replay = Replay::default();
        lines.for_each(|line| replay.add(line))?;
        Ok(replay)
    }

    fn add(&mut self, line: &[u8]) -> Result<(), String> {
        match DriverLine::classify(line) {
            DriverLine::Sent { line, at_ns } => self.sent.push((line, at_ns)),
            DriverLine::Out { at_ns, text } => {
                let Some((monitor, upto)) = Monitor::answer(text) else {
                    return Ok(());
                };
                if upto == 0 {
                    return Err("an answer finishes no input line (`#progress 0`)".into());
                }
                if *self.monitor.get_or_insert(monitor) != monitor {
                    return Err(format!("a {} answer in a log of {} answers", monitor.name(), self.monitor.unwrap().name()));
                }
                if let Some(last) = self.answers.last() {
                    if upto <= last.upto {
                        return Err(format!(
                            "an answer finishes input line {upto}, but line {} was finished already: a step without input",
                            last.upto
                        ));
                    }
                    if at_ns < last.at_ns {
                        return Err(format!("an answer at {at_ns} ns follows one at {} ns", last.at_ns));
                    }
                }
                self.answers.push(Answer { at_ns, upto });
            }
            DriverLine::Driver | DriverLine::Monitor(_) => {}
        }
        Ok(())
    }
}

/// The step latencies of one replay.
#[derive(Debug)]
pub struct StepLatency {
    pub monitor: Monitor,
    /// Input lines of the replay (the `.rx` file).
    pub lines: usize,
    pub answers: usize,
    /// The last input line answered.
    pub answered_upto: usize,
    /// The run's clock offset: the slot of the first input line, in wall s
    /// after the run's start.
    pub offset_s: f64,
    /// Every step's latency in wall s, sorted; the first step is left out.
    pub sorted_s: Vec<f64>,
}

impl StepLatency {
    pub fn of(replay: &Replay, dues: &Dues, speed: f64) -> Result<StepLatency, String> {
        if !(speed.is_finite() && speed > 0.0) {
            return Err(format!("the speed must be a positive number, not {speed}"));
        }
        let (Some(monitor), Some(last)) = (replay.monitor, replay.answers.last()) else {
            return Err("no `#progress N` or `Current timepoint: k` answer in the log".into());
        };
        let lines = dues.lines();
        let beyond = |line: usize| format!("the log names input line {line}, but the .rx file has {lines} lines: another run's .rx?");
        if last.upto > lines {
            return Err(beyond(last.upto));
        }
        if let Some(&(line, _)) = replay.sent.iter().find(|(line, _)| *line == 0 || *line > lines) {
            return Err(beyond(line));
        }
        let secs = |ns: u64| ns as f64 / 1e9;
        let sent_bounds = replay.sent.iter().map(|&(line, at_ns)| secs(at_ns) - dues.since_first_s(line, speed));
        let answer_bounds = replay.answers.iter().map(|a| secs(a.at_ns) - dues.since_first_s(a.upto, speed));
        let offset_s = sent_bounds.chain(answer_bounds).fold(f64::INFINITY, f64::min);
        let mut sorted_s: Vec<f64> = replay
            .answers
            .windows(2)
            .map(|pair| {
                let slot = offset_s + dues.since_first_s(pair[0].upto + 1, speed);
                secs(pair[1].at_ns) - secs(pair[0].at_ns).max(slot)
            })
            .collect();
        sorted_s.sort_by(f64::total_cmp);
        Ok(StepLatency {
            monitor,
            lines,
            answers: replay.answers.len(),
            answered_upto: last.upto,
            offset_s,
            sorted_s,
        })
    }

    pub fn steps(&self) -> usize {
        self.sorted_s.len()
    }

    /// The p-th percentile (0 <= p <= 100) in ms, interpolated linearly
    /// between the two closest ranks (numpy's default); `None` without steps.
    pub fn percentile_ms(&self, p: f64) -> Option<f64> {
        let n = self.sorted_s.len();
        let last = n.checked_sub(1)?;
        let h = last as f64 * p / 100.0;
        let lo = (h.floor() as usize).min(last);
        let hi = (lo + 1).min(last);
        let x = &self.sorted_s;
        Some((x[lo] + (h - lo as f64) * (x[hi] - x[lo])) * 1000.0)
    }

    pub fn max_ms(&self) -> Option<f64> {
        self.sorted_s.last().map(|s| s * 1000.0)
    }

    /// The four figures the tables report: p50, p99, p99.9 and max, in ms.
    pub fn figures_ms(&self) -> [Option<f64>; 4] {
        [self.percentile_ms(50.0), self.percentile_ms(99.0), self.percentile_ms(99.9), self.max_ms()]
    }

    /// One JSON object; `name`, `log` and `rx` say which run it is.
    pub fn json(&self, name: &str, log: &str, rx: &str, speed: f64) -> String {
        let ms = |v: Option<f64>| v.map_or("null".to_string(), |v| format!("{v:.6}"));
        let [p50, p99, p999, max] = self.figures_ms();
        format!(
            "{{\"name\": {}, \"log\": {}, \"rx\": {}, \"speed\": {speed}, \"monitor\": {}, \"lines\": {}, \
             \"answers\": {}, \"answered_upto\": {}, \"steps\": {}, \"offset_s\": {:.9}, \
             \"step_latency_ms\": {{\"p50\": {}, \"p99\": {}, \"p99.9\": {}, \"max\": {}}}}}",
            json_str(name),
            json_str(log),
            json_str(rx),
            json_str(self.monitor.name()),
            self.lines,
            self.answers,
            self.answered_upto,
            self.steps(),
            self.offset_s,
            ms(p50),
            ms(p99),
            ms(p999),
            ms(max)
        )
    }

    /// One row under [`TSV_HEADER`].
    pub fn tsv_row(&self, name: &str) -> String {
        let ms = |v: Option<f64>| v.map_or("-".to_string(), |v| format!("{v:.3}"));
        let [p50, p99, p999, max] = self.figures_ms();
        format!(
            "{name}\t{}\t{}\t{}\t{}\t{}\t{}",
            self.monitor.name(),
            self.steps(),
            ms(p50),
            ms(p99),
            ms(p999),
            ms(max)
        )
    }
}

pub const TSV_HEADER: &str = "name\tmonitor\tsteps\tp50_ms\tp99_ms\tp99.9_ms\tmax_ms";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::driver_log::lines_of;

    /// `.rx` text of the given dues.
    fn rx(dues: &[u64]) -> Dues {
        let text: String = dues.iter().map(|d| format!("{d:013}\n")).collect();
        Dues::from_reader(text.as_bytes()).unwrap()
    }

    fn replay(log: &str) -> Replay {
        Replay::read(lines_of(log)).unwrap()
    }

    fn latencies_ms(log: &str, dues: &[u64], speed: f64) -> Vec<f64> {
        let s = StepLatency::of(&replay(log), &rx(dues), speed).unwrap();
        s.sorted_s.iter().map(|x| (x * 1e6).round() / 1e3).collect()
    }

    #[test]
    fn rx_lines_are_13_digits_and_a_newline() {
        let d = rx(&[1789247517830, 1789247517831]);
        assert_eq!((d.lines(), d.since_first_s(2, 1.0)), (2, 0.001));
        for bad in ["", "1789247517830", "178924751783\n", "17892475178301\n", "178924751783x\n", "1789247517830\r"] {
            assert!(Dues::from_reader(bad.as_bytes()).is_err(), "{bad:?}");
        }
        let err = Dues::from_reader("1789247517830\n178924751783x\n".as_bytes()).err().unwrap();
        assert!(err.starts_with("line 2:"), "{err}");
    }

    /// Lines due at 0, 1000, 2000 and 3000 ms, at speed 1; the driver wrote line
    /// 1 at 10 ms after the start, so the offset is 0.010 s. The answer to
    /// lines 1-2 is the start-up step, left out.
    #[test]
    fn a_step_starts_at_its_first_line_slot_or_at_the_previous_answer() {
        let log = "[Driver Protocol] 2\n[Open Loop] 1\n[Sent] 1 10000000\n\
                   [Out] 1500000000 #progress 2\n\
                   [Out] 1600000000 ('a'): Time point(s) 3\n\
                   [Out] 2030000000 #progress 3\n\
                   [Out] 3500000000 #progress 4\n\
                   [Sent] 4 3010000000\n[Total Count] 4\n";
        // Offset 0.010 s: line 3's slot is 2.010 s, after the answer to lines
        // 1-2 (1.5 s), so its step starts at 2.010 s and takes 20 ms. Line 4's
        // slot is 3.010 s, so its step takes 490 ms.
        assert_eq!(latencies_ms(log, &[0, 1000, 2000, 3000], 1.0), vec![20.0, 490.0]);
    }

    /// The same dues, but one answer finishes lines 3 and 4 at once.
    #[test]
    fn a_step_of_several_lines_starts_at_its_first_line_slot() {
        let log = "[Sent] 1 10000000\n[Out] 1500000000 #progress 2\n[Out] 3500000000 #progress 4\n";
        // Offset 0.010 s: the step starts at line 3's slot, 2.010 s, and takes
        // 1.490 s (from line 4's slot, 3.010 s, it would take 0.490 s).
        assert_eq!(latencies_ms(log, &[0, 1000, 2000, 3000], 1.0), vec![1490.0]);
    }

    #[test]
    fn a_step_that_waits_for_the_previous_answer_starts_there() {
        // Line 2 is due at 0.1 s, but the answer to line 1 comes at 0.5 s.
        let log = "[Sent] 1 0\n[Out] 500000000 #progress 1\n[Out] 520000000 #progress 2\n";
        assert_eq!(latencies_ms(log, &[0, 100], 1.0), vec![20.0]);
    }

    #[test]
    fn the_offset_is_the_smallest_bound_of_send_marks_and_answers() {
        // The only send mark says line 1 went out at 50 ms, but line 2 (due
        // 100 ms later at speed 1) was answered at 120 ms: the clock is at most
        // 20 ms behind, not 50.
        let log = "[Sent] 1 50000000\n[Out] 60000000 #progress 1\n[Out] 120000000 #progress 2\n";
        let s = StepLatency::of(&replay(log), &rx(&[0, 100]), 1.0).unwrap();
        assert!((s.offset_s - 0.02).abs() < 1e-12, "{}", s.offset_s);
        // Line 2's slot is 0.120 s, the answer comes at 0.120 s.
        assert_eq!(latencies_ms(log, &[0, 100], 1.0), vec![0.0]);
        // An answer bounds the clock by the last line it finishes: the answer
        // at 3.020 s finishes line 4, due 3 s after line 1, so the clock is at
        // most 20 ms behind, not 50 (bounded by line 3, it would allow 1.020 s).
        let log = "[Sent] 1 50000000\n[Out] 1500000000 #progress 2\n[Out] 3020000000 #progress 4\n";
        let dues = [0, 1000, 2000, 3000];
        let s = StepLatency::of(&replay(log), &rx(&dues), 1.0).unwrap();
        assert!((s.offset_s - 0.02).abs() < 1e-9, "{}", s.offset_s);
        // Line 3's slot is 2.020 s, so the step takes 1 s.
        assert_eq!(latencies_ms(log, &dues, 1.0), vec![1000.0]);
    }

    #[test]
    fn the_speed_divides_the_due_gaps_but_not_the_latency() {
        // Lines 2500 ms apart at speed 250 are 10 ms apart in wall time.
        let log = "[Sent] 1 0\n[Out] 1000000 #progress 1\n[Out] 13000000 #progress 2\n[Out] 30000000 #progress 3\n";
        assert_eq!(latencies_ms(log, &[0, 2500, 5000], 250.0), vec![3.0, 10.0]);
    }

    #[test]
    fn monpoly_answers_one_block_each() {
        let log = "[Out] 1000000 At time point 0:\n[Out] 1100000 @10 (time point 0): ()\n\
                   [Out] 1200000 Current timepoint: 0\n[Sent] 1 0\n\
                   [Out] 1003000000 At time point 1:\n[Out] 1004000000 Current timepoint: 1\n\
                   [Out] 2001000000 Current timepoint: 2\n[Sent] 3 2000000000\n";
        let s = StepLatency::of(&replay(log), &rx(&[0, 1000, 2000]), 1.0).unwrap();
        assert_eq!((s.monitor, s.answers, s.answered_upto, s.steps()), (Monitor::MonPoly, 3, 3, 2));
        let ms: Vec<f64> = s.sorted_s.iter().map(|x| (x * 1e6).round() / 1e3).collect();
        assert_eq!(ms, vec![1.0, 4.0]);
    }

    #[test]
    fn percentiles_interpolate_between_ranks() {
        let s = StepLatency {
            monitor: Monitor::TimelyMon,
            lines: 0,
            answers: 0,
            answered_upto: 0,
            offset_s: 0.0,
            sorted_s: vec![0.001, 0.002, 0.003, 0.004, 0.010],
        };
        let close = |a: Option<f64>, b: f64| (a.unwrap() - b).abs() < 1e-9;
        assert!(close(s.percentile_ms(50.0), 3.0));
        assert!(close(s.percentile_ms(99.0), 4.0 + 0.96 * 6.0));
        assert!(close(s.percentile_ms(100.0), 10.0) && close(s.percentile_ms(0.0), 1.0));
        assert!(close(s.max_ms(), 10.0));
        assert_eq!(s.tsv_row("R1"), "R1\tTimelyMon\t5\t3.000\t9.760\t9.976\t10.000");
        let empty = StepLatency { sorted_s: vec![], ..s };
        assert_eq!(empty.figures_ms(), [None; 4]);
        assert_eq!(empty.tsv_row("R1"), "R1\tTimelyMon\t0\t-\t-\t-\t-");
    }

    #[test]
    fn logs_that_break_the_protocol_are_refused() {
        let mixed = "[Out] 1 #progress 1\n[Out] 2 Current timepoint: 1\n";
        let still = "[Out] 1 #progress 2\n[Out] 2 #progress 2\n";
        let back = "[Out] 5 #progress 1\n[Out] 4 #progress 2\n";
        let nothing = "[Out] 1 #progress 0\n";
        for log in [mixed, still, back, nothing] {
            assert!(Replay::read(lines_of(log)).is_err(), "{log}");
        }
        let dues = rx(&[0, 1]);
        let none = replay("[Sent] 1 0\n");
        assert!(StepLatency::of(&none, &dues, 1.0).is_err());
        let beyond = replay("[Out] 1 #progress 3\n");
        assert!(StepLatency::of(&beyond, &dues, 1.0).unwrap_err().contains("another run's .rx"));
        let last_block = replay(&format!("[Out] 1 Current timepoint: {}\n", u64::MAX));
        assert!(StepLatency::of(&last_block, &dues, 1.0).unwrap_err().contains("another run's .rx"));
        let sent_beyond = replay("[Sent] 9 0\n[Out] 1 #progress 1\n");
        assert!(StepLatency::of(&sent_beyond, &dues, 1.0).is_err());
        let fine = replay("[Out] 1 #progress 1\n");
        assert!(StepLatency::of(&fine, &dues, 0.0).is_err());
        assert_eq!(StepLatency::of(&fine, &dues, 1.0).unwrap().steps(), 0);
    }

    #[test]
    fn json_names_the_run_and_its_figures() {
        let log = "[Sent] 1 0\n[Out] 1000000 #progress 1\n[Out] 3000000 #progress 2\n";
        let s = StepLatency::of(&replay(log), &rx(&[0, 1]), 1.0).unwrap();
        let json = s.json("R1", "a.log.zst", "a.rx", 250.0);
        assert!(json.starts_with("{\"name\": \"R1\", \"log\": \"a.log.zst\", \"rx\": \"a.rx\", \"speed\": 250, \"monitor\": \"TimelyMon\""), "{json}");
        assert!(json.contains("\"steps\": 1,") && json.contains("\"p50\": 2.000000"), "{json}");
    }
}
