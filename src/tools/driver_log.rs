//! The OnlineExperimentDriver's log of a replay, as run_online.py keeps it
//! (`<formula>.log.zst`, the driver's echo of each input line removed), and
//! plain monitor output.
//!
//! In an open-loop log every line the monitor printed is `[Out] <ns> <line>`,
//! `<ns>` wall nanoseconds since the run's start, and `[Sent] <n> <ns>` marks
//! when input line `n` (1-based) was written: every 100,000th line and the
//! last. A lockstep log has the monitor's lines without a prefix, after an
//! `[Output ]` line and before the round's `[Processed] n`. Every line of the
//! driver's own starts with `[`; no monitor line does.

use std::borrow::Cow;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};

/// One line of a driver log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverLine<'a> {
    /// A line the monitor printed, at `at_ns`.
    Out { at_ns: u64, text: &'a [u8] },
    /// Input line `line` was written at `at_ns`.
    Sent { line: usize, at_ns: u64 },
    /// A line of the driver's own: protocol, lockstep round marks, the footer.
    Driver,
    /// A monitor line without the driver's prefix (lockstep logs, plain output).
    Monitor(&'a [u8]),
}

impl<'a> DriverLine<'a> {
    /// A bracketed line that is not a well-formed `[Out]` or `[Sent]` line is
    /// the driver's own.
    pub fn classify(line: &'a [u8]) -> DriverLine<'a> {
        if let Some(rest) = line.strip_prefix(b"[Out] ") {
            if let Some((at_ns, text)) = number_then_rest(rest) {
                return DriverLine::Out { at_ns, text };
            }
        } else if let Some(rest) = line.strip_prefix(b"[Sent] ") {
            if let Some((line, rest)) = number_then_rest(rest) {
                if let Some(at_ns) = parse_number(rest) {
                    return DriverLine::Sent { line: line as usize, at_ns };
                }
            }
        }
        if line.starts_with(b"[") {
            DriverLine::Driver
        } else {
            DriverLine::Monitor(line)
        }
    }

    /// What the monitor printed on this line, with or without the driver's
    /// prefix; `None` for the driver's own lines.
    pub fn monitor_text(self) -> Option<&'a [u8]> {
        match self {
            DriverLine::Out { text, .. } | DriverLine::Monitor(text) => Some(text),
            DriverLine::Sent { .. } | DriverLine::Driver => None,
        }
    }
}

/// `<digits> <rest>`.
fn number_then_rest(s: &[u8]) -> Option<(u64, &[u8])> {
    let space = s.iter().position(|&b| b == b' ')?;
    Some((parse_number(&s[..space])?, &s[space + 1..]))
}

/// A non-empty run of ASCII digits that fits a u64.
pub fn parse_number(s: &[u8]) -> Option<u64> {
    if s.is_empty() || !s.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(s).ok()?.parse().ok()
}

/// The text of a line; invalid UTF-8 is replaced, as a monitor's output may
/// carry input bytes.
pub fn text(line: &[u8]) -> Cow<'_, str> {
    String::from_utf8_lossy(line)
}

/// The lines of a log file, read through `zstd -dcf` when its name ends in
/// `.zst` (`-f`, or zstd skips a symbolic link).
pub struct LogLines {
    reader: Box<dyn BufRead>,
    zstd: Option<Child>,
    name: String,
}

impl LogLines {
    pub fn open(path: &Path) -> Result<LogLines, String> {
        let name = path.display().to_string();
        let compressed = path.extension().is_some_and(|e| e == "zst");
        if !compressed {
            let f = File::open(path).map_err(|e| format!("cannot open {name}: {e}"))?;
            return Ok(LogLines { reader: Box::new(BufReader::with_capacity(1 << 20, f)), zstd: None, name });
        }
        let mut child = Command::new("zstd")
            .args(["-dcf", "--"])
            .arg(path)
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("cannot start zstd for {name}: {e}"))?;
        let out = child.stdout.take().expect("zstd's stdout is piped");
        Ok(LogLines { reader: Box::new(BufReader::with_capacity(1 << 20, out)), zstd: Some(child), name })
    }

    /// A log held in memory (tests, small inputs).
    pub fn from_reader<R: Read + 'static>(name: &str, r: R) -> LogLines {
        LogLines { reader: Box::new(BufReader::new(r)), zstd: None, name: name.to_string() }
    }

    /// Calls `f` with every line, without its line end, in order; stops at the
    /// first error of `f`, of the read or of zstd.
    pub fn for_each(mut self, mut f: impl FnMut(&[u8]) -> Result<(), String>) -> Result<(), String> {
        let mut buf = Vec::with_capacity(1 << 12);
        let mut line_no = 0u64;
        let result = loop {
            buf.clear();
            match self.reader.read_until(b'\n', &mut buf) {
                Ok(0) => break Ok(()),
                Ok(_) => {}
                Err(e) => break Err(format!("{}: read error after line {line_no}: {e}", self.name)),
            }
            line_no += 1;
            let line = buf.strip_suffix(b"\n").unwrap_or(&buf);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if let Err(e) = f(line) {
                break Err(format!("{} line {line_no}: {e}", self.name));
            }
        };
        if let Some(mut child) = self.zstd.take() {
            // A stop on an error leaves zstd writing into a closed pipe.
            drop(self.reader);
            if result.is_err() {
                let _ = child.kill();
            }
            let status = child.wait().map_err(|e| format!("{}: zstd: {e}", self.name))?;
            if result.is_ok() && !status.success() {
                return Err(format!("{}: zstd failed ({status})", self.name));
            }
        }
        result
    }
}

/// A log in memory, for the tests of the log readers.
#[cfg(test)]
pub(crate) fn lines_of(text: &str) -> LogLines {
    LogLines::from_reader("<memory>", std::io::Cursor::new(text.as_bytes().to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_and_sent_lines_carry_their_wall_times() {
        assert_eq!(
            DriverLine::classify(b"[Out] 70622667 #progress 1000"),
            DriverLine::Out { at_ns: 70622667, text: b"#progress 1000" }
        );
        assert_eq!(
            DriverLine::classify(b"[Out] 5 ('a b',1): Time point(s) 3-4"),
            DriverLine::Out { at_ns: 5, text: b"('a b',1): Time point(s) 3-4" }
        );
        assert_eq!(
            DriverLine::classify(b"[Sent] 100000 399995345417"),
            DriverLine::Sent { line: 100000, at_ns: 399995345417 }
        );
    }

    #[test]
    fn driver_lines_and_bare_monitor_lines_are_told_apart() {
        for line in [
            &b"[Driver Protocol] 2"[..],
            b"[Total Count] 604800",
            b"[Processed] 7",
            b"[Wall Clock] 2416.866760 s",
            b"[Out] x #progress 1",
            b"[Sent] 1",
            b"[Sent] 1 2 3",
        ] {
            assert_eq!(DriverLine::classify(line), DriverLine::Driver, "{}", text(line));
            assert_eq!(DriverLine::classify(line).monitor_text(), None);
        }
        let bare = b"('a'): Time point(s) 1";
        assert_eq!(DriverLine::classify(bare), DriverLine::Monitor(bare));
        assert_eq!(DriverLine::classify(bare).monitor_text(), Some(&bare[..]));
        assert_eq!(DriverLine::classify(b"[Out] 9 SETTLED: Time point(s) 0").monitor_text(), Some(&b"SETTLED: Time point(s) 0"[..]));
    }

    #[test]
    fn lines_come_without_line_ends_and_errors_name_the_line() {
        let mut seen = Vec::new();
        lines_of("a\r\nb\n\nc").for_each(|l| {
            seen.push(text(l).into_owned());
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, ["a", "b", "", "c"]);
        let err = lines_of("a\nb\n").for_each(|l| if l == b"b" { Err("bad".into()) } else { Ok(()) });
        assert_eq!(err, Err("<memory> line 2: bad".to_string()));
    }

    #[test]
    fn zst_logs_are_read_through_zstd_also_behind_a_link() {
        if Command::new("zstd").arg("--version").output().is_err() {
            return;
        }
        let dir = std::env::temp_dir().join(format!("timelymon_driver_log_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let plain = dir.join("run.log");
        std::fs::write(&plain, "[Out] 1 #progress 1\n[Sent] 1 0\n").unwrap();
        assert!(Command::new("zstd").args(["-q", "-f"]).arg(&plain).status().unwrap().success());
        let link = dir.join("link.log.zst");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(dir.join("run.log.zst"), &link).unwrap();
        for path in [&plain, &dir.join("run.log.zst"), &link] {
            let mut seen = Vec::new();
            LogLines::open(path).unwrap().for_each(|l| {
                seen.push(text(l).into_owned());
                Ok(())
            })
            .unwrap();
            assert_eq!(seen, ["[Out] 1 #progress 1", "[Sent] 1 0"], "{}", path.display());
        }
        assert!(LogLines::open(&dir.join("missing.log.zst")).unwrap().for_each(|_| Ok(())).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn numbers_are_plain_digits() {
        assert_eq!(parse_number(b"0"), Some(0));
        assert_eq!(parse_number(b"18446744073709551615"), Some(u64::MAX));
        for bad in [&b""[..], b"-1", b"+1", b"1 ", b"18446744073709551616", b"1e3"] {
            assert_eq!(parse_number(bad), None, "{}", text(bad));
        }
    }
}
