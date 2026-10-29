//! The VeriMon oracle (moved from `src/bin/verify.rs`). VeriMon needs a
//! timestamp on every time point, and the timestamp contract gives every time
//! point of a trace one, so VeriMon runs once, on the trace's own timestamps
//! (under `--tp-eq-ts` on every time point's number, see [`LogTimestamps`]),
//! cached on disk by (MonPoly formula, signature, trace). verify refuses a
//! trace outside the contract before it prepares an oracle. The MonPoly logs
//! are written from the [`Trace`].

use std::collections::BTreeMap;
use std::fs;
use std::hash::Hasher;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use super::process::run_with_deadline;
use super::trace::{Trace, TraceFormat};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::parser::csv_parser::parse_verimon_results;
use crate::parser::formula_syntax_tree::{Arg, Constant, Formula};
use crate::tools::shared_functions::write_data_file;
use crate::tools::stable_hash::Fnv1a;
use crate::tools::verdicts::{Normalize, VerdictMultiset};

/// Which trace tp the MonPoly log's first line is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleTpBase {
    /// Line k is tp k (MonPoly numbers time points by line).
    Zero,
    /// Line 0 is the trace's smallest tp; the oracle's tps are shifted back.
    /// For traces numbered by unix second.
    Min,
}

impl OracleTpBase {
    pub fn name(self) -> &'static str {
        match self {
            OracleTpBase::Zero => "zero",
            OracleTpBase::Min => "min",
        }
    }

    pub fn parse(s: &str) -> Option<OracleTpBase> {
        [OracleTpBase::Zero, OracleTpBase::Min].into_iter().find(|b| b.name() == s.trim())
    }

    /// The trace tp of MonPoly line 0.
    pub fn origin(self, trace: &Trace) -> usize {
        match self {
            OracleTpBase::Zero => 0,
            OracleTpBase::Min => trace.min_tp().unwrap_or(0),
        }
    }
}

/// Which oracles a subject allows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleChoice {
    /// VeriMon when the trace is small enough and the binary exists, and the
    /// invariance oracle.
    Auto,
    /// Only permutation invariance (VeriMon is too slow on the trace).
    InvarianceOnly,
}

/// The oracles the command line asks for (`--oracle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OracleMode {
    /// Invariance always; VeriMon when the subject allows it, the trace has at
    /// most `--oracle-max-facts` facts and the binary exists.
    Auto,
    /// VeriMon only (verify's historical oracle).
    VeriMon,
    Invariance,
    /// Both; VeriMon is required.
    Both,
    /// Neither: only the run's own checks (exit, settled, guard).
    None,
}

/// The oracles one subject runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OracleUse {
    pub verimon: bool,
    pub invariance: bool,
}

impl OracleMode {
    pub fn name(self) -> &'static str {
        match self {
            OracleMode::Auto => "auto",
            OracleMode::VeriMon => "verimon",
            OracleMode::Invariance => "invariance",
            OracleMode::Both => "both",
            OracleMode::None => "none",
        }
    }

    pub fn parse(s: &str) -> Option<OracleMode> {
        [OracleMode::Auto, OracleMode::VeriMon, OracleMode::Invariance, OracleMode::Both, OracleMode::None]
            .into_iter()
            .find(|m| m.name() == s.trim())
    }

    /// The oracles for a subject with `facts` facts; `available`: the VeriMon
    /// binary exists or a pre-computed oracle file is given. An explicit
    /// VeriMon request without it is an error; `auto` falls back to invariance.
    pub fn resolve(self, choice: OracleChoice, facts: usize, max_facts: usize, available: bool) -> Result<OracleUse, String> {
        let required = |what: &str| -> Result<(), String> {
            if available {
                Ok(())
            } else {
                Err(format!("--oracle {what} needs VeriMon, which is not available (pass --verimon or --oracle-file)"))
            }
        };
        Ok(match self {
            OracleMode::None => OracleUse { verimon: false, invariance: false },
            OracleMode::Invariance => OracleUse { verimon: false, invariance: true },
            OracleMode::VeriMon => {
                required("verimon")?;
                OracleUse { verimon: true, invariance: false }
            }
            OracleMode::Both => {
                required("both")?;
                OracleUse { verimon: true, invariance: true }
            }
            OracleMode::Auto => OracleUse {
                verimon: choice == OracleChoice::Auto && facts <= max_facts && available,
                invariance: true,
            },
        })
    }
}

/// Everything an oracle depends on, and where it is cached.
pub struct OracleSpec<'a> {
    pub monpoly_formula: &'a str,
    pub sig: &'a Path,
    pub trace: &'a Trace,
    /// A MonPoly-format twin of the log; converted from the trace when absent.
    pub verimon_log: Option<&'a Path>,
    pub verimon: &'a Path,
    pub report_dir: &'a Path,
    /// Regenerate even if cached.
    pub regenerate: bool,
    pub timeout: Option<Duration>,
    pub base: OracleTpBase,
}

/// FNV-1a over the identifying inputs; stable across runs, no extra deps.
/// The log CONTENT is part of the key: hashing paths alone silently reused a
/// stale oracle whenever a trace file was regenerated in place (observed
/// 2026-07-16 while minimizing soak failures: a rewritten log diffed against
/// the previous content's verdicts). A prefix, the prefixed format and the
/// `min` base are appended only when used, so the keys of existing caches
/// stay valid; a prefix hashes only the lines it reads.
pub fn cache_key(spec: &OracleSpec) -> u64 {
    let mut h = Fnv1a::default();
    let src = spec.trace.source();
    let eat_file = |h: &mut Fnv1a, path: &Path, lines: Option<usize>| {
        let Ok(f) = fs::File::open(path) else { return };
        let mut r = BufReader::new(f);
        match lines {
            None => {
                let mut buf = [0u8; 1 << 16];
                while let Ok(n) = r.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    h.write(&buf[..n]);
                }
            }
            Some(n) => {
                let mut line = Vec::new();
                for _ in 0..n {
                    line.clear();
                    match r.read_until(b'\n', &mut line) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => h.write(&line),
                    }
                }
            }
        }
    };
    h.write(spec.monpoly_formula.as_bytes());
    h.write(spec.sig.to_string_lossy().as_bytes());
    h.write(src.path.to_string_lossy().as_bytes());
    eat_file(&mut h, &src.path, src.prefix_lines);
    let verimon_path = spec.verimon_log.map(|p| p.to_string_lossy().to_string()).unwrap_or_default();
    h.write(verimon_path.as_bytes());
    if let Some(p) = spec.verimon_log {
        eat_file(&mut h, p, None);
    }
    if let Some(n) = src.prefix_lines {
        h.write(format!("prefix={n}").as_bytes());
    }
    if src.format != TraceFormat::Csv {
        h.write(format!("format={}", src.format.name()).as_bytes());
    }
    if spec.base != OracleTpBase::Zero {
        h.write(format!("base={}", spec.base.name()).as_bytes());
    }
    h.finish()
}

/// Render a data fact for a MonPoly log. Data facts only carry constants.
pub fn monpoly_tuple(fact: &Formula) -> Result<(String, String), String> {
    fn cst(c: &Constant) -> String {
        match c {
            Constant::Int(i) => i.to_string(),
            Constant::Str(s) => format!("\"{}\"", s),
            Constant::Flt(d) => format!("{:?}", d),
        }
    }
    match fact {
        Formula::Fact(name, args) => {
            let rendered: Result<Vec<String>, String> = args
                .iter()
                .map(|a| match a {
                    Arg::Cst(c) => Ok(cst(c)),
                    Arg::Var(v) => Err(format!("data fact {name} carries variable {v}; cannot convert to a MonPoly log")),
                })
                .collect();
            Ok((name.clone(), format!("({})", rendered?.join(","))))
        }
        Formula::CstFact(name, args) => {
            let rendered: Vec<String> = args.iter().map(cst).collect();
            Ok((name.clone(), format!("({})", rendered.join(","))))
        }
        other => Err(format!("unexpected non-fact trace entry {other:?}")),
    }
}

/// The timestamps of the MonPoly log VeriMon reads: one line per time point,
/// from the log's origin to the trace's last time point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogTimestamps {
    origin: usize,
    timestamps: Vec<usize>,
}

impl LogTimestamps {
    /// The trace's own timestamps, from `base`'s origin. The timestamp
    /// contract gives every time point one; `Err` names the first that has
    /// none (a tp the trace skips, one only a claim names, one whose fact
    /// lines carry no `ts=`). verify refuses such a trace before it prepares
    /// an oracle ([`Trace::first_without_timestamp`]).
    pub fn of(trace: &Trace, base: OracleTpBase) -> Result<LogTimestamps, String> {
        let origin = base.origin(trace);
        let last = trace.max_tp().unwrap_or(origin).max(origin);
        let timestamps = (origin..=last)
            .map(|tp| trace.point_of_tp(tp).and_then(|p| trace.points()[p].ts).ok_or(tp))
            .collect::<Result<Vec<usize>, usize>>()
            .map_err(|tp| format!("tp {tp} has no timestamp in {}", trace.source().describe()))?;
        Ok(LogTimestamps { origin, timestamps })
    }

    /// The timestamps of a `--tp-eq-ts` run: every time point of the trace
    /// (`Trace::tp_eq_ts_domain`, from the first to the last time point the
    /// fact and timestamp lines name) has its number as timestamp, the empty
    /// ones included. Its origin is the trace's smallest tp there
    /// (`OracleTpBase::Min`): the trace starts at the lowest time point the
    /// input names, and nothing below it is a time point.
    pub fn identity(trace: &Trace) -> Result<LogTimestamps, String> {
        let (first, last) = trace.tp_eq_ts_domain()?;
        debug_assert_eq!(OracleTpBase::Min.origin(trace), first, "a claim names a time point below the facts");
        Ok(LogTimestamps { origin: first, timestamps: (first..=last).collect() })
    }

    /// The tp of the log's first line.
    pub fn origin(&self) -> usize {
        self.origin
    }

    /// The tp of the log's last line.
    pub fn last_tp(&self) -> usize {
        self.origin + self.timestamps.len() - 1
    }

    pub fn timestamp(&self, tp: usize) -> usize {
        self.timestamps[tp - self.origin]
    }

    /// The first and the last timestamp, the lowest and the highest:
    /// timestamps never decrease along tps.
    pub fn bounds(&self) -> (usize, usize) {
        (self.timestamps[0], self.timestamps[self.timestamps.len() - 1])
    }
}

/// Writes the trace in MonPoly log format so VeriMon can read it, with
/// `timestamps`: one `@ts` line per time point from their origin to the
/// largest tp (MonPoly numbers time points by line position, so the oracle's
/// tps line up with TimelyMon's), tuples grouped per predicate in
/// first-appearance order. A tp the trace skips (under `--tp-eq-ts`) is an
/// empty line. Returns the number of skipped tps.
pub fn write_monpoly_log(trace: &Trace, timestamps: &LogTimestamps, out: &Path) -> Result<usize, String> {
    if trace.points().is_empty() {
        return Err(format!("trace {} has no time points", trace.source().describe()));
    }
    let mut lines = String::new();
    let mut gaps = 0usize;
    for tp in timestamps.origin()..=timestamps.last_tp() {
        let ts = timestamps.timestamp(tp);
        let Some(p) = trace.point_of_tp(tp).map(|p| &trace.points()[p]) else {
            gaps += 1;
            lines.push_str(&format!("@{ts}\n"));
            continue;
        };
        let mut order: Vec<String> = Vec::new();
        let mut grouped: BTreeMap<String, String> = BTreeMap::new();
        for fact in &p.facts {
            let (name, tuple) = monpoly_tuple(fact)?;
            if !grouped.contains_key(&name) {
                order.push(name.clone());
            }
            grouped.entry(name).or_default().push_str(&tuple);
        }
        let body: Vec<String> = order.into_iter().map(|n| format!("{n}{}", grouped[&n])).collect();
        if body.is_empty() {
            lines.push_str(&format!("@{ts}\n"));
        } else {
            lines.push_str(&format!("@{ts} {}\n", body.join(" ")));
        }
    }
    fs::write(out, lines).map_err(|e| format!("cannot write converted log {}: {e}", out.display()))?;
    Ok(gaps)
}

/// VeriMon's output on `spec`'s trace with `timestamps`, cached on disk and
/// generated on a cache miss.
fn ensure_oracle(spec: &OracleSpec, timestamps: &LogTimestamps) -> Result<PathBuf, String> {
    let key = cache_key(spec);
    let cache = spec.report_dir.join(format!("oracle_{key:016x}.txt"));
    if cache.exists() && !spec.regenerate {
        println!("oracle: cached {}", cache.display());
        return Ok(cache);
    }

    let vlog = match spec.verimon_log {
        Some(v) => {
            if !v.exists() {
                return Err(format!("--verimon-log file {} does not exist", v.display()));
            }
            v.to_path_buf()
        }
        None => {
            let converted = spec.report_dir.join(format!("converted_{key:016x}.mlog"));
            if !converted.exists() || spec.regenerate {
                println!("oracle: converting {} to MonPoly log format...", spec.trace.source().path.display());
                let gaps = write_monpoly_log(spec.trace, timestamps, &converted)?;
                if gaps > 0 {
                    println!(
                        "  note: {gaps} timepoint gap(s) in the log were emitted as empty \
                         MonPoly timepoints to keep tp numbering aligned"
                    );
                }
            }
            converted
        }
    };

    let formula_file = spec.report_dir.join(format!("formula_{key:016x}.mfotl"));
    fs::write(&formula_file, spec.monpoly_formula).map_err(|e| format!("cannot write {}: {e}", formula_file.display()))?;

    let verimon = spec.verimon.display();
    match spec.timeout {
        Some(l) => println!("oracle: running VeriMon ({verimon}), limit {}s...", l.as_secs()),
        None => println!("oracle: running VeriMon ({verimon}), no limit..."),
    }
    let oracle_started = Instant::now();
    let mut cmd = Command::new(spec.verimon);
    cmd.arg("-sig")
        .arg(spec.sig)
        .arg("-formula")
        .arg(&formula_file)
        .arg("-verified")
        .arg("-log")
        .arg(&vlog);
    let out = run_with_deadline(cmd, spec.timeout).map_err(|e| {
        if e.kind() == std::io::ErrorKind::TimedOut {
            format!(
                "oracle timed out: VeriMon did not finish within {}s and was killed.\n\
                 Nothing was cached, so this is safe to retry. Raise the limit with \
                 --oracle-timeout <secs> (0 = no limit), or pass a pre-computed \
                 --oracle-file.\n\
                 formula: {}\n\
                 log:     {}",
                spec.timeout.map_or(0, |t| t.as_secs()),
                formula_file.display(),
                vlog.display()
            )
        } else {
            format!(
                "cannot run VeriMon at {verimon}: {e}\n\
                 (pass --verimon <path>, adjust src/tools/paths.rs or pass a pre-computed --oracle-file)"
            )
        }
    })?;
    let err = String::from_utf8_lossy(&out.stderr);
    if !err.trim().is_empty() {
        eprintln!("verimon stderr: {}", err.trim());
    }
    // A VeriMon failure mid-log leaves stdout truncated at the failure point;
    // caching it would poison this key with an oracle missing verdicts, and
    // every later comparison then fails spuriously (the soak_20260716
    // tied_blocks incidents). Refuse to cache.
    if !out.status.success() {
        return Err(format!(
            "VeriMon failed ({}); refusing to cache a truncated oracle. First stderr line: {}",
            out.status,
            err.lines().next().unwrap_or("<no stderr>")
        ));
    }
    write_data_file(out, cache.to_string_lossy().to_string(), "".to_string(), false);
    if !cache.exists() {
        return Err("VeriMon produced no oracle output".to_string());
    }
    println!("oracle: generated {} in {:.1}s", cache.display(), oracle_started.elapsed().as_secs_f64());
    Ok(cache)
}

/// VeriMon's verdicts on a subject's trace: what a run must emit, compared
/// as a set (MonPoly deduplicates its input).
#[derive(Clone, Debug)]
pub struct VeriMonOracle {
    expected: VerdictMultiset,
    /// The VeriMon output they were read from.
    file: PathBuf,
}

impl VeriMonOracle {
    /// VeriMon on `spec`'s trace with `timestamps`.
    pub fn generate(spec: &OracleSpec, timestamps: &LogTimestamps) -> Result<VeriMonOracle, String> {
        let file = ensure_oracle(spec, timestamps)?;
        Ok(VeriMonOracle { expected: load_oracle(&file, spec.base, spec.trace), file })
    }

    /// A pre-computed VeriMon output (`--oracle-file`).
    pub fn given(path: &Path, base: OracleTpBase, trace: &Trace) -> Result<VeriMonOracle, String> {
        if !path.exists() {
            return Err(format!("--oracle-file {} does not exist", path.display()));
        }
        Ok(VeriMonOracle { expected: load_oracle(path, base, trace), file: path.to_path_buf() })
    }

    /// The expected verdicts.
    pub fn expected(&self) -> &VerdictMultiset {
        &self.expected
    }

    pub fn file(&self) -> &Path {
        &self.file
    }

    pub fn status(&self) -> VeriMonStatus {
        VeriMonStatus::Checked
    }

    /// An oracle with these verdicts and no file.
    #[cfg(test)]
    pub(crate) fn of_verdicts(expected: VerdictMultiset) -> VeriMonOracle {
        VeriMonOracle { expected, file: PathBuf::new() }
    }
}

/// What the reports say about a run and VeriMon.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VeriMonStatus {
    /// The subject has no VeriMon oracle: not asked for, too many facts or
    /// no binary.
    NotUsed,
    /// Judged against VeriMon's verdicts.
    Checked,
}

impl VeriMonStatus {
    /// The `oracle` column of the run and cell files.
    pub fn label(self) -> &'static str {
        match self {
            VeriMonStatus::NotUsed => "-",
            VeriMonStatus::Checked => "verimon",
        }
    }
}

/// The oracle's verdicts per trace tp, numerically normalized (VeriMon's
/// printer is lossy on floats).
pub fn load_oracle(path: &Path, base: OracleTpBase, trace: &Trace) -> VerdictMultiset {
    let parsed: HashMap<usize, Vec<Vec<Constant>>> = parse_verimon_results(path.to_string_lossy().to_string(), (false, 0));
    let origin = base.origin(trace);
    let mut expected = VerdictMultiset::default();
    for (tp, vals) in parsed {
        for val in vals {
            expected.insert(tp + origin, &val, Normalize::Numeric);
        }
    }
    expected
}

/// An empty oracle makes every comparison vacuous — historically several
/// bundled configurations "passed" this way for years. Make it unmissable.
pub fn warn_if_vacuous(expected: &VerdictMultiset) {
    // Count TUPLES, not timepoint keys. A parse failure inside a verdict line
    // leaves the tp key bound to an EMPTY vector, so a fully degraded oracle
    // used to report "N timepoints with verdicts" and look healthy -- exactly
    // how the float-blind parser hid a 100% oracle loss. The
    // multiset holds tuples only.
    if expected.total() == 0 {
        println!(
            "\n  ⚠ WARNING: the oracle contains ZERO verdict TUPLES — every run\n\
             below passes vacuously. Widen the intervals, change the log, check\n\
             the formula, or check that the oracle actually PARSED (csv_parser).\n"
        );
    }
}

/// Replace `*` in the oracle formula with a finite bound. On a finite trace
/// `[a,*)` holds where `[a,N]` does for every N above the timestamp span:
/// `auto` takes the span of `bounds`, the lowest and the highest timestamp of
/// the log ([`LogTimestamps::bounds`]).
pub fn apply_unbounded_translation(monpoly_formula: &str, spec: Option<&str>, bounds: (usize, usize)) -> Result<String, String> {
    let Some(spec) = spec else {
        return Ok(monpoly_formula.to_string());
    };
    if !monpoly_formula.contains('*') {
        println!("note: --unbounded-as given but the oracle formula has no `*`; ignored");
        return Ok(monpoly_formula.to_string());
    }
    let bound = if spec == "auto" {
        let (lowest, highest) = bounds;
        highest - lowest + 2
    } else {
        spec.parse::<usize>().map_err(|_| "--unbounded-as takes `auto` or an integer".to_string())?
    };
    println!(
        "oracle formula: unbounded intervals translated with bound {bound} \
         (sound: the bound exceeds the trace's timestamp span)"
    );
    Ok(monpoly_formula.replace('*', &bound.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::trace::TraceSource;
    use crate::tools::verdicts::CanonicalVerdict;
    use std::collections::BTreeSet;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("verify_oracle_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn timestamps(t: &LogTimestamps) -> Vec<usize> {
        (t.origin()..=t.last_tp()).map(|tp| t.timestamp(tp)).collect()
    }

    /// Tuples grouped per predicate in first-appearance order, duplicate
    /// lines kept verbatim (MonPoly dedupes on its side), a time point
    /// without facts a bare `@ts` line, watermarks ignored; under
    /// `--tp-eq-ts` a tp the trace skips is a bare line too, which keeps
    /// MonPoly's line-position numbering aligned.
    #[test]
    fn converter_grouping_gap_fill_and_duplicates() {
        let dir = scratch("converter");
        let (csv, out) = (dir.join("in.csv"), dir.join("out.mlog"));
        fs::write(
            &csv,
            "A, tp=0, ts=0, x0=7, x1=8\n\
             A, tp=0, ts=0, x0=7, x1=8\n\
             B, tp=0, ts=0, x0=1, x1=2\n\
             A, tp=0, ts=0, x0=4, x1=2\n\
             >WATERMARK 0<\n\
             tp=1, ts=3\n\
             B, tp=2, ts=5, x0=7, x1=8\n\
             >WATERMARK 2<\n",
        )
        .unwrap();
        let trace = Trace::read(&TraceSource::new(csv.clone()), &[]).unwrap();
        let own = LogTimestamps::of(&trace, OracleTpBase::Zero).unwrap();
        assert_eq!(write_monpoly_log(&trace, &own, &out), Ok(0));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@0 A(7,8)(7,8)(4,2) B(1,2)\n@3\n@5 B(7,8)\n");
        fs::write(&csv, "A, tp=0, ts=0, x0=7, x1=8\nB, tp=2, ts=2, x0=7, x1=8\n").unwrap();
        let gapped = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        let identity = LogTimestamps::identity(&gapped).unwrap();
        assert_eq!(write_monpoly_log(&gapped, &identity, &out), Ok(1));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@0 A(7,8)\n@1\n@2 B(7,8)\n");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The log carries the trace's own timestamps from the base's origin, and
    /// a time point without one has none to carry: one the trace skips, one
    /// only a claim names, one whose fact lines carry no `ts=`.
    #[test]
    fn the_log_carries_the_traces_own_timestamps() {
        let dir = scratch("own");
        let read = |name: &str, text: &str| {
            let path = dir.join(name);
            fs::write(&path, text).unwrap();
            Trace::read(&TraceSource::new(path), &[]).unwrap()
        };
        let full = read("full.csv", "A, tp=0, ts=4, x0=1\ntp=1, ts=4\nA, tp=2, ts=9, x0=2\n");
        let own = LogTimestamps::of(&full, OracleTpBase::Zero).unwrap();
        assert_eq!((own.origin(), own.last_tp(), timestamps(&own), own.bounds()), (0, 2, vec![4, 4, 9], (4, 9)));
        let high = read("high.csv", "A, tp=10, ts=100, x0=1\nA, tp=11, ts=150, x0=2\n");
        let min = LogTimestamps::of(&high, OracleTpBase::Min).unwrap();
        assert_eq!((min.origin(), timestamps(&min)), (10, vec![100, 150]));
        assert_eq!(LogTimestamps::of(&high, OracleTpBase::Zero).err().unwrap(), format!("tp 0 has no timestamp in {}", high.source().describe()));
        for (name, text, tp) in [
            ("skipped.csv", "A, tp=0, ts=0, x0=1\nA, tp=2, ts=5, x0=2\n", 1),
            ("claimed.csv", "A, tp=0, ts=0, x0=1\n>ELAPSED 1<\nA, tp=2, ts=5, x0=2\n", 1),
            ("no_ts.csv", "A, tp=0, ts=0, x0=1\nA, tp=1, ts=1, x0=1\nA, tp=2, x0=2\nA, tp=3, ts=5, x0=2\n", 2),
        ] {
            let err = LogTimestamps::of(&read(name, text), OracleTpBase::Zero).err().unwrap();
            assert!(err.starts_with(&format!("tp {tp} has no timestamp")), "{name}: {err}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Under `--tp-eq-ts` every time point from the first to the last fact
    /// has its number, a skipped tp, one only a claim names and one whose
    /// fact lines carry no `ts=` included, and the log starts at the first
    /// fact; without the flag the same trace has time points without a
    /// timestamp.
    #[test]
    fn the_identity_fills_every_time_point_of_the_trace() {
        let dir = scratch("identity");
        let (csv, out) = (dir.join("in.csv"), dir.join("out.mlog"));
        fs::write(&csv, "A, tp=10, ts=10, x0=1\n>ELAPSED 12<\nA, tp=13, x0=3\nA, tp=14, ts=14, x0=2\n").unwrap();
        let trace = Trace::read(&TraceSource::new(csv.clone()), &[]).unwrap();
        let identity = LogTimestamps::identity(&trace).unwrap();
        assert_eq!((identity.origin(), identity.last_tp(), identity.bounds()), (10, 14, (10, 14)));
        assert_eq!(timestamps(&identity), vec![10, 11, 12, 13, 14]);
        assert_eq!(write_monpoly_log(&trace, &identity, &out), Ok(1));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@10 A(1)\n@11\n@12\n@13 A(3)\n@14 A(2)\n");
        assert!(LogTimestamps::of(&trace, OracleTpBase::Min).err().unwrap().starts_with("tp 11 has no timestamp"));
        fs::write(&csv, "A, tp=10, ts=10, x0=1\n>WATERMARK 20<\n").unwrap();
        let far = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        assert_eq!(
            LogTimestamps::identity(&far).err(),
            Some("the file's >WATERMARK 20< names tp 19, outside the fact and timestamp lines' tps 10..=10".to_string())
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// The translation bound exceeds the span from the log's lowest to its
    /// highest timestamp.
    #[test]
    fn the_translation_bound_exceeds_the_timestamp_span() {
        // `[1,16)` reaches 15, above the span 14
        assert_eq!(apply_unbounded_translation("EVENTUALLY [1,*) A()", Some("auto"), (0, 14)), Ok("EVENTUALLY [1,16) A()".to_string()));
        assert_eq!(apply_unbounded_translation("ONCE [0,*) A()", Some("auto"), (4, 9)), Ok("ONCE [0,7) A()".to_string()));
        assert_eq!(apply_unbounded_translation("ONCE [0,*) A()", Some("5"), (4, 9)), Ok("ONCE [0,5) A()".to_string()));
        assert_eq!(apply_unbounded_translation("ONCE [0,*) A()", None, (4, 9)), Ok("ONCE [0,*) A()".to_string()));
        assert_eq!(apply_unbounded_translation("ONCE [0,3] A()", Some("auto"), (4, 9)), Ok("ONCE [0,3] A()".to_string()), "no `*`");
        assert!(apply_unbounded_translation("ONCE [0,*) A()", Some("many"), (4, 9)).is_err());
    }

    /// An `--oracle-file` is VeriMon's output as given; one that does not
    /// exist is an error.
    #[test]
    fn an_oracle_file_is_taken_as_given() {
        let dir = scratch("given");
        let file = dir.join("oracle.txt");
        fs::write(&file, "@0 (time point 0): (1,1)\n@5 (time point 2): (3,4)\n").unwrap();
        let trace = Trace::read(&TraceSource::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/OpenBugs/t11_rand.csv")), &[]).unwrap();
        let given = VeriMonOracle::given(&file, OracleTpBase::Zero, &trace).unwrap();
        assert_eq!((given.expected().total(), given.expected().time_points(), given.file()), (2, 2, file.as_path()));
        assert_eq!(given.status().label(), "verimon");
        assert!(VeriMonOracle::given(&dir.join("absent.txt"), OracleTpBase::Zero, &trace).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// `generate` runs VeriMon once on the trace's own timestamps and caches
    /// its output. The stand-in VeriMon prints, at every time point, `(0)`
    /// and 1000 plus the time point's timestamp; on soak_flake_168 tp 37 has
    /// the timestamp 49 its timestamp line gives.
    #[test]
    fn generate_runs_verimon_once_and_caches_it() {
        let dir = scratch("generate");
        let verimon = dir.join("verimon.sh");
        fs::write(
            &verimon,
            "#!/bin/sh\n\
             while [ $# -gt 0 ]; do if [ \"$1\" = -log ]; then log=$2; fi; shift; done\n\
             echo run >> \"$(dirname \"$0\")/runs\"\n\
             awk '{ ts = substr($1, 2); printf \"@%s (time point %d): (0) (%d)\\n\", ts, NR - 1, 1000 + ts }' \"$log\"\n",
        )
        .unwrap();
        let mut perm = fs::metadata(&verimon).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perm, 0o755);
        fs::set_permissions(&verimon, perm).unwrap();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/OpenBugs/soak_flake_168.csv");
        let trace = Trace::read(&TraceSource::new(path), &[]).unwrap();
        let sig = PathBuf::from("data/Linear/sig.sig");
        let spec = OracleSpec {
            monpoly_formula: "A(x,y)",
            sig: &sig,
            trace: &trace,
            verimon_log: None,
            verimon: &verimon,
            report_dir: &dir,
            regenerate: false,
            timeout: Some(Duration::from_secs(60)),
            base: OracleTpBase::Zero,
        };
        let own = LogTimestamps::of(&trace, OracleTpBase::Zero).unwrap();
        let oracle = VeriMonOracle::generate(&spec, &own).unwrap();
        assert_eq!(fs::read_to_string(dir.join("runs")).unwrap(), "run\n", "VeriMon runs once");
        assert_eq!(oracle.file(), dir.join(format!("oracle_{:016x}.txt", cache_key(&spec))));
        let expected = oracle.expected();
        assert_eq!((expected.time_points(), expected.distinct()), (44, 2 * 44));
        assert_eq!(expected.count(&CanonicalVerdict { tp: 37, valuation: "(1049)".into() }), 1);
        assert_eq!(expected.count(&CanonicalVerdict { tp: 38, valuation: "(1050)".into() }), 1);
        // A second generation reads the cache.
        fs::remove_file(&verimon).unwrap();
        let again = VeriMonOracle::generate(&spec, &own).unwrap();
        assert_eq!((again.file(), again.expected()), (oracle.file(), oracle.expected()));
        let files: BTreeSet<String> =
            fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).filter(|n| n.starts_with("oracle_")).collect();
        assert_eq!(files.len(), 1, "one cached oracle");
        let _ = fs::remove_dir_all(&dir);
    }
}
