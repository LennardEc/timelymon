//! The VeriMon oracle (moved from `src/bin/verify.rs`): run once per
//! (MonPoly formula, signature, trace) and cached on disk; the MonPoly log is
//! written from the [`Trace`].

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
    fn origin(self, trace: &Trace) -> usize {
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
/// `min` base are appended only when used, so the keys of existing caches stay
/// valid; a prefix hashes only the lines it reads.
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

/// Writes the trace in MonPoly log format so VeriMon can read it: one `@ts`
/// line per time point from the base's origin to the largest tp (MonPoly
/// numbers time points by line position, so the oracle's tps line up with
/// TimelyMon's), tuples grouped per predicate in first-appearance order. A
/// point with a timestamp (from its facts) prints it; a gap, and a point
/// without a timestamp (one a file ELAPSED claim names, say), prints the
/// previous known timestamp. Returns the number of gaps.
pub fn write_monpoly_log(trace: &Trace, base: OracleTpBase, out: &Path) -> Result<usize, String> {
    let (Some(_), Some(max_tp)) = (trace.min_tp(), trace.max_tp()) else {
        return Err(format!("trace {} has no time points", trace.source().describe()));
    };
    let mut lines = String::new();
    let mut gaps = 0usize;
    let mut known_ts = 0usize;
    for tp in base.origin(trace)..=max_tp {
        let point = trace.point_of_tp(tp).map(|p| &trace.points()[p]);
        match point {
            Some(p) => {
                known_ts = p.ts.unwrap_or(known_ts);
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
                    lines.push_str(&format!("@{known_ts}\n"));
                } else {
                    lines.push_str(&format!("@{known_ts} {}\n", body.join(" ")));
                }
            }
            None => {
                gaps += 1;
                lines.push_str(&format!("@{known_ts}\n"));
            }
        }
    }
    fs::write(out, lines).map_err(|e| format!("cannot write converted log {}: {e}", out.display()))?;
    Ok(gaps)
}

/// The cached oracle of `spec`, generated with VeriMon on a cache miss.
pub fn ensure_oracle(spec: &OracleSpec, given: Option<&Path>) -> Result<PathBuf, String> {
    if let Some(p) = given {
        if !p.exists() {
            return Err(format!("--oracle-file {} does not exist", p.display()));
        }
        return Ok(p.to_path_buf());
    }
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
            // No MonPoly-format twin: convert the trace ourselves.
            let converted = spec.report_dir.join(format!("converted_{key:016x}.mlog"));
            if !converted.exists() || spec.regenerate {
                println!("oracle: converting {} to MonPoly log format...", spec.trace.source().path.display());
                let gaps = write_monpoly_log(spec.trace, spec.base, &converted)?;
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

/// Replace `*` in the oracle formula with a finite bound. Sound on a finite
/// trace when the bound exceeds the timestamp span; `auto` measures the trace.
pub fn apply_unbounded_translation(monpoly_formula: &str, spec: Option<&str>, trace: &Trace) -> Result<String, String> {
    let Some(spec) = spec else {
        return Ok(monpoly_formula.to_string());
    };
    if !monpoly_formula.contains('*') {
        println!("note: --unbounded-as given but the oracle formula has no `*`; ignored");
        return Ok(monpoly_formula.to_string());
    }
    let bound = if spec == "auto" {
        let (min_ts, max_ts) =
            trace.ts_span().ok_or("cannot derive --unbounded-as auto: the log has no timestamps")?;
        max_ts - min_ts + 2
    } else {
        spec.parse::<usize>().map_err(|_| "--unbounded-as takes `auto` or an integer".to_string())?
    };
    println!(
        "oracle formula: unbounded intervals translated with bound {bound} \
         (sound: bound exceeds the trace's timestamp span)"
    );
    Ok(monpoly_formula.replace('*', &bound.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::trace::TraceSource;

    #[test]
    fn converter_grouping_gap_fill_and_duplicates() {
        let dir = std::env::temp_dir();
        let csv = dir.join(format!("verify_converter_test_in_{}.csv", std::process::id()));
        let out = dir.join(format!("verify_converter_test_out_{}.mlog", std::process::id()));
        fs::write(
            &csv,
            "A, tp=0, ts=0, x0=7, x1=8\n\
             A, tp=0, ts=0, x0=7, x1=8\n\
             B, tp=0, ts=0, x0=1, x1=2\n\
             A, tp=0, ts=0, x0=4, x1=2\n\
             >WATERMARK 0<\n\
             B, tp=2, ts=5, x0=7, x1=8\n\
             >WATERMARK 2<\n",
        )
        .unwrap();
        let trace = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        assert_eq!(write_monpoly_log(&trace, OracleTpBase::Zero, &out), Ok(1));
        let got = fs::read_to_string(&out).unwrap();
        // tp 0: tuples grouped per predicate in first-appearance order,
        // duplicate lines preserved verbatim (MonPoly dedupes on its side);
        // tp 1 is a gap: a bare @ts line carrying the last known ts keeps
        // MonPoly's line-position tp numbering aligned; watermarks ignored.
        assert_eq!(got, "@0 A(7,8)(7,8)(4,2) B(1,2)\n@0\n@5 B(7,8)\n");
    }

    /// A point that only a file ELAPSED claim names has no timestamp and
    /// prints the previous known one, as a gap does; `min` starts at the
    /// smallest tp.
    #[test]
    fn claimed_points_without_timestamps_and_the_min_base() {
        let dir = std::env::temp_dir();
        let csv = dir.join(format!("verify_converter_min_{}.csv", std::process::id()));
        let out = dir.join(format!("verify_converter_min_{}.mlog", std::process::id()));
        fs::write(&csv, "A, tp=10, ts=100, x0=1\n>ELAPSED 12<\nA, tp=14, ts=150, x0=2\n").unwrap();
        let trace = Trace::read(&TraceSource::new(csv), &[]).unwrap();
        assert_eq!(write_monpoly_log(&trace, OracleTpBase::Min, &out), Ok(2));
        assert_eq!(fs::read_to_string(&out).unwrap(), "@100 A(1)\n@100\n@100\n@100\n@150 A(2)\n");
    }
}
