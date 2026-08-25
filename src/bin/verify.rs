//! verify — TimelyMon's differential verification harness (developer tool).
//!
//! Runs a formula over a log through TimelyMon under several input orderings
//! (in-order, reversed, shuffled at segment or tuple granularity, pre-delayed)
//! and compares every verdict against a VeriMon oracle. Mismatches produce a
//! per-timepoint missing/spurious diff and a machine-readable JSON report; the
//! shuffle order of every run is recorded so any failure can be replayed
//! exactly with `--replay-order`.
//!
//! Typical uses:
//!   verify --preset Triangle                          # canonical family, bundled data
//!   verify --formula '(ONCE[0,7] A(a,b)) AND B(b,c)' \
//!          --sig data/Triangle/sig.sig --log data/Triangle/50K50TS.csv
//!   verify --formula @my_formula.mfotl --log my.csv --sig my.sig \
//!          --modes ooo-tuple --runs 20 --seed 42
//!   verify ... --replay-order verify_reports/<run>.order   # reproduce a failure
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::{BTreeMap, HashSet};
use ooomonitor::building_blocks::fast_hash::FastMap as HashMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ooomonitor::parser::csv_parser::Segment::Epoch;
use ooomonitor::parser::csv_parser::{
    apply_signature_to_segments, parse_file_to_segments, parse_verimon_results, Segment,
};
use ooomonitor::parser::signature_parser::{parse_signature, PredSig};
use ooomonitor::parser::formula_syntax_tree::{Arg, Constant, Decimal, DecimalOrInf, Formula};
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::shared_functions::write_data_file;
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::{Delay, InOrder, OooEpoch, OooTuple, Reverse};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::types::{default_options, flatten_transmission_ranges, TDataTime};
use ooomonitor::{check_monitorable, create_dataflow, parse_formula};
use rand::prelude::SliceRandom;
use rand::rngs::StdRng;
use rand::SeedableRng;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::{Capture, Probe};

#[derive(Debug, StructOpt)]
#[structopt(
    name = "verify",
    about = "Differential verification of TimelyMon against a VeriMon oracle under out-of-order input"
)]
pub struct ProgArgs {
    /// Formula in TimelyMon MFOTL syntax; `@path` reads it from a file.
    /// Mutually exclusive with --preset.
    #[structopt(short, long)]
    formula: Option<String>,

    /// Formula in MonPoly/VeriMon syntax for the oracle when it must differ
    /// from --formula (e.g. TimelyMon monitors an unbounded-future interval
    /// VeriMon cannot). `@path` reads a file. Defaults to --formula.
    #[structopt(long)]
    monpoly_formula: Option<String>,

    /// Canonical formula family over the bundled data/ sets:
    /// Linear | Star | Triangle | Negated_Triangle (see --since, --interval*).
    #[structopt(short, long)]
    preset: Option<String>,

    /// First interval for --preset formulas.
    #[structopt(long, default_value = "[0,10)")]
    interval: String,

    /// Second interval for --preset formulas.
    #[structopt(long, default_value = "[0,10)")]
    interval1: String,

    /// Use the SINCE variant of the --preset family.
    #[structopt(long)]
    since: bool,

    /// Signature file. Defaults to data/<preset>/sig.sig for presets.
    #[structopt(short, long)]
    sig: Option<PathBuf>,

    /// Event log (CSV). Defaults to data/<preset>/100K100TS.csv for presets.
    #[structopt(short, long)]
    log: Option<PathBuf>,

    /// Pre-computed oracle output file. When absent the oracle is generated
    /// with VeriMon and cached in --report-dir keyed by formula+sig+log.
    #[structopt(long)]
    oracle: Option<PathBuf>,

    /// Force oracle regeneration even if a cached one exists.
    #[structopt(long)]
    gen_oracle: bool,

    /// Wall-clock limit, in seconds, on the VeriMon run that generates an
    /// oracle; 0 disables it. The oracle is a subprocess with no bound of its
    /// own, so a formula it does not terminate on used to wedge the harness
    /// with no output past the "running VeriMon" line -- from the outside
    /// indistinguishable from TimelyMon itself spinning. Only ever reached on
    /// a cache miss.
    #[structopt(long, default_value = "600")]
    oracle_timeout: u64,

    /// Wall-clock limit, in seconds, on a SINGLE monitored run; 0 disables it.
    /// TimelyMon runs in-process, so a wedged worker cannot be interrupted
    /// cooperatively and the process is aborted with a diagnostic naming the
    /// mode, run and seed. Any real run here takes milliseconds, so the
    /// default is a hang detector, not a performance gate.
    #[structopt(long, default_value = "600")]
    run_timeout: u64,

    /// MonPoly-format twin of --log, used only to generate the oracle with
    /// VeriMon (VeriMon cannot read the TimelyMon CSV). Derived by naming
    /// convention (<n>K<m>TS.csv -> verimon_<n>K) when omitted.
    #[structopt(long)]
    verimon_log: Option<PathBuf>,

    /// Comma-separated input modes to run: in-order, reverse, ooo-epoch,
    /// ooo-tuple, delay (per-tuple N(--delay-mean, --delay-std) arrival delays
    /// synthesized from the log), as-is (feed the file's own order; for
    /// pre-delayed logs).
    #[structopt(short, long, default_value = "in-order,reverse,ooo-epoch,ooo-tuple")]
    modes: String,

    /// Timely worker threads.
    #[structopt(short, long, default_value = "6")]
    worker: usize,

    /// Repetitions per mode (shuffled modes get a fresh derived seed each run).
    #[structopt(short = "n", long, default_value = "1")]
    runs: usize,

    /// Base RNG seed for the shuffled modes. Random (and printed) when absent.
    #[structopt(long)]
    seed: Option<u64>,

    /// Replay an exact shuffle order from a `.order` file recorded by a
    /// previous run (applies to the first shuffled run; forces runs = 1).
    #[structopt(long)]
    replay_order: Option<PathBuf>,

    /// Directory for reports, recorded orders, and the oracle cache.
    #[structopt(long, default_value = "verify_reports")]
    report_dir: PathBuf,

    /// Max mismatching timepoints shown per failed run (full diff in JSON).
    #[structopt(long, default_value = "10")]
    max_diff_tps: usize,

    /// Max missing/spurious valuations shown per timepoint (full diff in JSON).
    #[structopt(long, default_value = "10")]
    max_diff_vals: usize,

    /// Keep running the remaining matrix after a failure (exit code still 1).
    #[structopt(short, long)]
    keep_going: bool,

    /// Mean tuple delay (in timepoints) for the synthesized `delay` mode.
    #[structopt(long, default_value = "2.0")]
    delay_mean: f64,

    /// Std deviation of the tuple delay for the synthesized `delay` mode.
    #[structopt(long, default_value = "5.0")]
    delay_std: f64,

    /// Performance-only: skip the oracle and verdict comparison entirely,
    /// report timings (VeriMon not needed).
    #[structopt(long)]
    perf_only: bool,

    /// Translate unbounded future intervals ([a,*)) to a finite bound in the
    /// ORACLE formula only: `auto` derives a bound exceeding the log's
    /// timestamp span (sound on a finite trace), or pass an explicit integer.
    #[structopt(long)]
    unbounded_as: Option<String>,

    /// Step the worker once per N fed tuples instead of the mode default
    /// (default: every segment for in-order/reverse/ooo-epoch, every 500
    /// tuples for ooo-tuple/delay).
    #[structopt(long)]
    step_batch: Option<usize>,

    /// Route eligible AND / OR / AND-NOT shapes to the merged
    /// TemporalConnective operators in the monitored TimelyMon run (the
    /// VeriMon oracle side is unaffected). Enables fused-vs-oracle
    /// differentials for the merged-operator revival.
    #[structopt(long = "merged-connectives")]
    merged_connectives: bool,

    /// Fail a run that emits the same (timepoint, valuation) more than once.
    /// Off by default: a log with duplicate fact lines legitimately produces
    /// duplicate verdict copies, so this is only meaningful on a de-duplicated
    /// log. The count is always reported.
    #[structopt(long = "strict-multiset")]
    strict_multiset: bool,
}

// ---------------------------------------------------------------------------
// Presets: the canonical formula families over the bundled data/ layout.
// ---------------------------------------------------------------------------

fn preset_formula(name: &str, i0: &str, i1: &str, since: bool) -> Option<String> {
    let f = match (name, since) {
        ("Linear", false) => format!("((ONCE {i0} A(a,b)) AND B(b,c)) AND (ONCE {i1} C(c,d))"),
        ("Star", false) => format!("((ONCE {i0} A(a,b)) AND B(a,c)) AND ONCE {i1} C(a,d)"),
        ("Triangle", false) => format!("((ONCE {i0} A(a,b)) AND B(b,c)) AND (ONCE {i1} C(c,a))"),
        ("Negated_Triangle", false) => {
            format!("((ONCE {i0} A(a,b)) AND B(b,c)) AND (NOT ONCE {i1} C(c,a))")
        }
        ("Linear", true) => {
            format!("EXISTS b. (EXISTS a. A(a,b) SINCE {i0} B(b,c)) SINCE {i1} C(c,d)")
        }
        ("Star", true) => {
            format!("(EXISTS b. ((EXISTS a. A(a,b)) SINCE {i0} B(b,c))) SINCE {i1} C(c,d)")
        }
        ("Triangle", true) => {
            format!("EXISTS b. ((EXISTS a. EXISTS b. A(a,b)) SINCE {i0} B(b,c)) SINCE {i1} C(c,a)")
        }
        ("Negated_Triangle", true) => {
            format!("EXISTS b. (EXISTS a. A(a,b) SINCE {i0} B(b,c)) SINCE {i1} C(c,a)")
        }
        _ => return None,
    };
    Some(f)
}

/// `@path` indirection for formula-valued flags.
fn load_formula_arg(raw: &str) -> String {
    if let Some(path) = raw.strip_prefix('@') {
        fs::read_to_string(path)
            .unwrap_or_else(|e| die(&format!("cannot read formula file {path}: {e}")))
            .trim()
            .to_string()
    } else {
        raw.to_string()
    }
}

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
/// the caller can tell a hang apart from a missing binary.
fn run_with_deadline(mut cmd: Command, limit: Option<Duration>) -> std::io::Result<Output> {
    use std::io::Read;
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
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

    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if limit.is_some_and(|l| started.elapsed() >= l) {
            let _ = child.kill();
            let _ = child.wait();
            // The drains end on their own once the killed child's pipes close.
            let _ = drain_out.join();
            let _ = drain_err.join();
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("no exit within {}s", limit.unwrap().as_secs()),
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    };

    Ok(Output {
        status,
        stdout: drain_out.join().unwrap_or_default(),
        stderr: drain_err.join().unwrap_or_default(),
    })
}

/// Block until `done` is set or `limit` elapses. `true` means the deadline
/// won, i.e. the watched work never finished.
///
/// Split out from the watchdog thread purely so the timing can be tested: the
/// thread itself ends in `abort`, which no in-process test can survive.
fn wait_for_deadline(done: &AtomicBool, limit: Duration) -> bool {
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
struct RunWatchdog {
    done: Arc<AtomicBool>,
}

impl RunWatchdog {
    fn arm(limit: Option<Duration>, detail: String) -> Self {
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

fn die(msg: &str) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

// ---------------------------------------------------------------------------
// Resolved configuration
// ---------------------------------------------------------------------------

struct Config {
    formula: String,
    monpoly_formula: String,
    sig: PathBuf,
    log: PathBuf,
    modes: Vec<(String, InputMode)>,
    workers: usize,
    runs: usize,
    seed: u64,
    replay_order: Option<PathBuf>,
    report_dir: PathBuf,
    max_diff_tps: usize,
    max_diff_vals: usize,
    keep_going: bool,
    step_batch: Option<usize>,
    merged_connectives: bool,
    strict_multiset: bool,
    oracle: Option<PathBuf>,
    gen_oracle: bool,
    oracle_timeout: u64,
    run_timeout: u64,
    verimon_log: Option<PathBuf>,
    delay_mean: f64,
    delay_std: f64,
    perf_only: bool,
    unbounded_as: Option<String>,
}

fn parse_mode(s: &str) -> Option<InputMode> {
    match s.trim().to_ascii_lowercase().as_str() {
        "in-order" | "inorder" => Some(InOrder),
        "reverse" => Some(Reverse),
        "ooo-epoch" | "oooepoch" => Some(OooEpoch),
        "ooo-tuple" | "oootuple" => Some(OooTuple),
        "delay" => Some(Delay),
        "as-is" | "asis" => Some(Delay),
        _ => None,
    }
}

fn resolve_config(args: ProgArgs) -> Config {
    let (formula, default_dir) = match (&args.formula, &args.preset) {
        (Some(_), Some(_)) => die("--formula and --preset are mutually exclusive"),
        (Some(f), None) => (load_formula_arg(f), None),
        (None, Some(p)) => {
            let f = preset_formula(p, &args.interval, &args.interval1, args.since)
                .unwrap_or_else(|| {
                    die(&format!(
                        "unknown preset {p}; available: Linear, Star, Triangle, Negated_Triangle"
                    ))
                });
            (f, Some(format!("./data/{p}")))
        }
        (None, None) => die("one of --formula or --preset is required"),
    };

    let monpoly_formula = match &args.monpoly_formula {
        Some(m) => load_formula_arg(m),
        None => {
            if formula.contains('*') && (formula.contains("UNTIL") || formula.contains("EVENTUALLY"))
            {
                if args.unbounded_as.is_none() {
                    die(
                        "the formula has an unbounded future interval, which VeriMon cannot \
                         monitor. On a finite trace [a,*) == [a,B) for any B exceeding the \
                         trace's timestamp span: pass --unbounded-as auto (derives B from the \
                         log) or --unbounded-as <N>, or give an explicit --monpoly-formula.",
                    )
                }
            }
            formula.clone()
        }
    };

    let sig = args.sig.clone().unwrap_or_else(|| {
        default_dir
            .as_ref()
            .map(|d| PathBuf::from(format!("{d}/sig.sig")))
            .unwrap_or_else(|| die("--sig is required without --preset"))
    });
    let log = args.log.clone().unwrap_or_else(|| {
        default_dir
            .as_ref()
            .map(|d| PathBuf::from(format!("{d}/100K100TS.csv")))
            .unwrap_or_else(|| die("--log is required without --preset"))
    });
    for (what, p) in [("sig", &sig), ("log", &log)] {
        if !p.exists() {
            die(&format!("{what} file {} does not exist", p.display()));
        }
    }

    let modes: Vec<(String, InputMode)> = args
        .modes
        .split(',')
        .map(|s| {
            let m = parse_mode(s)
                .unwrap_or_else(|| die(&format!("unknown mode {s}; see --help for the list")));
            (s.trim().to_string(), m)
        })
        .collect();

    let seed = args.seed.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    });
    let runs = if args.replay_order.is_some() { 1 } else { args.runs };

    // The oracle needs VeriMon's own log format; derive the conventional
    // sibling (<n>K<m>TS.csv -> verimon_<n>K) when not given explicitly.
    let verimon_log = args.verimon_log.clone().or_else(|| {
        let name = log.file_name()?.to_string_lossy().to_string();
        let k = name.find('K')?;
        if !name.ends_with("TS.csv") {
            return None;
        }
        let candidate = log.with_file_name(format!("verimon_{}K", &name[..k]));
        candidate.exists().then_some(candidate)
    });

    Config {
        formula,
        monpoly_formula,
        sig,
        log,
        modes,
        workers: args.worker,
        runs,
        seed,
        replay_order: args.replay_order,
        report_dir: args.report_dir,
        max_diff_tps: args.max_diff_tps,
        max_diff_vals: args.max_diff_vals,
        keep_going: args.keep_going,
        step_batch: args.step_batch,
        merged_connectives: args.merged_connectives,
        strict_multiset: args.strict_multiset,
        oracle: args.oracle,
        gen_oracle: args.gen_oracle,
        oracle_timeout: args.oracle_timeout,
        run_timeout: args.run_timeout,
        verimon_log,
        delay_mean: args.delay_mean,
        delay_std: args.delay_std,
        perf_only: args.perf_only,
        unbounded_as: args.unbounded_as,
    }
}

// ---------------------------------------------------------------------------
// Oracle: run VeriMon once per (monpoly formula, sig, log), cached on disk.
// ---------------------------------------------------------------------------

fn cache_key(cfg: &Config) -> u64 {
    // FNV-1a over the identifying inputs; stable across runs, no extra deps.
    // The log CONTENT is part of the key: hashing paths alone silently
    // reused a stale oracle whenever a trace file was regenerated in place
    // (observed 2026-07-16 while minimizing soak failures: a rewritten
    // log diffed against the previous content's verdicts).
    let mut h: u64 = 0xcbf29ce484222325;
    let log_content = fs::read(&cfg.log).unwrap_or_default();
    let verimon_content = cfg
        .verimon_log
        .as_ref()
        .map(|p| fs::read(p).unwrap_or_default())
        .unwrap_or_default();
    let verimon_path = cfg
        .verimon_log
        .as_ref()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default();
    for bytes in [
        cfg.monpoly_formula.as_bytes(),
        cfg.sig.to_string_lossy().as_bytes(),
        cfg.log.to_string_lossy().as_bytes(),
        log_content.as_slice(),
        verimon_path.as_bytes(),
        verimon_content.as_slice(),
    ] {
        for b in bytes {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    h
}

/// Render a data fact for a MonPoly log. Data facts only carry constants.
fn monpoly_tuple(fact: &Formula) -> (String, String) {
    fn cst(c: &Constant) -> String {
        match c {
            Constant::Int(i) => i.to_string(),
            Constant::Str(s) => format!("\"{}\"", s),
            Constant::Flt(d) => format!("{:?}", d),
        }
    }
    match fact {
        Formula::Fact(name, args) => {
            let rendered: Vec<String> = args
                .iter()
                .map(|a| match a {
                    Arg::Cst(c) => cst(c),
                    Arg::Var(v) => die(&format!(
                        "data fact {name} carries variable {v}; cannot convert to a MonPoly log"
                    )),
                })
                .collect();
            (name.clone(), format!("({})", rendered.join(",")))
        }
        Formula::CstFact(name, args) => {
            let rendered: Vec<String> = args.iter().map(cst).collect();
            (name.clone(), format!("({})", rendered.join(",")))
        }
        other => die(&format!("unexpected non-fact segment entry {other:?}")),
    }
}

/// First timestamp regression in tp order, as (prev_tp, prev_ts, tp, ts).
/// MFOTL traces require non-decreasing timestamps; VeriMon aborts on the
/// first regression ("ERROR: Out of order timestamp"), which silently
/// truncates the oracle at that point.
fn first_ts_regression(
    per_tp: &BTreeMap<usize, (usize, Vec<(String, String)>)>,
) -> Option<(usize, usize, usize, usize)> {
    let mut prev: Option<(usize, usize)> = None;
    for (tp, (ts, _)) in per_tp {
        if let Some((ptp, pts)) = prev {
            if *ts < pts {
                return Some((ptp, pts, *tp, *ts));
            }
        }
        prev = Some((*tp, *ts));
    }
    None
}

/// Convert a TimelyMon CSV log into MonPoly log format so VeriMon can read
/// it: one `@ts` line per timepoint (MonPoly numbers timepoints by line
/// position, so tp indices in the oracle line up with TimelyMon's), tuples
/// grouped per predicate. Gap timepoints are emitted as bare `@ts` lines to
/// keep the numbering aligned.
fn csv_to_monpoly_log(csv: &PathBuf, out: &PathBuf, sig_preds: &[PredSig]) {
    let mut segments = parse_file_to_segments(csv.clone());
    // P8: let the signature govern column types on the oracle side too, so
    // string columns render quoted in the generated MonPoly log.
    apply_signature_to_segments(&mut segments, sig_preds);
    let mut per_tp: BTreeMap<usize, (usize, Vec<(String, String)>)> = BTreeMap::new();
    let mut last_ts = 0usize;
    for seg in &segments {
        if let Segment::Seg(tp, ts, vals) = seg {
            let ts = ts.unwrap_or(last_ts);
            last_ts = ts;
            let entry = per_tp.entry(*tp).or_insert_with(|| (ts, Vec::new()));
            for v in vals {
                entry.1.push(monpoly_tuple(v));
            }
        }
    }
    if per_tp.is_empty() {
        die(&format!("log {} parsed to zero data segments", csv.display()));
    }
    // Soak-generated "tied_blocks" traces used to carry decreasing
    // timestamps; VeriMon aborts on the first regression and the truncated
    // oracle then reported every later TimelyMon verdict as spurious in all
    // modes (18 of the 25 soak_20260716 FAILs). Reject the trace up front
    // with the offending location instead of wasting a VeriMon run.
    if let Some((ptp, pts, tp, ts)) = first_ts_regression(&per_tp) {
        die(&format!(
            "log {} is not a valid MFOTL trace: timestamp decreases from {pts} \
             (tp {ptp}) to {ts} (tp {tp}); VeriMon cannot generate an oracle for it",
            csv.display()
        ));
    }

    let max_tp = *per_tp.keys().last().unwrap();
    let mut lines = String::new();
    let mut gap_filled = 0usize;
    let mut next_known_ts = 0usize;
    for tp in 0..=max_tp {
        match per_tp.get(&tp) {
            Some((ts, facts)) => {
                next_known_ts = *ts;
                // group tuples per predicate, first-appearance order
                let mut order: Vec<String> = Vec::new();
                let mut grouped: HashMap<String, String> = HashMap::default();
                for (name, tuple) in facts {
                    if !grouped.contains_key(name) {
                        order.push(name.clone());
                    }
                    grouped.entry(name.clone()).or_default().push_str(tuple);
                }
                let body: Vec<String> = order
                    .into_iter()
                    .map(|n| format!("{n}{}", grouped[&n]))
                    .collect();
                lines.push_str(&format!("@{ts} {}\n", body.join(" ")));
            }
            None => {
                gap_filled += 1;
                lines.push_str(&format!("@{next_known_ts}\n"));
            }
        }
    }
    if gap_filled > 0 {
        println!(
            "  note: {gap_filled} timepoint gap(s) in the log were emitted as empty \
             MonPoly timepoints to keep tp numbering aligned"
        );
    }
    fs::write(out, lines)
        .unwrap_or_else(|e| die(&format!("cannot write converted log {}: {e}", out.display())));
}

fn ensure_oracle(cfg: &Config) -> PathBuf {
    if let Some(p) = &cfg.oracle {
        if !p.exists() {
            die(&format!("--oracle file {} does not exist", p.display()));
        }
        return p.clone();
    }
    let cache = cfg.report_dir.join(format!("oracle_{:016x}.txt", cache_key(cfg)));
    if cache.exists() && !cfg.gen_oracle {
        println!("oracle: cached {}", cache.display());
        return cache;
    }

    let vlog = match cfg.verimon_log.clone() {
        Some(v) => {
            if !v.exists() {
                die(&format!("--verimon-log file {} does not exist", v.display()));
            }
            v
        }
        None => {
            // No MonPoly-format twin: convert the TimelyMon CSV ourselves.
            let converted = cfg
                .report_dir
                .join(format!("converted_{:016x}.mlog", cache_key(cfg)));
            if !converted.exists() || cfg.gen_oracle {
                println!("oracle: converting {} to MonPoly log format...", cfg.log.display());
                let sig_preds =
                    parse_signature(cfg.sig.to_string_lossy().to_string()).unwrap_or_default();
                csv_to_monpoly_log(&cfg.log, &converted, &sig_preds);
            }
            converted
        }
    };

    let formula_file = cfg.report_dir.join(format!("formula_{:016x}.mfotl", cache_key(cfg)));
    fs::write(&formula_file, &cfg.monpoly_formula)
        .unwrap_or_else(|e| die(&format!("cannot write {}: {e}", formula_file.display())));

    let limit = (cfg.oracle_timeout > 0).then(|| Duration::from_secs(cfg.oracle_timeout));
    match limit {
        Some(l) => println!(
            "oracle: running VeriMon ({PATH_TO_VERIMON}), limit {}s...",
            l.as_secs()
        ),
        None => println!("oracle: running VeriMon ({PATH_TO_VERIMON}), no limit..."),
    }
    let oracle_started = Instant::now();
    let mut cmd = Command::new(PATH_TO_VERIMON);
    cmd.arg("-sig")
        .arg(&cfg.sig)
        .arg("-formula")
        .arg(&formula_file)
        .arg("-verified")
        .arg("-log")
        .arg(&vlog);
    let out = run_with_deadline(cmd, limit).unwrap_or_else(|e| {
        if e.kind() == std::io::ErrorKind::TimedOut {
            die(&format!(
                "oracle timed out: VeriMon did not finish within {}s and was killed.\n\
                 Nothing was cached, so this is safe to retry. Raise the limit with \
                 --oracle-timeout <secs> (0 = no limit), or pass a pre-computed \
                 --oracle file.\n\
                 formula: {}\n\
                 log:     {}",
                cfg.oracle_timeout,
                formula_file.display(),
                vlog.display()
            ))
        }
        die(&format!(
            "cannot run VeriMon at {PATH_TO_VERIMON}: {e}\n\
             (adjust src/tools/paths.rs or pass a pre-computed --oracle file)"
        ))
    });
    let err = String::from_utf8_lossy(&out.stderr);
    if !err.trim().is_empty() {
        eprintln!("verimon stderr: {}", err.trim());
    }
    // A VeriMon failure mid-log leaves stdout truncated at the failure point;
    // caching it would poison this (formula, sig, log) key with an oracle
    // missing verdicts, and every later comparison then fails spuriously
    // (the soak_20260716 tied_blocks incidents). Refuse to cache.
    if !out.status.success() {
        die(&format!(
            "VeriMon failed ({}); refusing to cache a truncated oracle. \
             First stderr line: {}",
            out.status,
            err.lines().next().unwrap_or("<no stderr>")
        ));
    }
    write_data_file(out, cache.to_string_lossy().to_string(), "".to_string(), false);
    if !cache.exists() {
        die("VeriMon produced no oracle output");
    }
    println!(
        "oracle: generated {} in {:.1}s",
        cache.display(),
        oracle_started.elapsed().as_secs_f64()
    );
    cache
}

/// An empty oracle makes every comparison vacuous — historically several
/// bundled configurations "passed" this way for years. Make it unmissable.
fn warn_if_vacuous(expected: &HashMap<usize, Vec<Vec<Constant>>>) {
    // Count TUPLES, not timepoint keys. A parse failure inside a verdict line
    // leaves the tp key bound to an EMPTY vector, so a fully degraded oracle
    // used to report "N timepoints with verdicts" and look healthy -- exactly
    // how the float-blind parser hid a 100% oracle loss (Defect A).
    let tuples: usize = expected.values().map(|v| v.len()).sum();
    if expected.is_empty() || tuples == 0 {
        println!(
            "\n  ⚠ WARNING: the oracle contains ZERO verdict TUPLES — every run\n\
             below passes vacuously. Widen the intervals, change the log, check\n\
             the formula, or check that the oracle actually PARSED (csv_parser).\n"
        );
    }
}

// ---------------------------------------------------------------------------
// Input preparation: identical semantics to the historical harness, but the
// shuffle is seeded (reproducible) and the order is returned to the caller so
// it can be recorded next to the report.
// ---------------------------------------------------------------------------

fn interleave_watermarks(events: &mut Vec<Segment>, watermarks: Vec<usize>) {
    if watermarks.is_empty() {
        return;
    }
    let mut indices = Vec::new();
    for wm in watermarks {
        let mut earliest_valid_index = 0usize;
        for (index, seg) in events.iter().enumerate() {
            let segment_tp = if let Segment::Seg(tp, _, _) = seg {
                *tp
            } else {
                panic!("Not a segment");
            };
            if segment_tp <= wm {
                earliest_valid_index = index + 1;
            }
        }
        indices.push((earliest_valid_index, Epoch(wm as i64)));
    }

    let mut off_set = 0usize;
    for (index, watermark) in indices {
        let insert_at = (index + off_set).min(events.len());
        events.insert(insert_at, watermark);
        off_set += 1;
    }
}

fn read_order_file(path: &PathBuf) -> Vec<usize> {
    let content = fs::read_to_string(path)
        .unwrap_or_else(|e| die(&format!("cannot read order file {}: {e}", path.display())));
    content
        .trim()
        .trim_matches(&['[', ']'][..])
        .split(',')
        .filter(|s| !s.trim().is_empty())
        .map(|s| {
            s.trim()
                .parse::<usize>()
                .unwrap_or_else(|e| die(&format!("bad order file {}: {e}", path.display())))
        })
        .collect()
}

/// Standard normal sample via Box-Muller (avoids a rand_distr dependency).
fn std_normal(rng: &mut StdRng) -> f64 {
    use rand::RngExt;
    let u1: f64 = rng.random_range(1e-12..1.0f64);
    let u2: f64 = rng.random_range(0.0..1.0f64);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

/// Prepared input for one run: the segment sequence to feed plus the shuffle
/// order actually used (None for the deterministic modes).
fn input_preprocessing(
    path_data: &PathBuf,
    mode_name: &str,
    mode: InputMode,
    rng: &mut StdRng,
    replay: Option<&Vec<usize>>,
    delay_params: (f64, f64),
    sig_preds: &[PredSig],
) -> (Vec<Segment>, Option<Vec<usize>>) {
    let mut raw_data = parse_file_to_segments(path_data.clone());
    // P8: reconcile per-record type inference with the declared signature
    // (numeric-looking values in string columns must be strings, etc.).
    apply_signature_to_segments(&mut raw_data, sig_preds);
    let raw_data = raw_data;
    // Malformed-input guard: MFOTL requires non-decreasing timestamps in
    // timepoint order. The 2026-07-16 soak generated regressing timestamps
    // (tied_blocks divisor redrawn per tp); VeriMon aborts mid-log on such
    // input (truncated oracle => meaningless diffs) and the monitor's
    // ts-arithmetic assumptions collapse (capability panics even in-order).
    // Fail fast with a diagnosable error instead. Sorting by tp keeps the
    // check correct for pre-delayed logs whose FILE order is shuffled.
    {
        let mut pairs: Vec<(usize, usize)> = raw_data
            .iter()
            .filter_map(|seg| match seg {
                Segment::Seg(tp, Some(ts), _) => Some((*tp, *ts)),
                _ => None,
            })
            .collect();
        pairs.sort_unstable();
        for w in pairs.windows(2) {
            let ((tp_a, ts_a), (tp_b, ts_b)) = (w[0], w[1]);
            if ts_b < ts_a {
                die(&format!(
                    "input log is not timestamp-monotone: tp {tp_a} has ts {ts_a} \
                     but tp {tp_b} has ts {ts_b} (MFOTL requires non-decreasing \
                     timestamps; the VeriMon oracle aborts mid-log on such input)"
                ));
            }
        }
    }
    let synth_delay = mode_name == "delay";
    if InOrder == mode || (Delay == mode && !synth_delay) {
        return (raw_data, None);
    }

    let mut watermarks = vec![];
    let filtered_raw_data = raw_data
        .into_iter()
        .filter_map(|rd| match rd {
            Epoch(epoch) => {
                watermarks.push(epoch as usize);
                None
            }
            other => Some(other),
        })
        .collect::<Vec<_>>();

    if Reverse == mode {
        let mut tmp = filtered_raw_data;
        tmp.reverse();
        return (tmp, None);
    }

    // OooEpoch shuffles whole segments; OooTuple and synthesized delay flatten
    // to single-valuation segments first so individual tuples travel
    // independently.
    let filtered_raw_data = if OooEpoch == mode {
        filtered_raw_data
    } else {
        let mut flatten = Vec::new();
        for seg in filtered_raw_data {
            if let Segment::Seg(tp, ts, vals) = seg {
                for val in vals {
                    flatten.push(Segment::Seg(tp, ts, vec![val]));
                }
            }
        }
        flatten
    };

    let indices: Vec<usize> = match replay {
        Some(order) => {
            if order.len() != filtered_raw_data.len() {
                die(&format!(
                    "replay order length {} does not match input length {} — \
                     wrong log or wrong mode for this order file",
                    order.len(),
                    filtered_raw_data.len()
                ));
            }
            order.clone()
        }
        None if synth_delay => {
            // Per-tuple arrival = tp + max(0, round(N(mean, std))), Box-Muller
            // over the seeded rng; stable sort keeps the original order among
            // equal arrivals.
            let (mean, std) = delay_params;
            let mut keyed: Vec<(usize, usize)> = filtered_raw_data
                .iter()
                .enumerate()
                .map(|(i, seg)| {
                    let tp = if let Segment::Seg(tp, _, _) = seg { *tp } else { 0 };
                    let d = (mean + std * std_normal(rng)).round().max(0.0) as usize;
                    (tp + d, i)
                })
                .collect();
            keyed.sort_by_key(|(arrival, _)| *arrival);
            keyed.into_iter().map(|(_, i)| i).collect()
        }
        None => {
            let mut idx: Vec<usize> = (0..filtered_raw_data.len()).collect();
            idx.shuffle(rng);
            idx
        }
    };

    let mut slots: Vec<Option<Segment>> = filtered_raw_data.into_iter().map(Some).collect();
    let mut new_raw_data = Vec::with_capacity(slots.len() + watermarks.len());
    for i in &indices {
        if let Some(seg) = slots[*i].take() {
            new_raw_data.push(seg);
        }
    }

    interleave_watermarks(&mut new_raw_data, watermarks);
    (new_raw_data, Some(indices))
}

// ---------------------------------------------------------------------------
// One monitored run. Feeding semantics are unchanged from the historical
// harness (incl. the per-mode time-input deduplication and step cadence).
// ---------------------------------------------------------------------------

struct RunOutcome {
    elapsed_s: f64,
    tuples: usize,
    /// Emissions that repeated a (tp, valuation) this run already emitted.
    duplicates: usize,
    timepoints: usize,
    actual: HashMap<usize, Vec<Vec<Constant>>>,
}

fn run_once(
    policy: &str,
    sig: Option<String>,
    inputs: Vec<Segment>,
    workers: usize,
    mode: InputMode,
    step_batch: Option<usize>,
    merged_connectives: bool,
) -> RunOutcome {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    let policy = policy.to_string();

    let exec_start = Instant::now();
    timely::execute(timely::Config::process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
            .dataflow::<TDataTime, _, _>(|scope| {
                let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                let ((input, input_cap), stream) = scope.new_unordered_input();

                let (_attrs, output) = create_dataflow::<TDataTime>(
                    parse_formula(&policy),
                    stream,
                    time_stream,
                    {
                        // Thread the signature into the dataflow's type system
                        // so the monitored side type-checks exactly what the
                        // oracle sees; with plain default_options() every
                        // sig-dependent compilation path ran untyped.
                        let mut options = default_options();
                        options.set_signature_file(sig.clone());
                        options.set_merged_connectives(merged_connectives);
                        options
                    },
                );

                let (probe, output) = output.probe();
                output.capture_into(send);

                (input, input_cap, time_input, time_cap, probe)
            });

        let mut c = 0;
        let mut unique_tp = HashSet::new();
        // Batch worker steps in the tuple-granular modes for throughput, step
        // per segment otherwise (historical behavior, overridable).
        let batch = step_batch.unwrap_or(if Delay == mode || OooTuple == mode { 500 } else { 1 });
        if worker.index() == 0 {
            // WARM-UP: pre-feed every timepoint's timestamp before any facts,
            // mirroring the real source (main.rs, which pre-feeds ts up front and
            // then streams facts). An operator that must decide a verdict at an
            // emit timepoint from the full tp->ts map -- notably PREVIOUS / NEXT
            // across ts-ties, where the immediate-predecessor timepoint shares the
            // current ts -- is correct in production (file mode always warms up)
            // but the differential diverges if the harness dribbles each ts in
            // alongside its facts. Deduped per tp; ts order is irrelevant because
            // delayed() places each at its own tp without moving the frontier.
            for input_val in &inputs {
                if let Segment::Seg(tp, Some(ts), vals) = input_val {
                    if !vals.is_empty() && unique_tp.insert(*tp) {
                        time_input
                            .activate()
                            .session(&time_cap.delayed(&TimePoint(*tp)))
                            .give(*ts);
                    }
                }
            }
            for input_val in &inputs {
                match input_val {
                    Epoch(wm) => {
                        let t = if wm < &0 { 0 } else { *wm as usize };
                        cap.downgrade(&TDataTime::open(t));
                        time_cap.downgrade(&TDataTime::open(t));
                    }
                    Segment::Seg(tp, _ts, vals) => {
                        // Skip the empty carrier segments parse_file_to_segments
                        // emits before each watermark: they carry a STALE tp (a
                        // duplicate of the last real fact's) and no data, so
                        // feeding them re-opens a session at that old tp and,
                        // once the frontier has advanced over >= 2 consecutive
                        // empty timepoints, panics with a backward cap.delayed().
                        // The real monitor skips them, so the harness must too.
                        if vals.is_empty() {
                            continue;
                        }
                        c += vals.len();
                        input
                            .activate()
                            .session(&cap.delayed(&TimePoint(*tp)))
                            .give_iterator(vals.clone().into_iter());
                        if c >= batch {
                            worker.step();
                            c = 0;
                        }
                    }
                }
            }
        }
    })
    .unwrap();
    let elapsed_s = exec_start.elapsed().as_secs_f64();

    let mut tuples = 0;
    let mut actual: HashMap<usize, Vec<Vec<Constant>>> = HashMap::default();
    for event in recv {
        if let Event::Messages(_time, data) = event {
            for (val, tps) in data {
                let tpss = flatten_transmission_ranges(tps);
                tuples += tpss.len();
                for tp in tpss {
                    actual.entry(tp).or_insert_with(Vec::new).push(val.clone());
                }
            }
        }
    }

    // Self-consistency: how many emissions REPEATED a (tp, valuation) this run
    // already emitted. `counts` deliberately dedupes when diffing against the
    // oracle, because MFOTL relations are sets and a trace with duplicate fact
    // lines legitimately yields duplicate verdicts, so a blanket multiset
    // comparison would fail on the soak traces. That dedup also hides the
    // failure mode of a settled-set release: an erosion or released-set error
    // re-emits a position, and with an aggregation the repeat can carry a
    // DIFFERENT z at the same key. Counting the excess makes it visible without
    // changing what counts as a set difference.
    let duplicates: usize = actual
        .values()
        .map(|vals| {
            let mut seen: HashMap<Vec<Constant>, ()> = HashMap::default();
            vals.iter()
                .filter(|v| seen.insert(v.iter().map(norm_cst).collect(), ()).is_some())
                .count()
        })
        .sum();

    RunOutcome {
        elapsed_s,
        tuples,
        duplicates,
        timepoints: actual.len(),
        actual,
    }
}

// ---------------------------------------------------------------------------
// Diff engine: per-timepoint SET comparison (MFOTL relations are sets;
// duplicate input fact lines legitimately yield duplicate verdict copies in
// the dataflow, which must not read as spurious), structured for
// investigation instead of a bare boolean.
// ---------------------------------------------------------------------------

struct TpDiff {
    tp: usize,
    /// In the oracle but not produced by TimelyMon (missing verdicts).
    missing: Vec<String>,
    missing_total: usize,
    /// Produced by TimelyMon but not in the oracle (spurious verdicts).
    spurious: Vec<String>,
    spurious_total: usize,
}

struct RunReport {
    mode: String,
    run: usize,
    seed: Option<u64>,
    order_file: Option<String>,
    pass: bool,
    elapsed_s: f64,
    tuples: usize,
    duplicates: usize,
    timepoints: usize,
    expected_timepoints: usize,
    diffs: Vec<TpDiff>,
}

/// MonPoly's printer is lossy on floats: it renders 7.0 as the bare token `7`,
/// textually indistinguishable from the integer 7. A single oracle line can
/// even carry both renderings in the SAME column (e.g. "(4,2) (4.5,1)"), which
/// proves the column is float-typed and that integral floats print without a
/// point. The oracle text therefore cannot carry the Int/Flt distinction, so
/// verdicts must be compared by numeric value, not by constructor.
fn norm_cst(c: &Constant) -> Constant {
    match c {
        Constant::Flt(DecimalOrInf::Decimal(d)) => {
            let f = d.clone().reverse();
            if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
                Constant::Int(f as i64)
            } else {
                // MonPoly's printer rounds floats to ~5-6 significant digits
                // (e.g. 10/3 -> "3.33333"), while TimelyMon carries full f64
                // precision (3.3333333333333335); a raw string/value compare then
                // reads every non-integral AVG/MED verdict as both missing AND
                // spurious. Canonicalize both sides to a common rounded value so
                // they compare by numeric value. 4 decimals is coarser than
                // MonPoly's output, so its already-rounded token and TimelyMon's
                // exact value agree, while genuinely distinct small-rational
                // aggregates (which differ by >= 0.5 here) stay apart.
                let r = (f * 10_000.0).round() / 10_000.0;
                Constant::Flt(DecimalOrInf::Decimal(Decimal::new(r)))
            }
        }
        _ => c.clone(),
    }
}

fn counts(vals: &[Vec<Constant>]) -> HashMap<Vec<Constant>, &Vec<Constant>> {
    // Set semantics: MFOTL relations are sets. TimelyMon may emit the same
    // verdict valuation more than once at a tp when the input carries
    // duplicate fact lines (soak traces do so deliberately); MonPoly dedupes
    // on input. Keep one entry per valuation so only genuine set differences
    // count as missing or spurious. The KEY is numerically normalized
    // (norm_cst); the value keeps the original rendering for diff samples.
    let mut m: HashMap<Vec<Constant>, &Vec<Constant>> = HashMap::default();
    for v in vals {
        m.entry(v.iter().map(norm_cst).collect()).or_insert(v);
    }
    m
}

fn diff_results(
    actual: &HashMap<usize, Vec<Vec<Constant>>>,
    expected: &HashMap<usize, Vec<Vec<Constant>>>,
    sample_cap: usize,
) -> Vec<TpDiff> {
    let empty: Vec<Vec<Constant>> = Vec::new();
    let all_tps: BTreeMap<usize, ()> = actual
        .keys()
        .chain(expected.keys())
        .map(|tp| (*tp, ()))
        .collect();

    let mut diffs = Vec::new();
    for (&tp, _) in &all_tps {
        let act = counts(actual.get(&tp).unwrap_or(&empty));
        let exp = counts(expected.get(&tp).unwrap_or(&empty));

        let mut missing = Vec::new();
        let mut missing_total = 0;
        for (key, orig) in exp.iter() {
            if !act.contains_key(key) {
                missing_total += 1;
                if missing.len() < sample_cap {
                    missing.push(format!("{:?}", orig));
                }
            }
        }
        let mut spurious = Vec::new();
        let mut spurious_total = 0;
        for (key, orig) in act.iter() {
            if !exp.contains_key(key) {
                spurious_total += 1;
                if spurious.len() < sample_cap {
                    spurious.push(format!("{:?}", orig));
                }
            }
        }

        if missing_total > 0 || spurious_total > 0 {
            missing.sort();
            spurious.sort();
            diffs.push(TpDiff {
                tp,
                missing,
                missing_total,
                spurious,
                spurious_total,
            });
        }
    }
    diffs
}

// ---------------------------------------------------------------------------
// Reporting: human summary on stdout, complete JSON next to it.
// ---------------------------------------------------------------------------

fn print_run(report: &RunReport, max_diff_tps: usize) {
    let status = if report.pass { "PASS" } else { "FAIL" };
    let seed = report
        .seed
        .map(|s| format!(" seed={s}"))
        .unwrap_or_default();
    let tps = if report.expected_timepoints == 0 && report.pass {
        format!("{}", report.timepoints)
    } else {
        format!("{}/{}", report.timepoints, report.expected_timepoints)
    };
    println!(
        "  [{status}] {}#{}{}  {:.3}s  tps {} tuples {}{}",
        report.mode,
        report.run,
        seed,
        report.elapsed_s,
        tps,
        report.tuples,
        if report.duplicates > 0 {
            format!("  DUPLICATES {}", report.duplicates)
        } else {
            String::new()
        },
    );
    if !report.pass {
        let miss: usize = report.diffs.iter().map(|d| d.missing_total).sum();
        let spur: usize = report.diffs.iter().map(|d| d.spurious_total).sum();
        println!(
            "     {} mismatching timepoint(s): {} missing, {} spurious verdict(s)",
            report.diffs.len(),
            miss,
            spur
        );
        for d in report.diffs.iter().take(max_diff_tps) {
            println!("     tp {}:", d.tp);
            for m in &d.missing {
                println!("       - missing  {m}");
            }
            if d.missing_total > d.missing.len() {
                println!("         ... and {} more missing", d.missing_total - d.missing.len());
            }
            for s in &d.spurious {
                println!("       + spurious {s}");
            }
            if d.spurious_total > d.spurious.len() {
                println!(
                    "         ... and {} more spurious",
                    d.spurious_total - d.spurious.len()
                );
            }
        }
        if report.diffs.len() > max_diff_tps {
            println!(
                "     ... and {} more mismatching timepoints (see JSON report)",
                report.diffs.len() - max_diff_tps
            );
        }
        if let Some(f) = &report.order_file {
            println!("     replay: --replay-order {f} (with the same --log and mode)");
        }
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn write_json_report(
    path: &PathBuf,
    cfg: &Config,
    oracle_path: &PathBuf,
    reports: &[RunReport],
) {
    let mut j = String::new();
    j.push_str("{\n");
    j.push_str(&format!("  \"formula\": \"{}\",\n", json_escape(&cfg.formula)));
    j.push_str(&format!(
        "  \"monpoly_formula\": \"{}\",\n",
        json_escape(&cfg.monpoly_formula)
    ));
    j.push_str(&format!("  \"sig\": \"{}\",\n", json_escape(&cfg.sig.to_string_lossy())));
    j.push_str(&format!("  \"log\": \"{}\",\n", json_escape(&cfg.log.to_string_lossy())));
    j.push_str(&format!(
        "  \"oracle\": \"{}\",\n",
        json_escape(&oracle_path.to_string_lossy())
    ));
    j.push_str(&format!("  \"workers\": {},\n", cfg.workers));
    j.push_str(&format!("  \"base_seed\": {},\n", cfg.seed));
    j.push_str("  \"runs\": [\n");
    for (i, r) in reports.iter().enumerate() {
        j.push_str("    {\n");
        j.push_str(&format!("      \"mode\": \"{}\",\n", json_escape(&r.mode)));
        j.push_str(&format!("      \"run\": {},\n", r.run));
        match r.seed {
            Some(s) => j.push_str(&format!("      \"seed\": {s},\n")),
            None => j.push_str("      \"seed\": null,\n"),
        }
        match &r.order_file {
            Some(f) => j.push_str(&format!("      \"order_file\": \"{}\",\n", json_escape(f))),
            None => j.push_str("      \"order_file\": null,\n"),
        }
        j.push_str(&format!("      \"pass\": {},\n", r.pass));
        j.push_str(&format!("      \"elapsed_s\": {},\n", r.elapsed_s));
        j.push_str(&format!("      \"tuples\": {},\n", r.tuples));
        j.push_str(&format!("      \"timepoints\": {},\n", r.timepoints));
        j.push_str(&format!(
            "      \"expected_timepoints\": {},\n",
            r.expected_timepoints
        ));
        j.push_str("      \"diffs\": [\n");
        for (k, d) in r.diffs.iter().enumerate() {
            j.push_str("        {");
            j.push_str(&format!("\"tp\": {}, ", d.tp));
            j.push_str(&format!("\"missing_total\": {}, ", d.missing_total));
            j.push_str(&format!("\"spurious_total\": {}, ", d.spurious_total));
            let ms: Vec<String> = d.missing.iter().map(|m| format!("\"{}\"", json_escape(m))).collect();
            let ss: Vec<String> = d.spurious.iter().map(|m| format!("\"{}\"", json_escape(m))).collect();
            j.push_str(&format!("\"missing\": [{}], ", ms.join(", ")));
            j.push_str(&format!("\"spurious\": [{}]", ss.join(", ")));
            j.push_str(if k + 1 == r.diffs.len() { "}\n" } else { "},\n" });
        }
        j.push_str("      ]\n");
        j.push_str(if i + 1 == reports.len() { "    }\n" } else { "    },\n" });
    }
    j.push_str("  ]\n}\n");
    if let Err(e) = fs::write(path, j) {
        eprintln!("warning: cannot write JSON report {}: {e}", path.display());
    }
}

// ---------------------------------------------------------------------------
// Main: run the mode × runs matrix, collect, report, exit nonzero on failure.
// ---------------------------------------------------------------------------

fn derived_seed(base: u64, mode: &str, run: usize) -> u64 {
    let mut h = base ^ (run as u64).wrapping_mul(0x9e3779b97f4a7c15);
    for b in mode.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Replace `*` in the oracle formula with a finite bound. Sound on a finite
/// trace when the bound exceeds the timestamp span; `auto` measures the log.
fn apply_unbounded_translation(mut cfg: Config) -> Config {
    let Some(spec) = cfg.unbounded_as.clone() else {
        return cfg;
    };
    if !cfg.monpoly_formula.contains('*') {
        println!("note: --unbounded-as given but the oracle formula has no `*`; ignored");
        return cfg;
    }
    let bound = if spec == "auto" {
        let mut min_ts = usize::MAX;
        let mut max_ts = 0usize;
        for seg in parse_file_to_segments(cfg.log.clone()) {
            if let Segment::Seg(_, Some(ts), _) = seg {
                min_ts = min_ts.min(ts);
                max_ts = max_ts.max(ts);
            }
        }
        if min_ts == usize::MAX {
            die("cannot derive --unbounded-as auto: the log has no timestamps");
        }
        max_ts - min_ts + 2
    } else {
        spec.parse::<usize>()
            .unwrap_or_else(|_| die("--unbounded-as takes `auto` or an integer"))
    };
    cfg.monpoly_formula = cfg.monpoly_formula.replace('*', &bound.to_string());
    println!(
        "oracle formula: unbounded intervals translated with bound {bound} \
         (sound: bound exceeds the trace's timestamp span)"
    );
    cfg
}

fn main() {
    // Same worker-panic escalation as the timelymon binary (Bug 8): a dead
    // timely worker wedges the survivors into a permanent hang; abort so the
    // harness records a crash instead of a timeout.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        let is_worker = std::thread::current()
            .name()
            .map_or(false, |n| n.starts_with("timely:work"));
        if is_worker {
            std::process::abort();
        }
    }));

    let cfg = apply_unbounded_translation(resolve_config(ProgArgs::from_args()));
    // P6 gate: cfg.formula is the exact string later fed to run_once; reject
    // it here (die = clean stderr + exit 2) instead of panicking inside the
    // timely worker mid-matrix.
    if let Err(reason) = check_monitorable(&parse_formula(&cfg.formula)) {
        die(&format!("formula is not monitorable: {reason}"));
    }
    fs::create_dir_all(&cfg.report_dir)
        .unwrap_or_else(|e| die(&format!("cannot create {}: {e}", cfg.report_dir.display())));

    println!("formula:  {}", cfg.formula);
    if cfg.monpoly_formula != cfg.formula {
        println!("oracle formula: {}", cfg.monpoly_formula);
    }
    println!("sig:      {}", cfg.sig.display());
    println!("log:      {}", cfg.log.display());
    println!(
        "modes:    {}   workers: {}   runs: {}   base seed: {}",
        cfg.modes.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(","),
        cfg.workers,
        cfg.runs,
        cfg.seed
    );

    let (oracle_path, expected) = if cfg.perf_only {
        println!("perf-only: skipping oracle and verdict comparison\n");
        (PathBuf::from("<perf-only>"), HashMap::default())
    } else {
        let p = ensure_oracle(&cfg);
        let e = parse_verimon_results(p.to_string_lossy().to_string(), (false, 0));
        let tuples: usize = e.values().map(|v| v.len()).sum();
        println!("oracle:   {} timepoints, {} tuples\n", e.len(), tuples);
        warn_if_vacuous(&e);
        (p, e)
    };

    let replay = cfg.replay_order.as_ref().map(read_order_file);
    if replay.is_some() {
        let randomized = cfg
            .modes
            .iter()
            .filter(|(n, m)| *m == OooEpoch || *m == OooTuple || n == "delay")
            .count();
        if randomized != 1 {
            die("--replay-order needs exactly one randomized mode (ooo-epoch, ooo-tuple or delay) in --modes");
        }
    }

    let stamp = format!(
        "{}_{}",
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(),
        std::process::id()
    );
    let mut reports: Vec<RunReport> = Vec::new();
    let mut all_pass = true;
    let sig_preds = parse_signature(cfg.sig.to_string_lossy().to_string()).unwrap_or_default();

    'matrix: for (mode_name, mode) in &cfg.modes {
        for run in 0..cfg.runs {
            let randomized = *mode == OooEpoch || *mode == OooTuple || mode_name == "delay";
            let seed = randomized.then(|| derived_seed(cfg.seed, mode_name, run));
            let mut rng = StdRng::seed_from_u64(seed.unwrap_or(0));

            let (inputs, order) = input_preprocessing(
                &cfg.log,
                mode_name,
                mode.clone(),
                &mut rng,
                replay.as_ref(),
                (cfg.delay_mean, cfg.delay_std),
                &sig_preds,
            );
            // NAMED binding: `let _ =` would disarm it before the run.
            let outcome = {
                let _watchdog = RunWatchdog::arm(
                    (cfg.run_timeout > 0).then(|| Duration::from_secs(cfg.run_timeout)),
                    format!(
                        "run timed out: mode {mode_name} run {run} produced no result \
                         within {}s on {} worker(s). The monitor is not making progress; \
                         aborting so this reports as a crash rather than a silent hang.\n\
                         reproduce: --modes {mode_name} --runs {} --seed {} --worker {}\n\
                         raise or disable with --run-timeout <secs> (0 = no limit)",
                        cfg.run_timeout,
                        cfg.workers,
                        run + 1,
                        cfg.seed,
                        cfg.workers
                    ),
                );
                run_once(
                    &cfg.formula,
                    Some(cfg.sig.to_string_lossy().into_owned()),
                    inputs,
                    cfg.workers,
                    mode.clone(),
                    cfg.step_batch,
                    cfg.merged_connectives,
                )
            };
            let diffs = if cfg.perf_only {
                Vec::new()
            } else {
                diff_results(&outcome.actual, &expected, cfg.max_diff_vals)
            };
            // Duplicates are a SELF-consistency property, not a set difference,
            // so they never enter the oracle diff; under --strict-multiset they
            // fail the run on their own.
            let pass = diffs.is_empty() && !(cfg.strict_multiset && outcome.duplicates > 0);

            let order_file = if !pass {
                order.map(|o| {
                    let p = cfg
                        .report_dir
                        .join(format!("{stamp}_{mode_name}_run{run}.order"));
                    let _ = fs::write(&p, format!("{:?}", o));
                    p.to_string_lossy().to_string()
                })
            } else {
                None
            };

            let report = RunReport {
                mode: mode_name.clone(),
                run,
                seed,
                order_file,
                pass,
                elapsed_s: outcome.elapsed_s,
                tuples: outcome.tuples,
                duplicates: outcome.duplicates,
                timepoints: outcome.timepoints,
                expected_timepoints: expected.len(),
                diffs,
            };
            print_run(&report, cfg.max_diff_tps);
            all_pass &= report.pass;
            reports.push(report);

            if !all_pass && !cfg.keep_going {
                println!("\nstopping at first failure (use --keep-going to run the full matrix)");
                break 'matrix;
            }
        }
    }

    let json_path = cfg.report_dir.join(format!("report_{stamp}.json"));
    write_json_report(&json_path, &cfg, &oracle_path, &reports);

    // per-mode timing summary (median), the piece large-scale perf runs read
    println!();
    for (mode_name, _) in &cfg.modes {
        let mut times: Vec<f64> = reports
            .iter()
            .filter(|r| &r.mode == mode_name)
            .map(|r| r.elapsed_s)
            .collect();
        if times.is_empty() {
            continue;
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = times[times.len() / 2];
        println!(
            "  {mode_name}: median {median:.3}s over {} run(s) (min {:.3}s max {:.3}s)",
            times.len(),
            times.first().unwrap(),
            times.last().unwrap()
        );
    }

    let passed = reports.iter().filter(|r| r.pass).count();
    println!("\n{passed}/{} runs passed — report: {}", reports.len(), json_path.display());
    std::process::exit(if all_pass { 0 } else { 1 });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converter_grouping_gap_fill_and_duplicates() {
        let dir = std::env::temp_dir();
        let csv = dir.join("verify_converter_test_in.csv");
        let out = dir.join("verify_converter_test_out.mlog");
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
        csv_to_monpoly_log(&csv, &out, &[]);
        let got = fs::read_to_string(&out).unwrap();
        // tp 0: tuples grouped per predicate in first-appearance order,
        // duplicate lines preserved verbatim (MonPoly dedupes on its side);
        // tp 1 is a gap: a bare @ts line carrying the last known ts keeps
        // MonPoly's line-position tp numbering aligned; watermarks ignored.
        assert_eq!(got, "@0 A(7,8)(7,8)(4,2) B(1,2)\n@0\n@5 B(7,8)\n");
    }

    #[test]
    fn ts_regression_is_detected_and_located() {
        let mut per_tp: BTreeMap<usize, (usize, Vec<(String, String)>)> = BTreeMap::new();
        per_tp.insert(0, (0, Vec::new()));
        per_tp.insert(3, (2, Vec::new()));
        per_tp.insert(5, (1, Vec::new()));
        assert_eq!(first_ts_regression(&per_tp), Some((3, 2, 5, 1)));
        per_tp.insert(5, (2, Vec::new()));
        assert_eq!(first_ts_regression(&per_tp), None);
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
        let err = run_with_deadline(sh("sleep 60"), Some(Duration::from_secs(1)))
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
