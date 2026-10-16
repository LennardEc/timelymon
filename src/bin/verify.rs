//! verify — TimelyMon's differential verification harness (developer tool).
//!
//! Runs a formula over a log through TimelyMon under many input schedules and
//! compares every verdict against a VeriMon oracle. A schedule is a cell
//! (`order/timestamps/claims`) plus a seed: the fact order (in-order, reverse,
//! shuffled at segment or tuple granularity, delayed, or the file's own),
//! where each time point's timestamp reaches the monitor (first, with the
//! facts, late, shuffled, or with its ELAPSED claim) and which truthful
//! completeness claims it gets (none, the file's, watermarks, ELAPSED claims,
//! both, or ELAPSED claims with islands). Mismatches produce a per-timepoint
//! missing/spurious diff and a machine-readable JSON report; every failing
//! run leaves its schedule (`--replay-schedule`) and, for the historical
//! shuffles, its order (`--replay-order`).
//!
//! Typical uses:
//!   verify --preset Triangle                          # canonical family, bundled data
//!   verify --formula '(ONCE[0,7] A(a,b)) AND B(b,c)' \
//!          --sig data/Triangle/sig.sig --log data/Triangle/50K50TS.csv
//!   verify --formula @my_formula.mfotl --log my.csv --sig my.sig \
//!          --modes ooo-tuple --runs 20 --seed 42
//!   verify ... --modes as-is,ooo-tuple --timestamps with-facts,late --claims elapsed,islands
//!   verify ... --replay-order verify_reports/<run>.order         # a historical shuffle
//!   verify ... --replay-schedule verify_reports/<run>.schedule   # any recorded schedule
extern crate ooomonitor;
extern crate structopt;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ooomonitor::building_blocks::fast_hash::FastMap as HashMap;
use ooomonitor::parser::formula_syntax_tree::{Constant, Decimal, DecimalOrInf};
use ooomonitor::parser::signature_parser::parse_signature;
use ooomonitor::progress::SourceCounters;
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::verify::cell::parse_list;
use ooomonitor::tools::verify::oracle::{
    apply_unbounded_translation, ensure_oracle, load_oracle, warn_if_vacuous,
};
use ooomonitor::tools::verify::process::RunWatchdog;
use ooomonitor::tools::verify::schedule::{derived_seed, replay_order_len};
use ooomonitor::tools::verify::{
    run_in_process, Cell, ClaimMode, DelayModel, Dimension, InputMode, MonitorFlags, OracleSpec,
    OracleTpBase, Schedule, ScheduleKnobs, StepCadence, Trace, TraceFormat, TraceSource, TsPlacement,
};
use ooomonitor::{check_monitorable, parse_formula};
use structopt::StructOpt;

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

    /// Event log (TimelyMon CSV, or `<due>\t`-prefixed lines, see
    /// --log-format). Defaults to data/<preset>/100K100TS.csv for presets.
    #[structopt(short, long)]
    log: Option<PathBuf>,

    /// How the log's lines are spelled: csv | prefixed (each line behind a
    /// `<due>\t` prefix, stripped with the experiment driver's rule).
    /// Default: prefixed for a `.prefixed` file, csv otherwise.
    #[structopt(long)]
    log_format: Option<String>,

    /// Read only the first N lines of the log (a prefix of an excerpt).
    #[structopt(long)]
    prefix_lines: Option<usize>,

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
    /// cell, run and seed. Any real run here takes milliseconds, so the
    /// default is a hang detector, not a performance gate.
    #[structopt(long, default_value = "600")]
    run_timeout: u64,

    /// MonPoly-format twin of --log, used only to generate the oracle with
    /// VeriMon. Derived by naming convention (<n>K<m>TS.csv -> verimon_<n>K)
    /// when omitted; otherwise the log is converted.
    #[structopt(long)]
    verimon_log: Option<PathBuf>,

    /// The VeriMon binary that generates oracles (default: PATH_TO_VERIMON
    /// in src/tools/paths.rs).
    #[structopt(long)]
    verimon: Option<PathBuf>,

    /// Which tp the converted MonPoly log's first line is: zero (MonPoly
    /// numbers time points by line, so a log starting at tp 0), or min (the
    /// log's smallest tp; for logs numbered by unix second).
    #[structopt(long, default_value = "zero")]
    oracle_tp_base: String,

    /// Comma-separated fact orders: in-order (tp order), reverse, ooo-epoch
    /// (segments shuffled), ooo-tuple (single facts shuffled), delay (single
    /// facts delayed, see --delay-model), as-is (the file's own order).
    #[structopt(short, long, default_value = "in-order,reverse,ooo-epoch,ooo-tuple")]
    modes: String,

    /// Comma-separated timestamp placements: first (every timestamp before
    /// any fact), with-facts, late (up to --ts-lag-max deliveries after the
    /// point's last fact), shuffled (anywhere), with-claim (only with the
    /// point's ELAPSED claim; needs elapsed, both or islands claims).
    #[structopt(long, default_value = "first")]
    timestamps: String,

    /// Comma-separated claim modes, all truthful: none, epoch (the file's
    /// own claims), watermark (whenever the complete prefix grows), elapsed
    /// (once a point is complete), both (elapsed, then watermark), islands
    /// (elapsed after holding points back, leaving islands).
    #[structopt(long, default_value = "epoch")]
    claims: String,

    /// Timely worker threads.
    #[structopt(short, long, default_value = "6")]
    worker: usize,

    /// Repetitions per cell (randomized cells get a fresh derived seed each run).
    #[structopt(short = "n", long, default_value = "1")]
    runs: usize,

    /// Base RNG seed for the randomized cells. Random (and printed) when absent.
    #[structopt(long)]
    seed: Option<u64>,

    /// Replay an exact shuffle order from a `.order` file recorded by a
    /// previous run (cells whose only randomness is the fact order; forces
    /// runs = 1).
    #[structopt(long)]
    replay_order: Option<PathBuf>,

    /// Replay a `.schedule` file recorded by a previous run on the same log:
    /// its cell, seed and every delivery (forces runs = 1).
    #[structopt(long)]
    replay_schedule: Option<PathBuf>,

    /// Directory for reports, recorded orders and schedules, and the oracle cache.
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

    /// How `delay` delays single facts: normal (arrival = tp + round(N(mean,
    /// std))) or sparse (with probability --delay-fraction a fact arrives
    /// U{1..=--delay-bound} after its timestamp; the Nokia disorder).
    #[structopt(long, default_value = "normal")]
    delay_model: String,

    /// Mean tuple delay (in timepoints) for the normal delay model.
    #[structopt(long, default_value = "2.0")]
    delay_mean: f64,

    /// Std deviation of the tuple delay for the normal delay model.
    #[structopt(long, default_value = "5.0")]
    delay_std: f64,

    /// Fraction of facts the sparse delay model delays.
    #[structopt(long, default_value = "0.1")]
    delay_fraction: f64,

    /// Largest delay of the sparse delay model (timestamp units).
    #[structopt(long, default_value = "300")]
    delay_bound: usize,

    /// `late`: the most deliveries a timestamp follows its point's last fact.
    #[structopt(long, default_value = "8")]
    ts_lag_max: usize,

    /// The most deliveries an ELAPSED claim follows its point's completion.
    #[structopt(long, default_value = "0")]
    claim_lag_max: usize,

    /// `islands`: the probability with which a point is held back.
    #[structopt(long, default_value = "0.1")]
    hold_fraction: f64,

    /// `islands`: a held point completes after one up to this many points later.
    #[structopt(long, default_value = "8")]
    hold_span: usize,

    /// Release drain after every claim, as the monitor's stdin loop does:
    /// on | off. Default: off for the historical cells (first/epoch, verify's
    /// historical stepping), on otherwise.
    #[structopt(long)]
    claim_drain: Option<String>,

    /// Performance-only: skip the oracle and verdict comparison entirely,
    /// report timings (VeriMon not needed).
    #[structopt(long)]
    perf_only: bool,

    /// Translate unbounded future intervals ([a,*)) to a finite bound in the
    /// ORACLE formula only: `auto` derives a bound exceeding the log's
    /// timestamp span (sound on a finite trace), or pass an explicit integer.
    #[structopt(long)]
    unbounded_as: Option<String>,

    /// Step the worker once per N fed tuples instead of the default (every
    /// segment, or every 500 tuples for ooo-tuple and delay).
    #[structopt(long)]
    step_batch: Option<usize>,

    /// Route eligible AND / OR / AND-NOT shapes to the merged
    /// TemporalConnective operators in the monitored TimelyMon run (the
    /// VeriMon oracle side is unaffected). Enables fused-vs-oracle
    /// differentials for the merged-operator revival.
    #[structopt(long = "merged-connectives")]
    merged_connectives: bool,

    /// Run the monitor with --tp-eq-ts (the log must have ts = tp; the
    /// timestamps placements are then first and with-facts only).
    #[structopt(long = "tp-eq-ts")]
    tp_eq_ts: bool,

    /// Run the monitor with --eager-neg-since.
    #[structopt(long = "eager-neg-since")]
    eager_neg_since: bool,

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

fn die(msg: &str) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

// ---------------------------------------------------------------------------
// Resolved configuration
// ---------------------------------------------------------------------------

/// A cell to run and the label its seeds derive from: the mode as spelled on
/// the command line for the historical cells (so their old seeds reproduce),
/// the cell key otherwise.
struct CellRun {
    cell: Cell,
    seed_label: String,
}

struct Config {
    formula: String,
    monpoly_formula: String,
    sig: PathBuf,
    source: TraceSource,
    cells: Vec<CellRun>,
    workers: usize,
    runs: usize,
    seed: u64,
    replay_order: Option<PathBuf>,
    replay_schedule: Option<PathBuf>,
    report_dir: PathBuf,
    max_diff_tps: usize,
    max_diff_vals: usize,
    keep_going: bool,
    step_batch: Option<usize>,
    claim_drain: Option<bool>,
    flags: MonitorFlags,
    knobs: ScheduleKnobs,
    strict_multiset: bool,
    oracle: Option<PathBuf>,
    gen_oracle: bool,
    oracle_timeout: u64,
    oracle_base: OracleTpBase,
    run_timeout: u64,
    verimon_log: Option<PathBuf>,
    verimon: PathBuf,
    perf_only: bool,
    unbounded_as: Option<String>,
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
    let format = match &args.log_format {
        Some(f) => TraceFormat::parse(f).unwrap_or_else(|| die(&format!("unknown --log-format {f}; csv or prefixed"))),
        None => TraceFormat::for_path(&log),
    };
    let source = TraceSource { path: log.clone(), format, prefix_lines: args.prefix_lines };

    let flags = MonitorFlags {
        tp_eq_ts: args.tp_eq_ts,
        eager_neg_since: args.eager_neg_since,
        merged_connectives: args.merged_connectives,
    };
    let cells = resolve_cells(&args.modes, &args.timestamps, &args.claims, flags.tp_eq_ts);
    if cells.is_empty() {
        die("no valid cell in --modes x --timestamps x --claims");
    }

    let seed = args.seed.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    });
    if args.replay_order.is_some() && args.replay_schedule.is_some() {
        die("--replay-order and --replay-schedule are mutually exclusive");
    }
    let runs = if args.replay_order.is_some() || args.replay_schedule.is_some() { 1 } else { args.runs };

    // The oracle needs VeriMon's own log format; derive the conventional
    // sibling (<n>K<m>TS.csv -> verimon_<n>K) when not given explicitly.
    let verimon_log = args.verimon_log.clone().or_else(|| {
        if args.prefix_lines.is_some() || format != TraceFormat::Csv {
            return None;
        }
        let name = log.file_name()?.to_string_lossy().to_string();
        let k = name.find('K')?;
        if !name.ends_with("TS.csv") {
            return None;
        }
        let candidate = log.with_file_name(format!("verimon_{}K", &name[..k]));
        candidate.exists().then_some(candidate)
    });

    let delay = match args.delay_model.trim() {
        "normal" => DelayModel::Normal { mean: args.delay_mean, std: args.delay_std },
        "sparse" => DelayModel::Sparse { fraction: args.delay_fraction, bound: args.delay_bound.max(1) },
        other => die(&format!("unknown --delay-model {other}; normal or sparse")),
    };
    let claim_drain = args.claim_drain.as_deref().map(|s| match s.trim() {
        "on" => true,
        "off" => false,
        other => die(&format!("--claim-drain takes on or off, not {other}")),
    });
    let oracle_base = OracleTpBase::parse(&args.oracle_tp_base)
        .unwrap_or_else(|| die(&format!("unknown --oracle-tp-base {}; zero or min", args.oracle_tp_base)));

    Config {
        formula,
        monpoly_formula,
        sig,
        source,
        cells,
        workers: args.worker,
        runs,
        seed,
        replay_order: args.replay_order,
        replay_schedule: args.replay_schedule,
        report_dir: args.report_dir,
        max_diff_tps: args.max_diff_tps,
        max_diff_vals: args.max_diff_vals,
        keep_going: args.keep_going,
        step_batch: args.step_batch,
        claim_drain,
        flags,
        knobs: ScheduleKnobs {
            delay,
            ts_lag_max: args.ts_lag_max,
            claim_lag_max: args.claim_lag_max,
            hold_fraction: args.hold_fraction,
            hold_span: args.hold_span,
        },
        strict_multiset: args.strict_multiset,
        oracle: args.oracle,
        gen_oracle: args.gen_oracle,
        oracle_timeout: args.oracle_timeout,
        oracle_base,
        run_timeout: args.run_timeout,
        verimon_log,
        verimon: args.verimon.unwrap_or_else(|| PathBuf::from(PATH_TO_VERIMON)),
        perf_only: args.perf_only,
        unbounded_as: args.unbounded_as,
    }
}

/// modes x timestamps x claims, modes outermost, invalid cells left out with
/// a note. Under --tp-eq-ts the facts carry ts = tp, so only the placements
/// first and with-facts remain.
fn resolve_cells(modes: &str, timestamps: &str, claims: &str, tp_eq_ts: bool) -> Vec<CellRun> {
    let placements = parse_list::<TsPlacement>(timestamps).unwrap_or_else(|e| die(&format!("--timestamps: {e}")));
    let claim_modes = parse_list::<ClaimMode>(claims).unwrap_or_else(|e| die(&format!("--claims: {e}")));
    let mut cells = Vec::new();
    let mut skipped = Vec::new();
    for spelled in modes.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let order = InputMode::parse(spelled)
            .unwrap_or_else(|| die(&format!("unknown mode {spelled}; see --help for the list")));
        for &placement in &placements {
            for &claims in &claim_modes {
                let cell = Cell { order, placement, claims };
                let collapsed = tp_eq_ts && !matches!(placement, TsPlacement::First | TsPlacement::WithFacts);
                if !cell.is_valid() || collapsed {
                    skipped.push(cell.key());
                    continue;
                }
                let seed_label = if cell.is_legacy() { spelled.to_string() } else { cell.key() };
                cells.push(CellRun { cell, seed_label });
            }
        }
    }
    if !skipped.is_empty() {
        println!(
            "note: {} cell(s) left out ({}): {}",
            skipped.len(),
            if tp_eq_ts { "invalid, or a placement --tp-eq-ts collapses" } else { "invalid" },
            skipped.join(", ")
        );
    }
    cells
}

// ---------------------------------------------------------------------------
// Diff engine: per-timepoint SET comparison (MFOTL relations are sets;
// duplicate input fact lines legitimately yield duplicate verdict copies in
// the dataflow, which must not read as spurious), structured for
// investigation instead of a bare boolean.
// ---------------------------------------------------------------------------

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
    /// The cell's key.
    cell: String,
    run: usize,
    seed: Option<u64>,
    order_file: Option<String>,
    schedule_file: Option<String>,
    pass: bool,
    elapsed_s: f64,
    tuples: usize,
    duplicates: usize,
    timepoints: usize,
    expected_timepoints: usize,
    /// The monitor's source guard; not clean = the schedule was not truthful,
    /// a verify bug.
    guard: SourceCounters,
    island_claims: usize,
    diffs: Vec<TpDiff>,
}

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
        "  [{status}] {}#{}{}  {:.3}s  tps {} tuples {}{}{}",
        report.cell,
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
        if report.guard.is_clean() {
            String::new()
        } else {
            format!("  GUARD {:?} (untruthful schedule: a verify bug)", report.guard)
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
        if let Some(f) = &report.schedule_file {
            println!("     replay: --replay-schedule {f} (with the same --log, --sig and flags)");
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

fn json_opt(s: &Option<String>) -> String {
    match s {
        Some(f) => format!("\"{}\"", json_escape(f)),
        None => "null".to_string(),
    }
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
    j.push_str(&format!("  \"log\": \"{}\",\n", json_escape(&cfg.source.describe())));
    j.push_str(&format!(
        "  \"oracle\": \"{}\",\n",
        json_escape(&oracle_path.to_string_lossy())
    ));
    j.push_str(&format!("  \"flags\": \"{}\",\n", cfg.flags.label()));
    j.push_str(&format!("  \"knobs\": \"{}\",\n", json_escape(&format!("{:?}", cfg.knobs))));
    j.push_str(&format!("  \"workers\": {},\n", cfg.workers));
    j.push_str(&format!("  \"base_seed\": {},\n", cfg.seed));
    j.push_str("  \"runs\": [\n");
    for (i, r) in reports.iter().enumerate() {
        j.push_str("    {\n");
        j.push_str(&format!("      \"mode\": \"{}\",\n", json_escape(&r.cell)));
        j.push_str(&format!("      \"run\": {},\n", r.run));
        match r.seed {
            Some(s) => j.push_str(&format!("      \"seed\": {s},\n")),
            None => j.push_str("      \"seed\": null,\n"),
        }
        j.push_str(&format!("      \"order_file\": {},\n", json_opt(&r.order_file)));
        j.push_str(&format!("      \"schedule_file\": {},\n", json_opt(&r.schedule_file)));
        j.push_str(&format!("      \"pass\": {},\n", r.pass));
        j.push_str(&format!("      \"elapsed_s\": {},\n", r.elapsed_s));
        j.push_str(&format!("      \"tuples\": {},\n", r.tuples));
        j.push_str(&format!("      \"duplicates\": {},\n", r.duplicates));
        j.push_str(&format!("      \"timepoints\": {},\n", r.timepoints));
        j.push_str(&format!(
            "      \"expected_timepoints\": {},\n",
            r.expected_timepoints
        ));
        let g = &r.guard;
        j.push_str(&format!(
            "      \"guard\": {{\"ignored_watermarks\": {}, \"dropped_facts\": {}, \"malformed_facts\": {}, \
             \"ts_violations\": {}, \"tp_ts_mismatches\": {}, \"tp_ts_claim_mismatches\": {}}},\n",
            g.ignored_watermarks, g.dropped_facts, g.malformed_facts, g.ts_violations, g.tp_ts_mismatches,
            g.tp_ts_claim_mismatches
        ));
        j.push_str(&format!("      \"island_claims\": {},\n", r.island_claims));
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

// ---------------------------------------------------------------------------
// Main: run the cell × runs matrix, collect, report, exit nonzero on failure.
// ---------------------------------------------------------------------------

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

    let mut cfg = resolve_config(ProgArgs::from_args());
    let sig_preds = parse_signature(cfg.sig.to_string_lossy().to_string()).unwrap_or_default();
    let trace = Arc::new(Trace::read(&cfg.source, &sig_preds).unwrap_or_else(|e| die(&e)));
    if cfg.flags.tp_eq_ts && !trace.is_tp_eq_ts() {
        die(&format!("--tp-eq-ts needs a log whose every timestamp equals its tp, which {} is not", cfg.source.describe()));
    }
    cfg.monpoly_formula = apply_unbounded_translation(&cfg.monpoly_formula, cfg.unbounded_as.as_deref(), &trace)
        .unwrap_or_else(|e| die(&e));
    // P6 gate: cfg.formula is the exact string later run; reject it here
    // (die = clean stderr + exit 2) instead of panicking inside the timely
    // worker mid-matrix.
    if let Err(reason) = check_monitorable(&parse_formula(&cfg.formula)) {
        die(&format!("formula is not monitorable: {reason}"));
    }
    fs::create_dir_all(&cfg.report_dir)
        .unwrap_or_else(|e| die(&format!("cannot create {}: {e}", cfg.report_dir.display())));

    // A recorded schedule fixes the cell, the seed and every delivery.
    let replayed = cfg.replay_schedule.as_ref().map(|p| Schedule::read(&trace, p).unwrap_or_else(|e| die(&e)));
    if let Some(s) = &replayed {
        let cell = *s.cell();
        cfg.cells = vec![CellRun { cell, seed_label: cell.key() }];
    }
    let replay = cfg.replay_order.as_ref().map(read_order_file);
    if let Some(order) = &replay {
        let randomized: Vec<&CellRun> = cfg.cells.iter().filter(|c| c.cell.is_randomized()).collect();
        if randomized.len() != 1 {
            die("--replay-order needs exactly one randomized mode (ooo-epoch, ooo-tuple or delay) in --modes");
        }
        let cell = randomized[0].cell;
        if !cell.is_order_only_randomized() {
            die(&format!(
                "--replay-order replays a fact order only, but cell {} draws more than that; \
                 replay its .schedule with --replay-schedule",
                cell.key()
            ));
        }
        let want = replay_order_len(&trace, cell.order).unwrap();
        if order.len() != want {
            die(&format!(
                "replay order length {} does not match input length {want} — \
                 wrong log or wrong mode for this order file",
                order.len()
            ));
        }
    }

    println!("formula:  {}", cfg.formula);
    if cfg.monpoly_formula != cfg.formula {
        println!("oracle formula: {}", cfg.monpoly_formula);
    }
    println!("sig:      {}", cfg.sig.display());
    println!("log:      {}", cfg.source.describe());
    println!(
        "cells:    {} ({})   workers: {}   runs: {}   base seed: {}   flags: {}",
        cfg.cells.len(),
        cfg.cells.iter().map(|c| c.cell.key()).collect::<Vec<_>>().join(","),
        cfg.workers,
        cfg.runs,
        cfg.seed,
        cfg.flags.label()
    );

    let (oracle_path, expected) = if cfg.perf_only {
        println!("perf-only: skipping oracle and verdict comparison\n");
        (PathBuf::from("<perf-only>"), HashMap::default())
    } else {
        let spec = OracleSpec {
            monpoly_formula: &cfg.monpoly_formula,
            sig: &cfg.sig,
            trace: &trace,
            verimon_log: cfg.verimon_log.as_deref(),
            verimon: &cfg.verimon,
            report_dir: &cfg.report_dir,
            regenerate: cfg.gen_oracle,
            timeout: (cfg.oracle_timeout > 0).then(|| Duration::from_secs(cfg.oracle_timeout)),
            base: cfg.oracle_base,
        };
        let p = ensure_oracle(&spec, cfg.oracle.as_deref()).unwrap_or_else(|e| die(&e));
        let e = load_oracle(&p, cfg.oracle_base, &trace);
        let tuples: usize = e.values().map(|v| v.len()).sum();
        println!("oracle:   {} timepoints, {} tuples\n", e.len(), tuples);
        warn_if_vacuous(&e);
        (p, e)
    };

    let stamp = format!(
        "{}_{}",
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(),
        std::process::id()
    );
    let mut reports: Vec<RunReport> = Vec::new();
    let mut all_pass = true;

    'matrix: for CellRun { cell, seed_label } in &cfg.cells {
        let defaults = StepCadence::default_for(cell);
        let cadence = StepCadence {
            batch: cfg.step_batch.unwrap_or(defaults.batch),
            drain_after_claim: cfg.claim_drain.unwrap_or(defaults.drain_after_claim),
        };
        for run in 0..cfg.runs {
            let (schedule, order, seed) = match &replayed {
                Some(s) => (s.clone(), None, Some(s.seed())),
                None => {
                    let seed = cell.is_randomized().then(|| derived_seed(cfg.seed, seed_label, run));
                    let replay_here = replay.as_deref().filter(|_| cell.is_randomized());
                    let (s, order) = Schedule::build(&trace, cell, &cfg.knobs, seed.unwrap_or(0), replay_here);
                    (s, order, seed)
                }
            };
            let island_claims = schedule.stats().island_claims;
            let schedule = Arc::new(schedule);
            // NAMED binding: `let _ =` would disarm it before the run.
            let captured = {
                let _watchdog = RunWatchdog::arm(
                    (cfg.run_timeout > 0).then(|| Duration::from_secs(cfg.run_timeout)),
                    format!(
                        "run timed out: cell {} run {run} produced no result within {}s on {} \
                         worker(s). The monitor is not making progress; aborting so this reports \
                         as a crash rather than a silent hang.\n\
                         reproduce: --modes {} --timestamps {} --claims {} --runs {} --seed {} --worker {}\n\
                         raise or disable with --run-timeout <secs> (0 = no limit)",
                        cell.key(),
                        cfg.run_timeout,
                        cfg.workers,
                        cell.order.key(),
                        cell.placement.key(),
                        cell.claims.key(),
                        run + 1,
                        cfg.seed,
                        cfg.workers
                    ),
                );
                run_in_process(
                    &cfg.formula,
                    &cfg.flags,
                    &cfg.sig,
                    trace.clone(),
                    schedule.clone(),
                    cfg.workers,
                    &cadence,
                )
            };

            let mut tuples = 0;
            let mut actual: HashMap<usize, Vec<Vec<Constant>>> = HashMap::default();
            for (tp, val) in captured.verdicts() {
                tuples += 1;
                actual.entry(tp).or_insert_with(Vec::new).push(val.clone());
            }
            // Self-consistency: how many emissions REPEATED a (tp, valuation)
            // this run already emitted. `counts` deliberately dedupes when
            // diffing against the oracle, because MFOTL relations are sets and
            // a trace with duplicate fact lines legitimately yields duplicate
            // verdicts, so a blanket multiset comparison would fail on the soak
            // traces. That dedup also hides the failure mode of a settled-set
            // release: an erosion or released-set error re-emits a position,
            // and with an aggregation the repeat can carry a DIFFERENT z at the
            // same key. Counting the excess makes it visible without changing
            // what counts as a set difference.
            let duplicates: usize = actual
                .values()
                .map(|vals| {
                    let mut seen: HashMap<Vec<Constant>, ()> = HashMap::default();
                    vals.iter()
                        .filter(|v| seen.insert(v.iter().map(norm_cst).collect(), ()).is_some())
                        .count()
                })
                .sum();

            let diffs = if cfg.perf_only {
                Vec::new()
            } else {
                diff_results(&actual, &expected, cfg.max_diff_vals)
            };
            // Duplicates are a SELF-consistency property, not a set difference,
            // so they never enter the oracle diff; under --strict-multiset they
            // fail the run on their own. A dirty source guard means the
            // schedule was not truthful.
            let pass = diffs.is_empty()
                && !(cfg.strict_multiset && duplicates > 0)
                && captured.counters.is_clean();

            let (order_file, schedule_file) = if pass {
                (None, None)
            } else {
                let base = format!("{stamp}_{}_run{run}", cell.key().replace('/', "_"));
                // A .order file replays a cell whose only randomness is the fact order.
                let order_file = order.filter(|_| cell.is_order_only_randomized()).map(|o| {
                    let p = cfg.report_dir.join(format!("{base}.order"));
                    let _ = fs::write(&p, format!("{:?}", o));
                    p.to_string_lossy().to_string()
                });
                let p = cfg.report_dir.join(format!("{base}.schedule"));
                let schedule_file = match schedule.write(&trace, &p) {
                    Ok(()) => Some(p.to_string_lossy().to_string()),
                    Err(e) => {
                        eprintln!("warning: cannot write {}: {e}", p.display());
                        None
                    }
                };
                (order_file, schedule_file)
            };

            let report = RunReport {
                cell: cell.key(),
                run,
                seed,
                order_file,
                schedule_file,
                pass,
                elapsed_s: captured.elapsed_s,
                tuples,
                duplicates,
                timepoints: actual.len(),
                expected_timepoints: expected.len(),
                guard: captured.counters,
                island_claims,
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

    // per-cell timing summary (median), the piece large-scale perf runs read
    println!();
    for CellRun { cell, .. } in &cfg.cells {
        let key = cell.key();
        let mut times: Vec<f64> = reports
            .iter()
            .filter(|r| r.cell == key)
            .map(|r| r.elapsed_s)
            .collect();
        if times.is_empty() {
            continue;
        }
        times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = times[times.len() / 2];
        println!(
            "  {key}: median {median:.3}s over {} run(s) (min {:.3}s max {:.3}s)",
            times.len(),
            times.first().unwrap(),
            times.last().unwrap()
        );
    }

    let passed = reports.iter().filter(|r| r.pass).count();
    println!("\n{passed}/{} runs passed — report: {}", reports.len(), json_path.display());
    std::process::exit(if all_pass { 0 } else { 1 });
}
