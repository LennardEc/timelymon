//! verify — TimelyMon's differential verification harness (developer tool).
//!
//! Runs formulas over traces through TimelyMon under many input schedules,
//! each run in a child process, and checks every run: its verdict multiset
//! against VeriMon (by set; on a trace that leaves time points without a
//! timestamp, the verdicts VeriMon gives on every completion; under
//! --tp-eq-ts, on the trace the flag monitors, every time point from the
//! first to the last fact with its number as timestamp) and against the
//! reference run of its flag set (permutation invariance, by multiset), no
//! verdict after its time point was SETTLED, a clean source guard, and how
//! the process ended (a panic, an abort or a hang is a recorded result). A
//! schedule is a cell (`order/timestamps/claims`) plus a seed: the fact
//! order (in-order,
//! reverse, shuffled at segment or tuple granularity, delayed, or the file's
//! own), where each time point's timestamp reaches the monitor (first, with
//! the facts, late or shuffled) and which truthful completeness claims it
//! gets (none, the file's, watermarks, ELAPSED claims for every time point,
//! those without a timestamp too, both, or ELAPSED claims that hold some
//! time points back and so leave live stretches below settled ones,
//! `islands`). Every schedule runs at 1, 2, 4 and 6 workers by default.
//! Against the ledger (data/Regression/verify_ledger.tsv), a one-worker cell
//! is judged by equality (the digest of its verdict multisets and its failure
//! counts); the multi-worker cells, whose scheduling cannot be seeded, by
//! their failure rate.
//!
//! Typical uses:
//!   verify --operator once_finite                    # every matrix entry of a builder
//!   verify --entry once-1,nsince-2 --sample 20       # entries, 20 sampled cells
//!   verify --formula '(ONCE[0,7] A(a,b)) AND B(b,c)' --sig data/Triangle/sig.sig --log my.csv
//!   verify ... --modes ooo-tuple --runs 20 --worker 1       # verify's historical matrix
//!   verify ... --replay-schedule verify_reports/<run>.schedule --workers 4 --mw-runs 8
//!   verify ... --replay-order verify_reports/<run>.order --modes ooo-tuple
//!   verify --operator neg_since --record-ledger --ledger-commit <sha>
extern crate ooomonitor;
extern crate structopt;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ooomonitor::parser::signature_parser::parse_signature;
use ooomonitor::tools::claims::json_str;
use ooomonitor::tools::external_inputs::InputRef;
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::seed::SeedBase;
use ooomonitor::tools::stable_hash::Fnv1a;
use ooomonitor::tools::verify::cell::parse_list;
use ooomonitor::tools::verify::check::ExitClass;
use ooomonitor::tools::verify::child::{ChildJob, ChildPool, ChildResult, ChildRunner, PoolJob};
use ooomonitor::tools::verify::ledger::{CellVerdict, Expectation, Ledger, LedgerKey};
use ooomonitor::tools::verify::oracle::{
    apply_unbounded_translation, warn_if_vacuous, CertainVerdicts, Completions, IntervalHorizon, VeriMonOracle, VeriMonStatus,
};
use ooomonitor::tools::verify::plan::{sample_cells, PlanCell, PlanDims, PlannedRun, Repeats, RunPlan, Subject};
use ooomonitor::tools::verify::process::RunWatchdog;
use ooomonitor::tools::verify::report::{
    write_cells_tsv, write_report_json, write_runs_tsv, CellRow, JsonValue, Oracles, ReferenceRun, ReportMeta, RunRow,
};
use ooomonitor::tools::verify::schedule::{read_order_file, replay_order_len};
use ooomonitor::tools::verify::{
    Cell, ClaimMode, DelayModel, Dimension, InputMode, MonitorFlags, OracleChoice, OracleMode, OracleSpec,
    OracleTpBase, OracleUse, Schedule, ScheduleKnobs, StepCadence, Trace, TraceFormat, TraceSource, TsPlacement,
};
use ooomonitor::tools::verify_matrix::{entry, select, Builder};
use ooomonitor::{check_monitorable, parse_formula};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(
    name = "verify",
    about = "Differential and permutation verification of TimelyMon under out-of-order input"
)]
pub struct ProgArgs {
    /// Formula in TimelyMon MFOTL syntax; `@path` reads it from a file.
    /// Mutually exclusive with --preset, --operator and --entry.
    #[structopt(short, long)]
    formula: Option<String>,

    /// Formula in MonPoly/VeriMon syntax for the oracle when it must differ
    /// from --formula. `@path` reads a file. Defaults to --formula.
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

    /// Operator builders whose matrix entries run (src/tools/verify_matrix.rs):
    /// comma-separated names (once_finite, neg_since, until_agg, ...), a
    /// prefix with `*` (since_*), or `all`.
    #[structopt(long)]
    operator: Option<String>,

    /// Matrix entries by id (comma-separated), e.g. once-1,nsince-2.
    #[structopt(long)]
    entry: Option<String>,

    /// Signature file. Defaults to data/<preset>/sig.sig for presets.
    #[structopt(short, long)]
    sig: Option<PathBuf>,

    /// Event log (TimelyMon CSV, or `<due>\t`-prefixed lines, see
    /// --log-format). Defaults to data/<preset>/100K100TS.csv for presets.
    #[structopt(short, long)]
    log: Option<PathBuf>,

    /// How the log's lines are spelled: csv | prefixed. Default: prefixed for
    /// a `.prefixed` file, csv otherwise.
    #[structopt(long)]
    log_format: Option<String>,

    /// Read only the first N lines of the log (a prefix of an excerpt).
    #[structopt(long)]
    prefix_lines: Option<usize>,

    /// The oracles: auto (permutation invariance, plus VeriMon when the trace
    /// has at most --oracle-max-facts facts, the entry allows it and the
    /// binary exists), verimon, invariance, both, none. Default: auto; for
    /// verify's historical invocation (only --modes given) verimon.
    #[structopt(long)]
    oracle: Option<String>,

    /// `auto` uses VeriMon only up to this many facts.
    #[structopt(long, default_value = "50000")]
    oracle_max_facts: usize,

    /// VeriMon runs once per completion of a trace that leaves time points
    /// without a timestamp (each such time point given every timestamp its
    /// neighbours allow, in all combinations; before the first and after the
    /// last timestamp only as far as differences up to the formula's largest
    /// interval bound reach, when every interval has one); the expected
    /// verdicts are those every completion has. To a trace with more
    /// completions VeriMon does not apply: its runs are reported "VeriMon not
    /// applicable" and checked by invariance only (--oracle verimon and both
    /// refuse it).
    #[structopt(long, default_value = "64")]
    oracle_max_completions: usize,

    /// A pre-computed VeriMon output file instead of running VeriMon. One
    /// output is one completion: on a trace that leaves time points without a
    /// timestamp the file is refused unless --oracle-file-is-certain.
    #[structopt(long)]
    oracle_file: Option<PathBuf>,

    /// The --oracle-file holds exactly the verdicts every completion of the
    /// trace agrees on.
    #[structopt(long)]
    oracle_file_is_certain: bool,

    /// Force oracle regeneration even if a cached one exists.
    #[structopt(long)]
    gen_oracle: bool,

    /// Wall-clock limit, in seconds, on the VeriMon run that generates an
    /// oracle; 0 disables it.
    #[structopt(long, default_value = "600")]
    oracle_timeout: u64,

    /// Wall-clock limit, in seconds, on a single run (its child process is
    /// killed and the run recorded as a timeout); 0 disables it.
    #[structopt(long, default_value = "600")]
    run_timeout: u64,

    /// MonPoly-format twin of --log for the oracle (derived by naming
    /// convention <n>K<m>TS.csv -> verimon_<n>K when omitted; otherwise the
    /// log is converted).
    #[structopt(long)]
    verimon_log: Option<PathBuf>,

    /// The VeriMon binary (default: PATH_TO_VERIMON in src/tools/paths.rs).
    #[structopt(long)]
    verimon: Option<PathBuf>,

    /// Which tp the converted MonPoly log's first line is: zero, or min (the
    /// log's smallest tp; for logs numbered by unix second).
    #[structopt(long, default_value = "zero")]
    oracle_tp_base: String,

    /// Fact orders: in-order, reverse, ooo-epoch, ooo-tuple, delay, as-is.
    /// Given alone, verify runs its historical matrix (timestamps first, the
    /// file's claims, every cell --runs times, VeriMon). Default: all.
    #[structopt(short, long)]
    modes: Option<String>,

    /// Timestamp placements: first, with-facts, late, shuffled.
    /// Default: all (first when only --modes is given).
    #[structopt(long)]
    timestamps: Option<String>,

    /// Claim modes, all truthful: none, epoch, watermark, elapsed, both,
    /// islands. Default: all (epoch when only --modes is given).
    #[structopt(long)]
    claims: Option<String>,

    /// Worker counts (comma-separated). Default 1,2,4,6.
    #[structopt(long)]
    workers: Option<String>,

    /// One worker count (verify's historical flag): the same as --workers N.
    #[structopt(short, long)]
    worker: Option<usize>,

    /// Seeds per randomized cell (deterministic cells run one schedule); for
    /// the historical matrix, runs of every cell.
    #[structopt(short = "n", long, default_value = "1")]
    runs: usize,

    /// Repetitions of every schedule at each worker count above one.
    #[structopt(long, default_value = "3")]
    mw_runs: usize,

    /// Keep K cells, drawn with the base seed (the reference and the stream
    /// shape are always kept).
    #[structopt(long)]
    sample: Option<usize>,

    /// Refuse a plan with more runs unless --sample is given.
    #[structopt(long, default_value = "20000")]
    max_runs: usize,

    /// Child runs at a time.
    #[structopt(long, default_value = "1")]
    jobs: usize,

    /// Run in this process instead of child processes (for debugging a single
    /// run; a panic or hang ends verify).
    #[structopt(long)]
    in_process: bool,

    /// Base seed (a decimal or 0x-hex integer, or `random` for the clock,
    /// printed). Default 1.
    #[structopt(long, default_value = "1")]
    seed: String,

    /// Replay a `.order` file of a previous run (cells whose only randomness
    /// is the fact order).
    #[structopt(long)]
    replay_order: Option<PathBuf>,

    /// Replay a `.schedule` file recorded on the same log, at every --workers
    /// count (--mw-runs times above one worker).
    #[structopt(long)]
    replay_schedule: Option<PathBuf>,

    /// Directory for reports, failing runs' schedules and stderr, and the
    /// oracle cache.
    #[structopt(long, default_value = "verify_reports")]
    report_dir: PathBuf,

    /// The ledger (v2) of recorded cells: one-worker verdict digests and
    /// failure counts, multi-worker failure rates.
    #[structopt(long, default_value = "data/Regression/verify_ledger.tsv")]
    ledger: PathBuf,

    /// Rewrite the ledger rows of the cells just run (needs --ledger-commit
    /// and --operator or --entry).
    #[structopt(long)]
    record_ledger: bool,

    /// The commit the recorded rows describe.
    #[structopt(long)]
    ledger_commit: Option<String>,

    /// Mismatching verdicts shown per failed run (all in the JSON report).
    #[structopt(long, default_value = "10")]
    max_diff_tps: usize,

    /// Mismatching verdicts shown per time point of a failed run.
    #[structopt(long, default_value = "10")]
    max_diff_vals: usize,

    /// Keep running after a failure (the default except for the historical
    /// matrix).
    #[structopt(short, long)]
    keep_going: bool,

    /// How `delay` delays single facts: normal or sparse (the Nokia disorder).
    #[structopt(long, default_value = "normal")]
    delay_model: String,

    #[structopt(long, default_value = "2.0")]
    delay_mean: f64,

    #[structopt(long, default_value = "5.0")]
    delay_std: f64,

    #[structopt(long, default_value = "0.1")]
    delay_fraction: f64,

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

    /// Release drain after every claim: on | off. Default: off for the
    /// historical cells (first/epoch), on otherwise.
    #[structopt(long)]
    claim_drain: Option<String>,

    /// Skip the oracles (the same as --oracle none).
    #[structopt(long)]
    perf_only: bool,

    /// Translate unbounded future intervals ([a,*)) in the ORACLE formula:
    /// `auto` or an integer bound.
    #[structopt(long)]
    unbounded_as: Option<String>,

    /// Step the worker once per N fed facts (default: every delivery, or
    /// every 500 facts for ooo-tuple and delay).
    #[structopt(long)]
    step_batch: Option<usize>,

    /// Route eligible AND / OR / AND-NOT shapes to the merged connectives.
    #[structopt(long = "merged-connectives")]
    merged_connectives: bool,

    /// Run the monitor with --tp-eq-ts. VeriMon then runs on the trace the
    /// flag monitors, every time point from the first to the last fact with
    /// its number as timestamp (the empty ones included), and the reference
    /// run uses the flag too. The log's given timestamps must equal their
    /// time points, and no claim of it may name a time point outside its
    /// facts'.
    #[structopt(long = "tp-eq-ts")]
    tp_eq_ts: bool,

    /// Run the monitor with --eager-neg-since.
    #[structopt(long = "eager-neg-since")]
    eager_neg_since: bool,

    /// Fail a run that emits the same (timepoint, valuation) more than once.
    /// Recorded in every ledger row; a row recorded with the other setting
    /// cannot judge a cell, and verify refuses to run against it.
    #[structopt(long = "strict-multiset")]
    strict_multiset: bool,

    /// The step must not change verdicts: a one-worker cell whose recorded
    /// failure is gone (FIXED) fails too.
    #[structopt(long = "expect-unchanged")]
    expect_unchanged: bool,

    /// A verdict for a time point the run's output had already SETTLED: fail
    /// (fails the run) or note (counted and shown). Default: fail; note for
    /// verify's historical matrix (only --modes given), which never checked it.
    #[structopt(long)]
    settled_check: Option<String>,

    #[structopt(long, hidden = true)]
    child_cell: Option<String>,

    #[structopt(long, hidden = true)]
    child_workers: Option<usize>,

    #[structopt(long, hidden = true)]
    child_seed: Option<u64>,

    #[structopt(long, hidden = true)]
    child_out: Option<PathBuf>,

    /// Test hook: the child aborts before it runs (given to the parent: every
    /// child except the reference's).
    #[structopt(long, hidden = true)]
    child_abort_for_test: bool,

    /// Test hook: the reference run's child aborts before it runs.
    #[structopt(long, hidden = true)]
    reference_abort_for_test: bool,
}

// ---------------------------------------------------------------------------
// Presets and small helpers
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

/// Setup and usage errors: exit 2.
fn die(msg: &str) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2);
}

fn now_stamp() -> String {
    format!("{}_{}", SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis(), std::process::id())
}

fn has_unbounded_future(formula: &str) -> bool {
    formula.contains('*') && (formula.contains("UNTIL") || formula.contains("EVENTUALLY"))
}

/// The worker-panic escalation of the timelymon binary (Bug 8): a dead timely
/// worker wedges the survivors into a permanent hang; abort instead.
fn install_worker_panic_abort() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        let is_worker = std::thread::current().name().map_or(false, |n| n.starts_with("timely:work"));
        if is_worker {
            std::process::abort();
        }
    }));
}

fn knobs_of(args: &ProgArgs) -> ScheduleKnobs {
    let delay = match args.delay_model.trim() {
        "normal" => DelayModel::Normal { mean: args.delay_mean, std: args.delay_std },
        "sparse" => DelayModel::Sparse { fraction: args.delay_fraction, bound: args.delay_bound.max(1) },
        other => die(&format!("unknown --delay-model {other}; normal or sparse")),
    };
    ScheduleKnobs {
        delay,
        ts_lag_max: args.ts_lag_max,
        claim_lag_max: args.claim_lag_max,
        hold_fraction: args.hold_fraction,
        hold_span: args.hold_span,
    }
}

fn flags_of(args: &ProgArgs) -> MonitorFlags {
    if args.tp_eq_ts && args.merged_connectives {
        die("--merged-connectives cannot be combined with --tp-eq-ts: the merged connectives read one time point per \
             time message, and under --tp-eq-ts a time message names a range of them");
    }
    MonitorFlags {
        tp_eq_ts: args.tp_eq_ts,
        eager_neg_since: args.eager_neg_since,
        merged_connectives: args.merged_connectives,
    }
}

fn claim_drain_of(args: &ProgArgs) -> Option<bool> {
    args.claim_drain.as_deref().map(|s| match s.trim() {
        "on" => true,
        "off" => false,
        other => die(&format!("--claim-drain takes on or off, not {other}")),
    })
}

fn source_of(args: &ProgArgs, log: PathBuf) -> TraceSource {
    let format = match &args.log_format {
        Some(f) => TraceFormat::parse(f).unwrap_or_else(|| die(&format!("unknown --log-format {f}; csv or prefixed"))),
        None => TraceFormat::for_path(&log),
    };
    TraceSource { path: log, format, prefix_lines: args.prefix_lines }
}

// ---------------------------------------------------------------------------
// The child: one run, reported through a record file.
// ---------------------------------------------------------------------------

fn child_main(args: ProgArgs) -> ! {
    let need = |what: &str| -> ! { die(&format!("child run without {what}")) };
    let cell = Cell::parse(args.child_cell.as_deref().unwrap_or_else(|| need("--child-cell"))).unwrap_or_else(|e| die(&e));
    let out = args.child_out.clone().unwrap_or_else(|| need("--child-out"));
    let job = ChildJob {
        formula: load_formula_arg(args.formula.as_deref().unwrap_or_else(|| need("--formula"))),
        sig: args.sig.clone().unwrap_or_else(|| need("--sig")),
        source: source_of(&args, args.log.clone().unwrap_or_else(|| need("--log"))),
        flags: flags_of(&args),
        knobs: knobs_of(&args),
        cadence: StepCadence {
            batch: args.step_batch.unwrap_or_else(|| need("--step-batch")),
            drain_after_claim: claim_drain_of(&args).unwrap_or_else(|| need("--claim-drain")),
        },
        replay_order: args.replay_order.clone(),
        replay_schedule: args.replay_schedule.clone(),
        cell,
        workers: args.child_workers.unwrap_or_else(|| need("--child-workers")),
        seed: args.child_seed.unwrap_or_else(|| need("--child-seed")),
    };
    if args.child_abort_for_test {
        std::process::abort();
    }
    let record = job.run().unwrap_or_else(|e| die(&e));
    record.write(&out).unwrap_or_else(|e| die(&format!("cannot write {}: {e}", out.display())));
    std::process::exit(0);
}

// ---------------------------------------------------------------------------
// The parent: subjects, plan, runs, reports.
// ---------------------------------------------------------------------------

/// A subject ready to run: its trace, oracles, the formula file children
/// read, and per flag set its VeriMon oracle and reference run.
struct Prepared {
    subject: Subject,
    trace: Arc<Trace>,
    oracles: OracleUse,
    /// Indexed like `subject.flag_sets`.
    flag_sets: Vec<FlagSetOracles>,
    formula_file: PathBuf,
}

/// What one flag set's runs are judged against: VeriMon on the trace that
/// flag set monitors, and the reference run under it. `--tp-eq-ts` monitors
/// its own trace: every time point from the first to the last fact has its
/// number as timestamp (`Completions::identity`), where without the flag a
/// time point without a timestamp takes every one it can (`Completions::of`).
struct FlagSetOracles {
    verimon: Option<VeriMonOracle>,
    reference: ReferenceRun,
}



/// The matrix entries an invocation selected, and the ids skipped for absent inputs.
struct Selection {
    subjects: Vec<Subject>,
    skipped: Vec<String>,
}

/// The cells asked for; `legacy`: only --modes was given (verify's historical
/// matrix: timestamps first, the file's claims, every cell --runs times).
struct CellRequest {
    cells: Vec<PlanCell>,
    legacy: bool,
}

fn resolve_cells(args: &ProgArgs, adhoc: bool) -> CellRequest {
    let legacy = args.modes.is_some() && args.timestamps.is_none() && args.claims.is_none();
    let all_ts = TsPlacement::all_keys();
    let all_claims = ClaimMode::all_keys();
    let all_modes = InputMode::all_keys();
    let timestamps = if legacy { "first" } else { args.timestamps.as_deref().unwrap_or(&all_ts) };
    let claims = if legacy { "epoch" } else { args.claims.as_deref().unwrap_or(&all_claims) };
    let placements = parse_list::<TsPlacement>(timestamps).unwrap_or_else(|e| die(&format!("--timestamps: {e}")));
    let claim_modes = parse_list::<ClaimMode>(claims).unwrap_or_else(|e| die(&format!("--claims: {e}")));
    let mut cells = Vec::new();
    for spelled in args.modes.as_deref().unwrap_or(&all_modes).split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let order = InputMode::parse(spelled).unwrap_or_else(|| die(&format!("unknown mode {spelled}; see --help")));
        for &placement in &placements {
            for &claims in &claim_modes {
                let cell = Cell { order, placement, claims };
                if !cells.iter().any(|pc: &PlanCell| pc.cell == cell) {
                    let legacy_label = (adhoc && cell.is_legacy()).then(|| spelled.to_string());
                    cells.push(PlanCell { cell, legacy_label });
                }
            }
        }
    }
    if cells.is_empty() {
        die("no cell in --modes x --timestamps x --claims");
    }
    CellRequest { cells, legacy }
}

fn resolve_workers(args: &ProgArgs) -> Vec<usize> {
    match (&args.workers, args.worker) {
        (Some(_), Some(_)) => die("--workers and --worker are mutually exclusive"),
        (None, Some(w)) => vec![w],
        (list, None) => {
            let raw = list.clone().unwrap_or_else(|| "1,2,4,6".to_string());
            let ws: Vec<usize> = raw
                .split(',')
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().parse().unwrap_or_else(|_| die(&format!("--workers: bad count `{s}`"))))
                .collect();
            if ws.is_empty() || ws.contains(&0) {
                die("--workers needs positive counts");
            }
            ws
        }
    }
}

/// The command line's formula as the one subject `cli`.
fn adhoc_subject(args: &ProgArgs, knobs: &ScheduleKnobs) -> Subject {
    let (formula, default_dir) = match (&args.formula, &args.preset) {
        (Some(_), Some(_)) => die("--formula and --preset are mutually exclusive"),
        (Some(f), None) => (load_formula_arg(f), None),
        (None, Some(p)) => {
            let f = preset_formula(p, &args.interval, &args.interval1, args.since).unwrap_or_else(|| {
                die(&format!("unknown preset {p}; available: Linear, Star, Triangle, Negated_Triangle"))
            });
            (f, Some(format!("./data/{p}")))
        }
        (None, None) => die("one of --formula, --preset, --operator or --entry is required"),
    };
    let monpoly_formula = args.monpoly_formula.as_deref().map(load_formula_arg).unwrap_or_else(|| formula.clone());
    let sig = args.sig.clone().unwrap_or_else(|| {
        default_dir.as_ref().map(|d| PathBuf::from(format!("{d}/sig.sig"))).unwrap_or_else(|| die("--sig is required without --preset"))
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
    let source = source_of(args, log.clone());
    // The oracle needs VeriMon's own log format; derive the conventional
    // sibling (<n>K<m>TS.csv -> verimon_<n>K) when not given explicitly.
    let verimon_log = args.verimon_log.clone().or_else(|| {
        if args.prefix_lines.is_some() || source.format != TraceFormat::Csv {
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
    let tp_base = OracleTpBase::parse(&args.oracle_tp_base)
        .unwrap_or_else(|| die(&format!("unknown --oracle-tp-base {}; zero or min", args.oracle_tp_base)));
    Subject {
        id: "cli".to_string(),
        formula,
        monpoly_formula,
        sig,
        source,
        flag_sets: vec![flags_of(args)],
        unbounded_as: args.unbounded_as.clone(),
        knobs: *knobs,
        oracle: OracleChoice::Auto,
        tp_base,
        verimon_log,
        origin: "command line".to_string(),
        external: Vec::new(),
    }
    .validated()
}

/// The matrix subjects of --operator / --entry; absent inputs are skipped.
fn matrix_subjects(args: &ProgArgs, knobs: &ScheduleKnobs) -> Selection {
    for (set, name) in [
        (args.formula.is_some(), "--formula"),
        (args.preset.is_some(), "--preset"),
        (args.sig.is_some(), "--sig"),
        (args.log.is_some(), "--log"),
        (args.monpoly_formula.is_some(), "--monpoly-formula"),
        (args.tp_eq_ts, "--tp-eq-ts"),
        (args.eager_neg_since, "--eager-neg-since"),
        (args.merged_connectives, "--merged-connectives"),
        (args.unbounded_as.is_some(), "--unbounded-as"),
        (args.prefix_lines.is_some(), "--prefix-lines"),
        (args.oracle_file.is_some(), "--oracle-file"),
        (args.oracle_file_is_certain, "--oracle-file-is-certain"),
    ] {
        if set {
            die(&format!("{name} cannot be combined with --operator/--entry: the matrix entry defines it"));
        }
    }
    let mut builders = Vec::new();
    for p in args.operator.as_deref().unwrap_or("").split(',').filter(|s| !s.trim().is_empty()) {
        builders.extend(Builder::matching(p).unwrap_or_else(|e| die(&e)));
    }
    let ids: Vec<&str> = args.entry.as_deref().unwrap_or("").split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
    for id in &ids {
        if entry(id).is_none() {
            die(&format!("--entry: no matrix entry `{id}`"));
        }
    }
    let entries = select(&builders, &ids);
    if entries.is_empty() {
        die("--operator/--entry selects no matrix entry");
    }
    let mut subjects = Vec::new();
    let mut skipped = Vec::new();
    for e in entries {
        match e.subject(knobs) {
            Ok(s) => subjects.push(s),
            Err(missing) => {
                println!(
                    "SKIPPED {}: inputs absent: {}",
                    e.id,
                    missing.iter().map(|p| p.display().to_string()).collect::<Vec<_>>().join(", ")
                );
                skipped.push(e.id.to_string());
            }
        }
    }
    Selection { subjects, skipped }
}

/// The digests of the agreed external inputs, each file once.
fn check_digests(subjects: &[Subject]) {
    let mut seen: Vec<PathBuf> = Vec::new();
    let refs: Vec<InputRef> = subjects.iter().flat_map(|s| s.external.iter().copied()).collect();
    for r in refs {
        let p = r.path();
        if seen.contains(&p) {
            continue;
        }
        r.check_digest().unwrap_or_else(|e| die(&format!("agreed input changed: {e}")));
        seen.push(p);
    }
}

fn prepare(subject: Subject, args: &ProgArgs, mode: OracleMode, verimon: &Path) -> Prepared {
    let sig_preds = parse_signature(subject.sig.to_string_lossy().to_string())
        .unwrap_or_else(|| die(&format!("cannot read signature {}", subject.sig.display())));
    let trace = Arc::new(Trace::read(&subject.source, &sig_preds).unwrap_or_else(|e| die(&e)));
    if subject.flag_sets.iter().any(|f| f.tp_eq_ts) {
        if let Err(why) = trace.tp_eq_ts_domain() {
            die(&format!(
                "{}: under --tp-eq-ts the trace runs from the lowest to the highest time point the input names, \
                 and verify checks the flag on a log where that is the same in every cell: from the first to the \
                 last fact's time point, every given timestamp equal to its time point. In {}, {why}",
                subject.id,
                subject.source.describe()
            ));
        }
    }
    // P6 gate: reject an unmonitorable formula here (exit 2) instead of in
    // every child.
    let formula = parse_formula(&subject.formula);
    if let Err(reason) = check_monitorable(&formula) {
        die(&format!("{}: formula is not monitorable: {reason}", subject.id));
    }
    // The open runs at the ends of the trace reach as far as the intervals
    // of the formula VeriMon evaluates need; verify reads them off the
    // monitor's formula when VeriMon evaluates the same one.
    let horizon =
        if subject.monpoly_formula == subject.formula { IntervalHorizon::of(&formula) } else { IntervalHorizon::Unbounded };
    let available = verimon.is_file() || args.oracle_file.is_some();
    let oracles = mode
        .resolve(subject.oracle, trace.fact_count(), args.oracle_max_facts, available)
        .unwrap_or_else(|e| die(&format!("{}: {e} (VeriMon: {})", subject.id, verimon.display())));
    // One VeriMon oracle per trace the flag sets monitor: the trace's own
    // completions, and under --tp-eq-ts its identity completion.
    let mut plain: Option<Option<VeriMonOracle>> = None;
    let mut identity: Option<Option<VeriMonOracle>> = None;
    let mut flag_sets = Vec::with_capacity(subject.flag_sets.len());
    for flags in &subject.flag_sets {
        let (slot, base, kind) = if flags.tp_eq_ts {
            (&mut identity, OracleTpBase::Min, ", --tp-eq-ts trace")
        } else {
            (&mut plain, subject.tp_base, "")
        };
        let verimon_oracle = slot
            .get_or_insert_with(|| {
                oracles.verimon.then(|| {
                    let completions = if flags.tp_eq_ts {
                        Completions::identity(&trace).unwrap_or_else(|e| die(&e))
                    } else {
                        Completions::of(&trace, subject.tp_base, horizon)
                    };
                    verimon_oracle(&subject, &trace, completions, base, kind, args, mode, verimon)
                })
            })
            .clone();
        flag_sets.push(FlagSetOracles { verimon: verimon_oracle, reference: ReferenceRun::Pending });
    }
    let formula_file = args.report_dir.join(format!("child_formula_{:016x}.mfotl", Fnv1a::of(subject.formula.as_bytes())));
    if !formula_file.exists() {
        fs::write(&formula_file, &subject.formula).unwrap_or_else(|e| die(&format!("cannot write {}: {e}", formula_file.display())));
    }
    Prepared { subject, trace, oracles, flag_sets, formula_file }
}

/// VeriMon's oracle for `subject` on `completions` of its trace (`kind`, in
/// the messages after the subject, names which), the MonPoly log numbered
/// from `base`'s origin.
#[allow(clippy::too_many_arguments)]
fn verimon_oracle(
    subject: &Subject,
    trace: &Trace,
    completions: Completions,
    base: OracleTpBase,
    kind: &str,
    args: &ProgArgs,
    mode: OracleMode,
    verimon: &Path,
) -> VeriMonOracle {
    if subject.unbounded_as.is_none() && subject.monpoly_formula == subject.formula && has_unbounded_future(&subject.formula) {
        die(&format!(
            "{}: the formula has an unbounded future interval, which VeriMon cannot monitor. On a finite \
             trace [a,*) == [a,B) for any B exceeding the trace's timestamp span: pass --unbounded-as auto \
             or --unbounded-as <N>, give an explicit --monpoly-formula, or use --oracle invariance.",
            subject.id
        ));
    }
    if let Some(open) = completions.describe() {
        println!("oracle: {open}");
    }
    let cap = args.oracle_max_completions;
    let oracle = match args.oracle_file.as_deref() {
        Some(given) => VeriMonOracle::Certain(
            CertainVerdicts::given(given, base, trace, &completions, args.oracle_file_is_certain).unwrap_or_else(|e| die(&e)),
        ),
        None if !completions.number().within(cap) => VeriMonOracle::NotApplicable(completions.number()),
        None => {
            // The translation bound comes from the completions: a
            // completion can start lower than the trace's first timestamp.
            let bounds = completions.timestamp_bounds();
            let monpoly = apply_unbounded_translation(&subject.monpoly_formula, subject.unbounded_as.as_deref(), bounds)
                .unwrap_or_else(|e| die(&e));
            let spec = OracleSpec {
                monpoly_formula: &monpoly,
                sig: &subject.sig,
                trace,
                verimon_log: subject.verimon_log.as_deref(),
                verimon,
                report_dir: &args.report_dir,
                regenerate: args.gen_oracle,
                timeout: (args.oracle_timeout > 0).then(|| Duration::from_secs(args.oracle_timeout)),
                base,
            };
            VeriMonOracle::Certain(CertainVerdicts::generate(&spec, completions).unwrap_or_else(|e| die(&e)))
        }
    };
    match &oracle {
        VeriMonOracle::Certain(certain) => {
            let e = certain.expected();
            println!(
                "oracle:   {} timepoints, {} tuples ({}{kind}; {} completion(s), {} verdict(s) not in every one)",
                e.time_points(),
                e.total(),
                subject.id,
                certain.completions().render(),
                certain.uncertain()
            );
            warn_if_vacuous(e);
        }
        VeriMonOracle::NotApplicable(n) => {
            if matches!(mode, OracleMode::VeriMon | OracleMode::Both) {
                die(&format!(
                    "{}{kind}: VeriMon is not applicable: the trace has {} completions, more than \
                     --oracle-max-completions {cap}, and --oracle {} needs it (use --oracle auto or \
                     invariance, or raise the cap)",
                    subject.id,
                    n.render(),
                    mode.name()
                ));
            }
            println!(
                "oracle:   VeriMon not applicable ({}{kind}; {} completions, more than --oracle-max-completions {cap}): \
                 checked by invariance only",
                subject.id,
                n.render()
            );
        }
    }
    oracle
}

/// The job of a planned run.
fn job_of(p: &Prepared, run: &PlannedRun, args: &ProgArgs) -> ChildJob {
    let defaults = StepCadence::default_for(&run.cell);
    ChildJob {
        formula: p.subject.formula.clone(),
        sig: p.subject.sig.clone(),
        source: p.subject.source.clone(),
        flags: p.subject.flag_sets[run.flags],
        knobs: p.subject.knobs,
        cadence: StepCadence {
            batch: args.step_batch.unwrap_or(defaults.batch),
            drain_after_claim: claim_drain_of(args).unwrap_or(defaults.drain_after_claim),
        },
        replay_order: args.replay_order.clone().filter(|_| run.cell.is_randomized()),
        replay_schedule: args.replay_schedule.clone().filter(|_| !run.reference),
        cell: run.cell,
        workers: run.workers,
        seed: run.schedule_seed(),
    }
}

/// Runs `job` in this process under the run watchdog.
fn run_here(job: &ChildJob, limit: Option<Duration>) -> ChildResult {
    let _watchdog = RunWatchdog::arm(
        limit,
        format!(
            "run timed out: cell {} on {} worker(s), seed {}; the monitor is not making progress \
             (--in-process aborts; without it the run is recorded as a timeout)",
            job.cell.key(),
            job.workers,
            job.seed
        ),
    );
    let record = job.run().unwrap_or_else(|e| die(&e));
    ChildResult { exit: ExitClass::Ok, record: Some(record), stderr: PathBuf::new() }
}

/// `<base>.<ext>` (the base name has no extension of its own).
fn with_suffix(base: &Path, ext: &str) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(".");
    s.push(ext);
    PathBuf::from(s)
}

/// Writes the failing run's schedule (and `.order`) next to the reports.
/// The schedule is rebuilt from the job; a build that panics (an untruthful
/// schedule, which the child reported) leaves none.
fn keep_schedule(job: &ChildJob, trace: &Trace, base: &Path, row: &mut RunRow) {
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job.schedule_and_order(trace).ok()));
    let Ok(Some((schedule, order))) = built else { return };
    let schedule_path = with_suffix(base, "schedule");
    match schedule.write(trace, &schedule_path) {
        Ok(()) => row.schedule_file = Some(schedule_path.display().to_string()),
        Err(e) => eprintln!("warning: cannot write {}: {e}", schedule_path.display()),
    }
    if let Some(o) = order {
        let p = with_suffix(base, "order");
        if fs::write(&p, format!("{o:?}")).is_ok() {
            row.order_file = Some(p.display().to_string());
        }
    }
}

/// One line per run; a failing run also shows its exit, guard, settled
/// violations and up to `max_tps` time points x `max_vals` verdicts of each diff.
fn print_run(row: &RunRow, max_tps: usize, max_vals: usize, expected_tps: Option<usize>) {
    let status = if row.pass() { "PASS" } else { "FAIL" };
    let seed = row.seed.map(|s| format!(" seed={s}")).unwrap_or_default();
    let numbers = match &row.summary {
        Some(s) => format!(
            "  {:.3}s  tps {}{} tuples {}{}",
            s.elapsed_s,
            s.time_points,
            expected_tps.map(|e| format!("/{e}")).unwrap_or_default(),
            s.total,
            if s.duplicates() > 0 { format!("  duplicates {}", s.duplicates()) } else { String::new() }
        ),
        None => String::new(),
    };
    println!(
        "  [{status}] {} {} {} w{} #{}.{}{}{}{}{}",
        row.key.entry,
        row.key.flags,
        row.key.cell,
        row.key.workers,
        row.run,
        row.repeat,
        seed,
        numbers,
        if row.reference { "  (reference)" } else { "" },
        if row.pass() { String::new() } else { format!("  [{}]", row.kinds.render()) }
    );
    if row.pass() {
        if let Some(s) = row.summary.as_ref().filter(|s| s.settled_total > 0) {
            println!("     note: {} verdict(s) after their time point was SETTLED (--settled-check note)", s.settled_total);
        }
        return;
    }
    if row.exit != ExitClass::Ok {
        println!("     exit: {}", row.exit.label());
    }
    if let Some(s) = &row.summary {
        if !s.guard.is_clean() {
            println!("     source guard: {:?} (an untruthful schedule: a verify bug)", s.guard);
        }
        if s.settled_total > 0 {
            println!("     {} verdict(s) after their time point was SETTLED:", s.settled_total);
            for v in s.settled.iter().take(max_vals) {
                println!("       worker {} tp {} {} (stamp {:?})", v.worker, v.tp, v.valuation, v.stamp);
            }
        }
    }
    for (name, diff) in [("VeriMon", &row.verimon), ("reference", &row.invariance)] {
        let Some(d) = diff else { continue };
        if d.multiset_equal() || (name == "VeriMon" && d.set_equal()) {
            continue;
        }
        println!(
            "     vs {name}: {} missing, {} spurious, {} with a different count",
            d.only_left, d.only_right, d.count_differs
        );
        let mut shown_tps: Vec<&str> = Vec::new();
        let mut per_tp = 0usize;
        for sample in &d.samples {
            let f: Vec<&str> = sample.split('\t').collect();
            let [tp, val, want, got] = f[..] else { continue };
            let what = match (want, got) {
                (_, "0") => "- missing ",
                ("0", _) => "+ spurious",
                _ if name == "VeriMon" => continue,
                _ => "~ count   ",
            };
            if shown_tps.last() != Some(&tp) {
                if shown_tps.len() == max_tps {
                    println!("       ... (all in the JSON report)");
                    break;
                }
                shown_tps.push(tp);
                per_tp = 0;
            }
            per_tp += 1;
            if per_tp <= max_vals {
                println!("       {what} tp {tp} {val} (expected {want}, got {got})");
            }
        }
    }
    if let Some(f) = &row.schedule_file {
        println!("     replay: --replay-schedule {f} --workers {} (same subject and flags)", row.key.workers);
    }
    if let Some(f) = &row.order_file {
        println!("     replay: --replay-order {f} (same --log and mode)");
    }
    if let Some(f) = &row.stderr_file {
        println!("     stderr: {f}");
    }
}

fn main() {
    install_worker_panic_abort();
    let args = ProgArgs::from_args();
    if args.child_cell.is_some() {
        child_main(args);
    }

    let knobs = knobs_of(&args);
    let matrix = args.operator.is_some() || args.entry.is_some();
    let Selection { subjects, skipped } =
        if matrix { matrix_subjects(&args, &knobs) } else { Selection { subjects: vec![adhoc_subject(&args, &knobs)], skipped: Vec::new() } };
    if args.record_ledger && (!matrix || args.ledger_commit.is_none()) {
        die("--record-ledger needs --ledger-commit and --operator or --entry");
    }
    if args.oracle_file_is_certain && args.oracle_file.is_none() {
        die("--oracle-file-is-certain needs --oracle-file");
    }
    if args.replay_order.is_some() && args.replay_schedule.is_some() {
        die("--replay-order and --replay-schedule are mutually exclusive");
    }
    if (args.replay_order.is_some() || args.replay_schedule.is_some()) && subjects.len() != 1 {
        die("a replay needs exactly one subject");
    }
    check_digests(&subjects);
    fs::create_dir_all(&args.report_dir).unwrap_or_else(|e| die(&format!("cannot create {}: {e}", args.report_dir.display())));

    let mut request = resolve_cells(&args, !matrix);
    let legacy = request.legacy;
    let mode = if args.perf_only {
        OracleMode::None
    } else {
        match &args.oracle {
            Some(m) => OracleMode::parse(m).unwrap_or_else(|| die(&format!("unknown --oracle {m}; auto, verimon, invariance, both or none"))),
            None if legacy => OracleMode::VeriMon,
            None => OracleMode::Auto,
        }
    };
    let settled_fails = match args.settled_check.as_deref().map(str::trim) {
        Some("fail") => true,
        Some("note") => false,
        Some(other) => die(&format!("--settled-check takes fail or note, not {other}")),
        None => !legacy,
    };
    let verimon = args.verimon.clone().unwrap_or_else(|| PathBuf::from(PATH_TO_VERIMON));
    let base_seed = SeedBase::parse(&args.seed)
        .unwrap_or_else(|e| die(&format!("--seed {e}")))
        .resolve(|s| println!("base seed (random): {s}"));

    println!("{}", if matrix { "subjects:" } else { "subject:" });
    let mut prepared: Vec<Prepared> = Vec::new();
    for s in subjects {
        println!("  {} [{}]: {}", s.id, s.origin, s.formula);
        println!("     sig {}  log {}  flags {}", s.sig.display(), s.source.describe(), s.flag_sets.iter().map(|f| f.label()).collect::<Vec<_>>().join(","));
        prepared.push(prepare(s, &args, mode, &verimon));
    }

    // A recorded schedule fixes the cell; a recorded order needs one cell
    // whose only randomness is the fact order.
    let mut replayed_seed = None;
    if let Some(path) = &args.replay_schedule {
        let s = Schedule::read(&prepared[0].trace, path).unwrap_or_else(|e| die(&e));
        replayed_seed = Some(s.seed());
        let cell = *s.cell();
        request = CellRequest { cells: vec![PlanCell { cell, legacy_label: None }], legacy: false };
    }
    if let Some(path) = &args.replay_order {
        let randomized: Vec<&PlanCell> = request.cells.iter().filter(|c| c.cell.is_randomized()).collect();
        if randomized.len() != 1 {
            die("--replay-order needs exactly one randomized cell (ooo-epoch, ooo-tuple or delay)");
        }
        let cell = randomized[0].cell;
        if !cell.is_order_only_randomized() {
            die(&format!(
                "--replay-order replays a fact order only, but cell {} draws more than that; replay its \
                 .schedule with --replay-schedule",
                cell.key()
            ));
        }
        let order = read_order_file(path).unwrap_or_else(|e| die(&e));
        let want = replay_order_len(&prepared[0].trace, cell.order).unwrap();
        if order.len() != want {
            die(&format!(
                "replay order length {} does not match input length {want} — wrong log or wrong mode for this order file",
                order.len()
            ));
        }
    }
    let replay = args.replay_order.is_some() || args.replay_schedule.is_some();
    let repeats = if request.legacy { Repeats::Legacy } else { Repeats::Rate { mw_runs: args.mw_runs.max(1) } };
    let cells = match args.sample {
        Some(k) => sample_cells(&request.cells, k, base_seed),
        None => request.cells,
    };
    let workers = resolve_workers(&args);
    let dims = PlanDims {
        cells,
        workers: workers.clone(),
        runs: if replay { 1 } else { args.runs.max(1) },
        repeats,
        base_seed,
        reference: prepared.iter().any(|p| p.oracles.invariance),
        replayed_seed,
    };
    let subjects: Vec<Subject> = prepared.iter().map(|p| p.subject.clone()).collect();
    let plan = RunPlan::build(&subjects, &dims);
    let keep_going = args.keep_going || !request.legacy;
    println!(
        "plan:     {} run(s) = {} subject(s) x {} cell(s) x workers {:?}, runs {}, {}; base seed {}; oracle {}{}",
        plan.len(),
        prepared.len(),
        dims.cells.len(),
        workers,
        dims.runs,
        match repeats {
            Repeats::Legacy => "historical matrix".to_string(),
            Repeats::Rate { mw_runs } => format!("{mw_runs} repeat(s) above one worker"),
        },
        base_seed,
        mode.name(),
        if args.in_process { ", in process" } else { "" }
    );
    if dims.cells.len() <= 12 {
        println!("cells:    {}", dims.cells.iter().map(|c| c.cell.key()).collect::<Vec<_>>().join(", "));
    }
    if plan.len() > args.max_runs && args.sample.is_none() {
        die(&format!("the plan has {} runs, more than --max-runs {}; pass --sample K or raise --max-runs", plan.len(), args.max_runs));
    }
    // The ledger judges the cells; a row recorded with the other
    // --strict-multiset setting cannot, so refuse before running.
    let mut ledger = Ledger::read(&args.ledger).unwrap_or_else(|e| die(&e));
    let keys: Vec<LedgerKey> = plan
        .runs()
        .iter()
        .map(|r| {
            let p = &prepared[r.subject];
            LedgerKey { entry: p.subject.id.clone(), flags: p.subject.flag_sets[r.flags].label(), cell: r.cell.key(), workers: r.workers }
        })
        .collect();
    let otherwise = ledger.recorded_otherwise(&keys, args.strict_multiset);
    if !otherwise.is_empty() {
        let shown: Vec<String> = otherwise.iter().take(5).map(|k| format!("{} {} {} w{}", k.entry, k.flags, k.cell, k.workers)).collect();
        die(&format!(
            "{} ledger row(s) of this plan were recorded {} --strict-multiset ({}{}); run with the ledger's setting or another --ledger",
            otherwise.len(),
            if args.strict_multiset { "without" } else { "with" },
            shown.join(", "),
            if otherwise.len() > shown.len() { ", ..." } else { "" }
        ));
    }
    let expect = if args.expect_unchanged { Expectation::Unchanged } else { Expectation::FixesAllowed };
    println!();

    let stamp = now_stamp();
    let limit = (args.run_timeout > 0).then(|| Duration::from_secs(args.run_timeout));
    let jobs: Vec<ChildJob> = plan.runs().iter().map(|r| job_of(&prepared[r.subject], r, &args)).collect();
    let children_dir = args.report_dir.join(format!("children_{stamp}"));
    let mut pool = (!args.in_process).then(|| {
        let exe = std::env::current_exe().unwrap_or_else(|e| die(&format!("cannot locate verify itself: {e}")));
        let runner = ChildRunner::new(exe, children_dir.clone(), limit).unwrap_or_else(|e| die(&e));
        let pool_jobs = plan
            .runs()
            .iter()
            .zip(&jobs)
            .map(|(r, job)| PoolJob {
                job: job.clone(),
                formula_file: prepared[r.subject].formula_file.clone(),
                abort_for_test: if r.reference { args.reference_abort_for_test } else { args.child_abort_for_test },
            })
            .collect();
        ChildPool::start(runner, pool_jobs, args.jobs)
    });

    let mut rows: Vec<RunRow> = Vec::new();
    let mut stopped = false;
    for (i, run) in plan.runs().iter().enumerate() {
        let result = match pool.as_mut() {
            Some(pool) => pool.next_in_order().expect("one result per planned run"),
            None => run_here(&jobs[i], limit),
        };
        let p = &prepared[run.subject];
        let flags = p.subject.flag_sets[run.flags];
        let judged_by = &p.flag_sets[run.flags];
        let key = keys[i].clone();
        let oracles = Oracles {
            verimon: judged_by.verimon.as_ref(),
            reference: judged_by.reference.oracle_for(run.reference, p.oracles.invariance),
            strict_multiset: args.strict_multiset,
            settled_fails,
            sample_cap: 1000,
        };
        let mut row = RunRow::judge(key, run.run, run.repeat, run.seed, run.reference, result.exit.clone(), result.record.as_ref(), &oracles);
        if !row.pass() {
            let base = args.report_dir.join(format!(
                "{stamp}_{}_{}_{}_w{}_run{}_rep{}",
                p.subject.id,
                flags.label(),
                run.cell.key().replace('/', "_"),
                run.workers,
                run.run,
                run.repeat
            ));
            keep_schedule(&jobs[i], &p.trace, &base, &mut row);
            if result.exit != ExitClass::Ok && pool.is_some() {
                let kept = with_suffix(&base, "stderr");
                if fs::rename(&result.stderr, &kept).is_ok() {
                    row.stderr_file = Some(kept.display().to_string());
                }
            }
        }
        if pool.is_some() {
            let _ = fs::remove_file(&result.stderr);
        }
        let expected_tps = judged_by
            .verimon
            .as_ref()
            .and_then(VeriMonOracle::certain)
            .map(CertainVerdicts::expected)
            .or(judged_by.reference.verdicts())
            .map(|e| e.time_points());
        print_run(&row, args.max_diff_tps.max(1), args.max_diff_vals.max(1), expected_tps);
        if run.reference {
            let p = &mut prepared[run.subject];
            if result.record.is_none() && p.oracles.invariance {
                println!(
                    "  note: the reference run of {} {} left no verdicts; its other runs fail with no-oracle",
                    p.subject.id,
                    flags.label()
                );
            }
            p.flag_sets[run.flags].reference.finish(result.record.map(|r| r.verdicts));
        }
        let failed = !row.pass();
        rows.push(row);
        if failed && !keep_going {
            println!("\nstopping at first failure (use --keep-going to run the full matrix)");
            stopped = true;
            break;
        }
    }
    if let Some(pool) = pool {
        pool.stop();
        let _ = fs::remove_dir_all(&children_dir);
    }

    // Cells, ledger, reports.
    let mut cells = CellRow::of_runs(&rows, &ledger);
    cells.extend(skipped.iter().map(|id| CellRow::skipped(id)));
    let runs_path = args.report_dir.join(format!("runs_{stamp}.tsv"));
    let cells_path = args.report_dir.join(format!("cells_{stamp}.tsv"));
    let json_path = args.report_dir.join(format!("report_{stamp}.json"));
    write_runs_tsv(&runs_path, &rows).unwrap_or_else(|e| eprintln!("warning: {e}"));
    write_cells_tsv(&cells_path, &cells).unwrap_or_else(|e| eprintln!("warning: {e}"));
    let meta = ReportMeta {
        fields: vec![
            ("stamp".into(), JsonValue::Str(stamp.clone())),
            ("base_seed".into(), JsonValue::num(base_seed)),
            ("workers".into(), JsonValue::Str(format!("{workers:?}"))),
            ("runs".into(), JsonValue::num(dims.runs)),
            ("mw_runs".into(), JsonValue::num(args.mw_runs)),
            ("cells".into(), JsonValue::num(dims.cells.len())),
            ("plan_runs".into(), JsonValue::num(plan.len())),
            ("oracle_mode".into(), JsonValue::Str(mode.name().into())),
            ("settled_check".into(), JsonValue::Str(if settled_fails { "fail" } else { "note" }.into())),
            ("strict_multiset".into(), JsonValue::Bool(args.strict_multiset)),
            ("expect_unchanged".into(), JsonValue::Bool(args.expect_unchanged)),
            ("knobs".into(), JsonValue::Str(format!("{knobs:?}"))),
            ("ledger".into(), JsonValue::Str(args.ledger.display().to_string())),
            ("stopped_early".into(), JsonValue::Bool(stopped)),
        ],
        subjects: prepared
            .iter()
            .map(|p| {
                let first = p.flag_sets[0].verimon.as_ref();
                vec![
                    ("id".into(), JsonValue::Str(p.subject.id.clone())),
                    ("formula".into(), JsonValue::Str(p.subject.formula.clone())),
                    ("monpoly_formula".into(), JsonValue::Str(p.subject.monpoly_formula.clone())),
                    ("sig".into(), JsonValue::Str(p.subject.sig.display().to_string())),
                    ("log".into(), JsonValue::Str(p.subject.source.describe())),
                    ("origin".into(), JsonValue::Str(p.subject.origin.clone())),
                    ("flag_sets".into(), JsonValue::Str(p.subject.flag_sets.iter().map(|f| f.label()).collect::<Vec<_>>().join(","))),
                    ("facts".into(), JsonValue::num(p.trace.fact_count())),
                    ("verimon".into(), JsonValue::Bool(p.oracles.verimon)),
                    // The first flag set's oracle; `oracles_by_flag_set` has every one.
                    ("oracle".into(), JsonValue::Str(first.map_or(VeriMonStatus::NotUsed, VeriMonOracle::status).label().into())),
                    ("invariance".into(), JsonValue::Bool(p.oracles.invariance)),
                    ("completions".into(), JsonValue::opt_str(first.and_then(|v| v.status().completions()).map(|n| n.render()))),
                    ("uncertain".into(), first.and_then(VeriMonOracle::certain).map_or(JsonValue::Null, |v| JsonValue::num(v.uncertain()))),
                    (
                        "oracles_by_flag_set".into(),
                        JsonValue::Str(
                            p.subject
                                .flag_sets
                                .iter()
                                .zip(&p.flag_sets)
                                .map(|(flags, f)| {
                                    let status = f.verimon.as_ref().map_or(VeriMonStatus::NotUsed, VeriMonOracle::status);
                                    let completions = status.completions().map_or("-".to_string(), |n| n.render());
                                    format!("{}: {} ({completions} completion(s))", flags.label(), status.label())
                                })
                                .collect::<Vec<_>>()
                                .join("; "),
                        ),
                    ),
                    (
                        "oracle_files".into(),
                        JsonValue::Raw(format!(
                            "[{}]",
                            p.flag_sets
                                .iter()
                                .filter_map(|f| f.verimon.as_ref().and_then(VeriMonOracle::certain))
                                .flat_map(|v| v.files())
                                .map(|f| json_str(&f.display().to_string()))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )),
                    ),
                ]
            })
            .collect(),
    };
    write_report_json(&json_path, &meta, &rows).unwrap_or_else(|e| eprintln!("warning: {e}"));

    // Per-cell timing (the historical matrix's summary).
    if request.legacy {
        println!();
        for c in &cells {
            let mut times: Vec<f64> =
                rows.iter().filter(|r| r.key == c.key).filter_map(|r| r.summary.as_ref().map(|s| s.elapsed_s)).collect();
            if times.is_empty() {
                continue;
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "  {} w{}: median {:.3}s over {} run(s) (min {:.3}s max {:.3}s)",
                c.key.cell,
                c.key.workers,
                times[times.len() / 2],
                times.len(),
                times[0],
                times[times.len() - 1]
            );
        }
    }

    // Multi-worker rates, then every single-worker cell that is not a PASS.
    let multi: Vec<&CellRow> = cells.iter().filter(|c| c.key.workers > 1).collect();
    if !multi.is_empty() {
        println!("\nmulti-worker failure rates (fails/n, Wilson 95 %, ledger):");
        for c in &multi {
            let (lo, hi) = c.observed.wilson();
            println!(
                "  {:<9} {} {} {} w{}: {}/{} [{:.3}, {:.3}]{}{}",
                c.verdict.label(),
                c.key.entry,
                c.key.flags,
                c.key.cell,
                c.key.workers,
                c.observed.fails,
                c.observed.n,
                lo,
                hi,
                if c.observed.signature.is_empty() { String::new() } else { format!(" {}", c.observed.signature.render()) },
                c.ledger.as_ref().map_or(String::new(), |l| format!("  ledger {}/{} {}", l.observed.fails, l.observed.n, l.observed.signature.render()))
            );
        }
    }
    let notable: Vec<&CellRow> = cells.iter().filter(|c| c.key.workers <= 1 && c.verdict != CellVerdict::Pass).collect();
    if !notable.is_empty() {
        println!("\ncells that are not PASS (digest missing/spurious/count/settled):");
        for c in notable {
            println!(
                "  {:<9} {} {} {} w{}: {}/{} {} {}{}",
                c.verdict.label(),
                c.key.entry,
                c.key.flags,
                c.key.cell,
                c.key.workers,
                c.observed.fails,
                c.observed.n,
                c.observed.signature.render(),
                c.observed.facts_text(),
                c.ledger.as_ref().map_or(String::new(), |l| format!(
                    "  ledger {}/{} {} {}",
                    l.observed.fails,
                    l.observed.n,
                    l.observed.signature.render(),
                    l.observed.facts_text()
                ))
            );
        }
    }

    if args.record_ledger {
        let commit = args.ledger_commit.as_deref().unwrap();
        let recorded: Vec<&CellRow> = cells.iter().filter(|c| c.verdict != CellVerdict::Skipped).collect();
        ledger.record(recorded.iter().map(|c| c.ledger_row(commit, args.strict_multiset)));
        ledger.write(&args.ledger).unwrap_or_else(|e| die(&e));
        println!("\nledger: recorded {} cell(s) at {commit} in {} ({} rows)", recorded.len(), args.ledger.display(), ledger.len());
    }

    let passed = rows.iter().filter(|r| r.pass()).count();
    let failing_cells = cells.iter().filter(|c| c.verdict.is_failure(expect)).count();
    println!(
        "\n{passed}/{} runs passed; {} cell(s) FAIL; reports: {}, {}, {}",
        rows.len(),
        failing_cells,
        runs_path.display(),
        cells_path.display(),
        json_path.display()
    );
    std::process::exit(if failing_cells == 0 && !stopped { 0 } else { 1 });
}
