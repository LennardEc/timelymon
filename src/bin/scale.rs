//! scale: scalability comparison of two TimelyMon binaries on the agreed
//! Wikimedia and Nokia excerpts (developer tool; see `src/tools/scale`).
//!
//!   scale --baseline BIN [--candidate BIN | --aa] [--lanes R1,..,N8 | --lane-set wikimedia|nokia|nokia-bulk|all]
//!         [--reps 3] [--warmup 1] [--seed 1] [--out DIR] [--timeout-s S]
//!         [--guard wait|record|off] [--max-load F] [--guard-max-wait-s 3600]
//!         [--band aa_band.tsv] [--dev-a DIR] [--dry-run] [--smoke] [--bytes first|only|skip]
//!
//! Before the timed processes, an untimed byte pass runs every lane through
//! both binaries at `-w 1` in `file -t 0 -m 1 -S 1` and `stdin -m 1 -S 1`
//! (the baseline twice) and requires stdout and the exit status to be equal
//! byte for byte; the timed processes run only if it is clean. Give it release
//! binaries built without `--features checks`.
//!
//! Exit code: 0 clean, 1 findings (a byte-pass difference, a failed process,
//! differing verdicts, a lane outside the band), 2 usage or pre-flight error.
extern crate ooomonitor;
extern crate structopt;

use std::path::PathBuf;

use ooomonitor::tools::scale::bytes::BytePass;
use ooomonitor::tools::scale::guard::{default_max_load, GuardMode};
use ooomonitor::tools::scale::lanes::{lane_set, lanes_by_id, LANE_SET_NAMES};
use ooomonitor::tools::scale::session::{run, ScaleConfig, ScaleExit};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(
    name = "scale",
    about = "Scalability comparison of two TimelyMon binaries on the Wikimedia and Nokia excerpts"
)]
struct ProgArgs {
    /// Baseline TimelyMon binary (arm A)
    #[structopt(long, parse(from_os_str))]
    baseline: PathBuf,

    /// Candidate TimelyMon binary (arm B)
    #[structopt(long, parse(from_os_str), conflicts_with = "aa")]
    candidate: Option<PathBuf>,

    /// A/A run: the candidate arm runs the baseline binary (labels A and A')
    #[structopt(long)]
    aa: bool,

    /// Comma-separated lane ids (R1..R7, N1..N8, N1-bulk..N8-bulk)
    #[structopt(long, conflicts_with = "lane-set")]
    lanes: Option<String>,

    /// wikimedia | nokia | nokia-bulk | all (default all = wikimedia and nokia)
    #[structopt(long = "lane-set")]
    lane_set: Option<String>,

    /// Measured pairs per lane (at least 3 unless --smoke)
    #[structopt(long, default_value = "3")]
    reps: usize,

    /// Discarded processes per arm and lane before the measured pairs
    #[structopt(long, default_value = "1")]
    warmup: usize,

    /// Seed of the per-lane pair-order coin
    #[structopt(long, default_value = "1")]
    seed: u64,

    /// Output directory (default scale_reports/<stamp>/); must be new or empty
    #[structopt(long, parse(from_os_str))]
    out: Option<PathBuf>,

    /// Timeout per process in seconds, for every lane (default: the lane's own)
    #[structopt(long = "timeout-s")]
    timeout_s: Option<u64>,

    /// Idle guard: wait | record | off
    #[structopt(long, default_value = "wait")]
    guard: String,

    /// Highest load1 counted as idle (default: half the online CPUs)
    #[structopt(long = "max-load")]
    max_load: Option<f64>,

    /// Longest wait for an idle machine before a process, in seconds
    #[structopt(long = "guard-max-wait-s", default_value = "3600")]
    guard_max_wait_s: u64,

    /// aa_band.tsv of an earlier A/A run: lanes outside it are flagged
    #[structopt(long, parse(from_os_str))]
    band: Option<PathBuf>,

    /// Directory of canonical dev a verdicts (<lane>_a, canon.sh format) for the R lanes
    #[structopt(long = "dev-a", parse(from_os_str))]
    dev_a: Option<PathBuf>,

    /// Check digests and print the plan; run nothing
    #[structopt(long = "dry-run")]
    dry_run: bool,

    /// Functional smoke run: allows --reps below 3
    #[structopt(long)]
    smoke: bool,

    /// Byte pass: first (then the timed processes, if it is clean) | only | skip;
    /// an A/A run skips it
    #[structopt(long, default_value = "first")]
    bytes: String,
}

fn usage_error(msg: &str) -> ! {
    eprintln!("scale: {msg}");
    std::process::exit(ScaleExit::Setup.code());
}

fn main() {
    let args = ProgArgs::from_args();
    let lanes = match (&args.lanes, &args.lane_set) {
        (Some(ids), _) => {
            let ids: Vec<&str> = ids.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
            lanes_by_id(&ids).unwrap_or_else(|e| usage_error(&e))
        }
        (None, set) => {
            let name = set.as_deref().unwrap_or("all");
            lane_set(name).unwrap_or_else(|| {
                usage_error(&format!("unknown --lane-set `{name}` (one of {})", LANE_SET_NAMES.join(", ")))
            })
        }
    };
    let guard = GuardMode::parse(&args.guard)
        .unwrap_or_else(|| usage_error(&format!("unknown --guard `{}` (wait, record or off)", args.guard)));
    if args.candidate.is_none() && !args.aa && !args.dry_run {
        usage_error("give --candidate BIN or --aa");
    }
    let bytes = BytePass::parse(&args.bytes)
        .unwrap_or_else(|| usage_error(&format!("unknown --bytes `{}` (first, only or skip)", args.bytes)));
    if bytes == BytePass::Only && args.candidate.is_none() {
        usage_error("--bytes only compares two binaries: give --candidate BIN");
    }
    let max_load = args.max_load.unwrap_or_else(default_max_load);
    if !(max_load > 0.0) {
        usage_error("--max-load must be positive");
    }
    let cfg = ScaleConfig {
        baseline: args.baseline,
        candidate: args.candidate,
        lanes,
        reps: args.reps,
        warmup: args.warmup,
        seed: args.seed,
        out: args.out,
        timeout_s: args.timeout_s,
        guard,
        max_load,
        guard_max_wait_s: args.guard_max_wait_s,
        band: args.band,
        dev_a: args.dev_a,
        dry_run: args.dry_run,
        smoke: args.smoke,
        bytes,
    };
    std::process::exit(run(&cfg).code());
}
