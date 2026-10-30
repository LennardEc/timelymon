//! step_latency: the step latency of one open-loop replay (see
//! `tools::step_latency`): steps, p50, p99, p99.9 and max in wall ms, as JSON
//! on stdout (and in `--json FILE`) and as one row of `--tsv FILE`.
//!
//!   step_latency R1_bot_like_editing.log.zst --rx recentchange.rx --speed 250 --name R1 --tsv steps.tsv
//!
//! Exit status 0 on success, 2 on an error (a missing file, a log that breaks
//! the driver's protocol, an `.rx` file of another run).
extern crate ooomonitor;
extern crate structopt;

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;

use ooomonitor::tools::driver_log::LogLines;
use ooomonitor::tools::step_latency::{Dues, Replay, StepLatency, TSV_HEADER};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(name = "step_latency", about = "Step latency of an open-loop replay, in wall ms")]
struct ProgArgs {
    /// The driver's log of the run (`<formula>.log.zst` or uncompressed).
    log: PathBuf,

    /// The run's due times: one line of 13 digits (ms) per input line.
    #[structopt(long)]
    rx: PathBuf,

    /// The replay speed the run was paced at.
    #[structopt(long)]
    speed: f64,

    /// The run's name in the JSON and the TSV row [default: the log's path].
    #[structopt(long)]
    name: Option<String>,

    /// Also write the JSON to this file.
    #[structopt(long)]
    json: Option<PathBuf>,

    /// Append the TSV row to this file, under a header when the file is new or empty.
    #[structopt(long)]
    tsv: Option<PathBuf>,
}

fn run(args: &ProgArgs) -> Result<(), String> {
    let dues = Dues::read(&args.rx)?;
    let replay = Replay::read(LogLines::open(&args.log)?)?;
    let steps = StepLatency::of(&replay, &dues, args.speed)?;
    let log = args.log.display().to_string();
    let name = args.name.clone().unwrap_or_else(|| log.clone());
    let json = steps.json(&name, &log, &args.rx.display().to_string(), args.speed);
    println!("{json}");
    if let Some(path) = &args.json {
        std::fs::write(path, format!("{json}\n")).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    if let Some(path) = &args.tsv {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("cannot open {}: {e}", path.display()))?;
        let empty = f.metadata().map(|m| m.len() == 0).unwrap_or(true);
        let header = if empty { format!("{TSV_HEADER}\n") } else { String::new() };
        write!(f, "{header}{}\n", steps.tsv_row(&name)).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    Ok(())
}

fn main() {
    let args = ProgArgs::from_args();
    if let Err(e) = run(&args) {
        eprintln!("step_latency: {e}");
        std::process::exit(2);
    }
}
