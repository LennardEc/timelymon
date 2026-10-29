extern crate ooomonitor;
extern crate structopt;

use ooomonitor::tools::walk_probe::write_walk_probe;
use std::io::{self, BufWriter};
use structopt::StructOpt;

/// Generates a walk-probe trace on stdout: `idle` keys touched once at time
/// point 0, then `tps` time points of one hot key (see tools::walk_probe).
#[derive(Debug, StructOpt)]
#[structopt(name = "walk_probe", about = "Trace exposing per-timestamp visits of idle keys")]
pub struct ProgArgs {
    /// Number of idle keys.
    #[structopt(long)]
    idle: usize,

    /// Predicates of the idle keys' facts at time point 0, comma-separated.
    #[structopt(long, use_delimiter = true)]
    idle_preds: Vec<String>,

    /// Predicates of the hot key's facts at every time point, comma-separated.
    #[structopt(long, use_delimiter = true)]
    hot_preds: Vec<String>,

    /// Number of time points.
    #[structopt(long)]
    tps: usize,

    /// Timestamp increment per time point.
    #[structopt(long, default_value = "1")]
    ts_step: usize,
}

fn main() -> io::Result<()> {
    let args = ProgArgs::from_args();
    let stdout = io::stdout();
    let mut out = BufWriter::new(stdout.lock());
    write_walk_probe(&mut out, args.idle, &args.idle_preds, &args.hot_preds, args.tps, args.ts_step)
}
