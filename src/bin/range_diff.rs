//! range_diff: compare two runs' verdicts as sets of time points per valuation
//! (see `tools::range_diff`). Each run is TimelyMon's `-m 1`/`-m 2` output or
//! MonPoly's verbose output, plain or in a driver log, `.zst` or not.
//!
//!   range_diff a.out b.out --facts-in prefix.csv
//!   range_diff new/R6_block_evasion.log.zst monpoly_open_250x/R6_block_evasion.log.zst --ignore-quotes
//!
//! Exit status 0 when the verdicts agree, 1 when they differ, 2 on an error.
extern crate ooomonitor;
extern crate structopt;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use ooomonitor::parser::csv_parser::scan_tp_ts;
use ooomonitor::tools::driver_log::LogLines;
use ooomonitor::tools::prefixed::strip_due_prefix;
use ooomonitor::tools::range_diff::{compare, Quotes, ReadStats, Scope, VerdictRanges};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(
    name = "range_diff",
    about = "Compare two runs' verdicts as time-point sets per valuation"
)]
struct ProgArgs {
    first: PathBuf,
    second: PathBuf,

    /// Compare valuations without their quotes and backslashes: TimelyMon
    /// quotes strings with ', MonPoly with " and escapes with \.
    #[structopt(long)]
    ignore_quotes: bool,

    /// Compare only at the time points that hold a fact of this trace (time
    /// points the trace gives no fact are left out). Due prefixes are skipped.
    #[structopt(long)]
    facts_in: Option<PathBuf>,

    /// Compare only at time points >= this.
    #[structopt(long)]
    from: Option<usize>,

    /// Compare only at time points <= this.
    #[structopt(long)]
    to: Option<usize>,

    /// Differing valuations to print.
    #[structopt(long, default_value = "10")]
    show: usize,
}

/// The time points of `path` that hold a fact, sorted.
fn fact_tps(path: &PathBuf) -> Result<Vec<usize>, String> {
    let f = File::open(path).map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    let mut tps = Vec::new();
    for line in BufReader::with_capacity(1 << 20, f).lines() {
        let line = line.map_err(|e| format!("{}: {e}", path.display()))?;
        if let Some(scanned) = scan_tp_ts(strip_due_prefix(&line)).filter(|s| s.pred.is_some()) {
            tps.push(scanned.tp);
        }
    }
    tps.sort_unstable();
    tps.dedup();
    Ok(tps)
}

fn read(path: &PathBuf, quotes: Quotes) -> Result<VerdictRanges, String> {
    let (ranges, ReadStats { timelymon_lines, monpoly_lines, other_lines }) =
        VerdictRanges::read(LogLines::open(path)?, quotes)?;
    eprintln!(
        "{}: {timelymon_lines} TimelyMon and {monpoly_lines} MonPoly verdict line(s), {other_lines} other line(s) of the monitor",
        path.display()
    );
    Ok(ranges)
}

fn run(args: &ProgArgs) -> Result<bool, String> {
    let scope = Scope {
        fact_tps: args.facts_in.as_ref().map(fact_tps).transpose()?,
        from: args.from.unwrap_or(0),
        to: args.to.unwrap_or(usize::MAX),
    };
    let quotes = if args.ignore_quotes { Quotes::Ignore } else { Quotes::Exact };
    let first = read(&args.first, quotes)?;
    let second = read(&args.second, quotes)?;
    let (v1, t1) = first.totals(&scope);
    let (v2, t2) = second.totals(&scope);
    println!("first:  {v1} valuation(s), {t1} verdict(s) in scope");
    println!("second: {v2} valuation(s), {t2} verdict(s) in scope");
    let diff = compare(&first, &second, &scope, args.show);
    for d in &diff.samples {
        println!(
            "{}: {} only in first (first at {:?}), {} only in second (first at {:?})",
            d.valuation, d.only_first, d.first_only_first, d.only_second, d.first_only_second
        );
    }
    if diff.equal() {
        println!("equal");
    } else {
        println!(
            "DIFFERENT: {} valuation(s), {} verdict(s) only in first, {} only in second",
            diff.differing, diff.only_first, diff.only_second
        );
    }
    Ok(diff.equal())
}

fn main() {
    let args = ProgArgs::from_args();
    match run(&args) {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("range_diff: {e}");
            std::process::exit(2);
        }
    }
}
