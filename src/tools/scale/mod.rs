//! `scale`: the scalability comparison of two TimelyMon binaries on the agreed
//! case-study excerpts (Wikimedia R1-R7 on the 1M-line excerpts, Nokia N1-N8
//! on the permuted excerpt). An untimed byte pass first compares both binaries'
//! stdout and exit status on every lane (`bytes`); the timed processes follow
//! only if it is clean. Each timed process runs under the host's meter
//! (`time -l` on macOS, `perf stat` around GNU time on Linux), the arms are
//! interleaved per lane in a seeded order, an idle guard records (or waits for)
//! a quiet machine, and every process's verdicts are compared with the lane's
//! first clean baseline process. The binary is `src/bin/scale.rs`.
//!
//! - `bytes`: the untimed byte pass before the timed processes (stdout and exit
//!   status of both binaries on every lane, SETTLED lines included);
//! - `lanes`: the manifest (formula, signature, input with SHA-256, flags, feed);
//! - `plan`: the interleaved order of the processes;
//! - `guard`: the idle guard;
//! - `runner`: one process (spawn, feed, read verdicts, deadline);
//! - `timing`: the meter and its figures;
//! - `stats`: medians, spreads, ratios, A/A bands;
//! - `report`: the TSV and Markdown outputs;
//! - `session`: one whole run.

pub mod bytes;
pub mod guard;
pub mod lanes;
pub mod plan;
pub mod report;
pub mod runner;
pub mod session;
pub mod stats;
pub mod timing;
