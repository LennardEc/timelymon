//! `scale`: the scalability comparison of two TimelyMon binaries on the agreed
//! case-study excerpts (Wikimedia R1-R7 on the 1M-line excerpts, Nokia N1-N8
//! on the permuted excerpt). Each process runs under `/usr/bin/time -l`, the
//! arms are interleaved per lane in a seeded order, an idle guard records (or
//! waits for) a quiet machine, and every process's verdicts are compared with
//! the lane's first clean baseline process. The binary is `src/bin/scale.rs`.
//!
//! - `lanes`: the manifest (formula, signature, input with SHA-256, flags, feed);
//! - `plan`: the interleaved order of the processes;
//! - `guard`: the idle guard;
//! - `runner`: one process (spawn, feed, read verdicts, deadline);
//! - `timing`: `/usr/bin/time -l` figures;
//! - `stats`: medians, spreads, ratios, A/A bands;
//! - `report`: the TSV and Markdown outputs;
//! - `session`: one whole run.

pub mod guard;
pub mod lanes;
pub mod plan;
pub mod report;
pub mod runner;
pub mod session;
pub mod stats;
pub mod timing;
