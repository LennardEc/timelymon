//! `verify`'s library: the input of a run as a [`trace::Trace`], the cells
//! and seeded [`schedule::Schedule`]s that permute it truthfully, the
//! in-process run through the monitor's own input feeder, the per-run checks
//! ([`check`]), the child process a run executes in ([`child`]), the plan of
//! an invocation ([`plan`]), the oracles (VeriMon, permutation invariance),
//! the ledger of recorded cells ([`ledger`]) and the reports
//! ([`report`]). `src/bin/verify.rs` is the command line on top.

pub mod cell;
pub mod check;
pub mod child;
pub mod ledger;
pub mod oracle;
pub mod plan;
pub mod process;
pub mod report;
pub mod run;
pub mod schedule;
pub mod trace;

pub use cell::{Cell, ClaimMode, Dimension, InputMode, TsPlacement};
pub use oracle::{LogTimestamps, OracleChoice, OracleMode, OracleSpec, OracleTpBase, OracleUse};
pub use run::{run_in_process, CapturedRun, MonitorFlags, StepCadence};
pub use schedule::{DelayModel, Delivery, Schedule, ScheduleKnobs, ScheduleStats, TimestampSource};
pub use trace::{FactSpan, Trace, TraceFormat, TracePoint, TraceSource, Unit};
