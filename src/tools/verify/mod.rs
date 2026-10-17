//! `verify`'s library: the input of a run as a [`trace::Trace`], the cells
//! and seeded [`schedule::Schedule`]s that permute it truthfully, the
//! in-process run through the monitor's own input feeder, the per-run checks
//! ([`check`]), the child process a run executes in ([`child`]), the plan of
//! an invocation ([`plan`]), the oracles (VeriMon, permutation invariance),
//! the ledger of recorded failure rates ([`ledger`]) and the reports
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
pub use oracle::{OracleChoice, OracleMode, OracleSpec, OracleTpBase, OracleUse};
pub use run::{run_in_process, CapturedRun, MonitorFlags, StepCadence};
pub use schedule::{DelayModel, Delivery, Schedule, ScheduleKnobs, ScheduleStats};
pub use trace::{FactSpan, Trace, TraceFormat, TracePoint, TraceSource, Unit};

/// FNV-1a (64 bit), verify's stable hash: oracle cache keys and the
/// independent random streams of a schedule.
#[derive(Clone, Copy, Debug)]
pub struct Fnv1a(u64);

impl Default for Fnv1a {
    fn default() -> Self {
        Fnv1a(0xcbf29ce484222325)
    }
}

impl Fnv1a {
    pub fn eat(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= *b as u64;
            self.0 = self.0.wrapping_mul(0x100000001b3);
        }
    }

    pub fn finish(self) -> u64 {
        self.0
    }
}
