//! The monitor's input side (the island capabilities, the source guard and
//! the feeder that holds both, shared by `src/bin/main.rs` and `verify`) and
//! the one reader of an activation's input frontiers (`frontiers`) as
//! settled sets (`settled`), a LETPAST operator's split of them into
//! deadlock-safe and feedback inputs (`cycle`), what an operator still owes,
//! published as its capability set (`owed`), what it has computed and not
//! yet sent, and how it sends it (`output`), the time input's messages as
//! operators read them (`time_message`), and under `--tp-eq-ts` the time
//! points of the trace (`trace_domain`), and the timely configuration every
//! run uses (`timely_config`).

#[cfg(test)]
pub(crate) mod frontier_domain;
pub mod cycle;
pub mod frontiers;
pub mod input;
pub mod island_inputs;
pub mod output;
pub mod owed;
pub mod settled;
pub mod source_guard;
pub mod time_message;
pub mod timely_config;
pub mod trace_domain;

pub use input::{release_drain, warm_up_timestamps, DataHandle, FactFed, HighestNamed, InputFeeder, TimeHandle};
pub use island_inputs::IslandInputs;
pub use source_guard::{SourceCounters, SourceGuard, SOURCE_GUARD_WARN_CAP};
pub use time_message::TimeMessage;
pub use timely_config::timely_config;
pub use trace_domain::TraceDomain;
