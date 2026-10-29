//! Value types shared by every progress reader (sets of time points as
//! runs), the galloping search for the end of a prefix, the process's
//! diagnostic probes, the stop of a run on an input it cannot go on with, and
//! the types the operators share: the end of stream read from the time points
//! an input delivered, a counted multiset, and projections of tuples with the
//! routing of tuples to workers by key.
//!
//! A module named `core` at the crate root: paths written `core::...` inside
//! the crate's submodules still name the standard `core` crate; only the crate
//! root itself would see this module under that name.

pub mod counted;
pub mod diag;
pub mod gallop;
pub mod high_water;
pub mod projection;
pub mod run;
pub mod stop;
pub mod tp_stash;

#[cfg(any(test, debug_assertions, feature = "checks"))]
pub(crate) mod legacy;
