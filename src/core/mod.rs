//! Value types shared by every progress reader (sets of time points as
//! runs), the galloping search for the end of a prefix, and the process's
//! diagnostic probes.
//!
//! A module named `core` at the crate root: paths written `core::...` inside
//! the crate's submodules still name the standard `core` crate; only the crate
//! root itself would see this module under that name.

pub mod diag;
pub mod gallop;
pub mod run;

#[cfg(any(test, debug_assertions, feature = "checks"))]
pub(crate) mod legacy;
