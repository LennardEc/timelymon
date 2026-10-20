//! What the run lists of the temporal operators share: one search order,
//! the runs a band of time points reaches, and the structural
//! well-formedness of a record list (see [`record`]); the one way a run list
//! grows (see [`fold`]) and each family's rules for it (see [`rules`]); the
//! time points that wait for a timestamp (see [`parked`]); and the driver that
//! inserts the betas of transmitted ranges (see [`range_insert`]).

pub mod fold;
pub mod parked;
pub mod range_insert;
pub mod record;
pub mod rules;

#[cfg(test)]
mod legacy;
#[cfg(test)]
mod legacy_fold;
#[cfg(test)]
pub(crate) mod legacy_parked;
#[cfg(test)]
mod fold_tests;
#[cfg(test)]
mod parked_tests;
