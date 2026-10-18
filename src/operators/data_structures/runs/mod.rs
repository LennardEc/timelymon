//! What the run lists of the temporal operators share: one search order,
//! the runs a band of time points reaches, and the structural
//! well-formedness of a record list (see [`record`]); the one way a run list
//! grows (see [`fold`]) and each family's rules for it (see [`rules`]).

pub mod fold;
pub mod record;
pub mod rules;

#[cfg(test)]
mod legacy;
#[cfg(test)]
mod legacy_fold;
#[cfg(test)]
mod fold_tests;
