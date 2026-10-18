//! What the run lists of the temporal operators share: one search order,
//! the runs a band of time points reaches, and the structural
//! well-formedness of a record list (see [`record`]).

pub mod record;

#[cfg(test)]
mod legacy;
