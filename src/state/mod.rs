//! The keyed state of the temporal operators and the agenda their time paths
//! walk (see [`store`] and [`agenda`]).

pub mod agenda;
#[cfg(test)]
mod legacy;
pub mod store;
#[cfg(test)]
mod test_states;
