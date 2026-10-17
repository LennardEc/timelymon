//! Seeds derived from one base seed, for the random choices of the tooling and
//! the tests.
//!
//! A run that makes several independent random choices (the arrival orders of a
//! test's lhs and rhs, the shuffles of successive calls in one test) takes each
//! from its own stream, derived from the base seed by a path of labels and
//! indices. A stream depends only on the base and its path, never on how many
//! draws other streams made or in which order threads ran, so every choice
//! replays from the base seed alone.
//!
//! The derivation is part of what a recorded seed means: changing it changes
//! what every replay hint reproduces. The `known_answers` test pins it.

use crate::building_blocks::fast_hash::splitmix64_finalize;
use rand::rngs::StdRng;
use rand::SeedableRng;

/// splitmix64's golden-ratio increment.
const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// A seed and the path that derived it from a base seed.
///
/// For a fixed seed, `index` and `label` map distinct inputs to distinct seeds
/// (`index` exactly, as a composition of bijections; `label` up to FNV-1a
/// collisions of the label bytes), and the path order matters:
/// `label(a).label(b)` differs from `label(b).label(a)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DerivedSeed(u64);

impl DerivedSeed {
    pub const fn new(base: u64) -> DerivedSeed {
        DerivedSeed(base)
    }

    /// A base drawn from the wall clock and the process id, for a run that asks
    /// for a random seed. The caller prints it so the run can be replayed.
    pub fn from_clock() -> DerivedSeed {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        DerivedSeed(nanos).index(u64::from(std::process::id()))
    }

    /// The sub-stream `index` of this seed.
    pub fn index(self, index: u64) -> DerivedSeed {
        let word = splitmix64_finalize(index.wrapping_add(GAMMA));
        DerivedSeed(splitmix64_finalize(self.0.wrapping_add(GAMMA) ^ word))
    }

    /// The sub-stream named `label`.
    pub fn label(self, label: &str) -> DerivedSeed {
        let word = label
            .bytes()
            .fold(FNV_OFFSET, |h, b| (h ^ u64::from(b)).wrapping_mul(FNV_PRIME));
        self.index(word)
    }

    pub fn value(self) -> u64 {
        self.0
    }

    pub fn rng(self) -> StdRng {
        StdRng::seed_from_u64(self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::RngExt;

    /// Pins the derivation: these values are what recorded seeds and replay
    /// hints mean. A change here must be deliberate.
    #[test]
    fn known_answers() {
        assert_eq!(DerivedSeed::new(0).index(0).value(), 0x0397_ab29_7406_81d9);
        assert_eq!(DerivedSeed::new(1).index(1).value(), 0xc3d2_f46d_90c1_8273);
        assert_eq!(DerivedSeed::new(1).label("lhs").value(), 0x8bc0_03b7_055a_9c27);
        assert_eq!(DerivedSeed::new(1).label("a").label("b").value(), 0x7612_199f_349b_745c);
    }

    #[test]
    fn distinct_paths_give_distinct_seeds() {
        let base = DerivedSeed::new(0x7E57_5EED_0000_0001);
        let mut seen = std::collections::HashSet::new();
        for i in 0..1000 {
            assert!(seen.insert(base.index(i).value()), "index {} collides", i);
        }
        assert_ne!(base.label("a").label("b"), base.label("b").label("a"));
        assert_ne!(base.label("lhs"), base.label("rhs"));
        assert_ne!(base.label(""), base);
        assert_ne!(DerivedSeed::new(1).index(0), DerivedSeed::new(2).index(0));
    }

    #[test]
    fn same_path_same_draws() {
        let draws = |seed: DerivedSeed| -> Vec<u64> {
            let mut rng = seed.rng();
            (0..8).map(|_| rng.random::<u64>()).collect()
        };
        let path = |i: u64| DerivedSeed::new(42).label("t").index(i);
        assert_eq!(draws(path(3)), draws(path(3)));
        assert_ne!(draws(path(3)), draws(path(4)));
    }
}
