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
use crate::tools::stable_hash::Fnv1a;
use rand::rngs::StdRng;
use rand::SeedableRng;

/// splitmix64's golden-ratio increment (also the run multiplier of verify's
/// historical per-run seed).
pub const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;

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
        self.index(Fnv1a::of(label.as_bytes()))
    }

    pub fn value(self) -> u64 {
        self.0
    }

    pub fn rng(self) -> StdRng {
        StdRng::seed_from_u64(self.0)
    }
}

/// A base seed as a person names it (verify's `--seed`, the tests'
/// `TIMELYMON_TEST_SEED`): a decimal u64, a `0x`-hex u64, or `random`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeedBase {
    Fixed(u64),
    Random,
}

impl SeedBase {
    pub fn parse(text: &str) -> Result<SeedBase, String> {
        let text = text.trim();
        if text.eq_ignore_ascii_case("random") {
            return Ok(SeedBase::Random);
        }
        let parsed = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
            Some(hex) => u64::from_str_radix(hex, 16),
            None => text.parse::<u64>(),
        };
        parsed
            .map(SeedBase::Fixed)
            .map_err(|e| format!("{text:?}: expected a decimal u64, a 0x-hex u64 or `random` ({e})"))
    }

    /// The base value. A random base is drawn from the clock and handed to
    /// `announce` first, so the caller prints it where its run is replayed from.
    pub fn resolve(self, announce: impl FnOnce(u64)) -> u64 {
        match self {
            SeedBase::Fixed(base) => base,
            SeedBase::Random => {
                let base = DerivedSeed::from_clock().value();
                announce(base);
                base
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::RngExt;

    #[test]
    fn base_parses_decimal_hex_and_random() {
        assert_eq!(SeedBase::parse("42"), Ok(SeedBase::Fixed(42)));
        assert_eq!(SeedBase::parse(" 0x2a "), Ok(SeedBase::Fixed(42)));
        assert_eq!(SeedBase::parse("0X7E575EED00000001"), Ok(SeedBase::Fixed(0x7E57_5EED_0000_0001)));
        assert_eq!(SeedBase::parse("18446744073709551615"), Ok(SeedBase::Fixed(u64::MAX)));
        assert_eq!(SeedBase::parse("random"), Ok(SeedBase::Random));
        assert_eq!(SeedBase::parse("RANDOM"), Ok(SeedBase::Random));
        for bad in ["", "-1", "0x", "0xg", "12a", "18446744073709551616"] {
            assert!(SeedBase::parse(bad).is_err(), "{bad:?} parsed");
        }
    }

    #[test]
    fn a_fixed_base_resolves_silently_and_a_random_one_is_announced() {
        assert_eq!(SeedBase::Fixed(7).resolve(|_| panic!("a fixed base is not announced")), 7);
        let mut announced = None;
        let drawn = SeedBase::Random.resolve(|b| announced = Some(b));
        assert_eq!(announced, Some(drawn));
    }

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
