//! FNV-1a (64 bit): a hash that stays the same across runs, platforms and Rust
//! versions, for seeds and cache keys that must reproduce. (std's
//! `DefaultHasher` may change between Rust releases; the monitor's
//! `FastHasher` is tuned for speed and may change with the monitor.) The one
//! FNV-1a of the tooling: verify's oracle cache keys and seed streams, scale's
//! plan coin and `tools::seed::DerivedSeed`'s labels all hash through it.

use std::hash::Hasher;

const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const PRIME: u64 = 0x0000_0100_0000_01b3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fnv1a {
    hash: u64,
}

impl Default for Fnv1a {
    fn default() -> Self {
        Fnv1a { hash: OFFSET_BASIS }
    }
}

impl Hasher for Fnv1a {
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.hash ^= b as u64;
            self.hash = self.hash.wrapping_mul(PRIME);
        }
    }

    fn finish(&self) -> u64 {
        self.hash
    }
}

impl Fnv1a {
    /// FNV-1a steps from `state` instead of the offset basis (verify's
    /// historical per-run seed starts from its base seed mixed with the run).
    pub const fn continuing(state: u64) -> Fnv1a {
        Fnv1a { hash: state }
    }

    /// The hash of one byte string.
    pub fn of(bytes: &[u8]) -> u64 {
        let mut h = Fnv1a::default();
        h.write(bytes);
        h.finish()
    }

    /// A seed derived from a base seed and a label: FNV-1a over the seed's 8
    /// little-endian bytes, then the label's bytes.
    pub fn seed_for(seed: u64, label: &str) -> u64 {
        let mut h = Fnv1a::default();
        h.write(&seed.to_le_bytes());
        h.write(label.as_bytes());
        h.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        // Published FNV-1a 64 test vectors.
        let of = |s: &str| Fnv1a::of(s.as_bytes());
        assert_eq!(of(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(of("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(of("foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn continuing_from_the_offset_basis_is_the_plain_hash() {
        let mut h = Fnv1a::continuing(OFFSET_BASIS);
        h.write(b"foobar");
        assert_eq!(h.finish(), Fnv1a::of(b"foobar"));
        let mut split = Fnv1a::continuing(Fnv1a::of(b"foo"));
        split.write(b"bar");
        assert_eq!(split.finish(), Fnv1a::of(b"foobar"));
    }

    #[test]
    fn seeds_depend_on_seed_and_label() {
        assert_eq!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(7, "R1"));
        assert_ne!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(7, "R2"));
        assert_ne!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(8, "R1"));
    }
}
