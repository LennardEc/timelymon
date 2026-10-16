//! FNV-1a (64 bit): a hash that stays the same across runs, platforms and Rust
//! versions, for seeds and cache keys that must reproduce. (std's
//! `DefaultHasher` may change between Rust releases; the monitor's
//! `FastHasher` is tuned for speed and may change with the monitor.)
//! `src/bin/verify.rs`'s oracle cache key is the same function written inline.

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
        let of = |s: &str| {
            let mut h = Fnv1a::default();
            h.write(s.as_bytes());
            h.finish()
        };
        assert_eq!(of(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(of("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(of("foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn seeds_depend_on_seed_and_label() {
        assert_eq!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(7, "R1"));
        assert_ne!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(7, "R2"));
        assert_ne!(Fnv1a::seed_for(7, "R1"), Fnv1a::seed_for(8, "R1"));
    }
}
