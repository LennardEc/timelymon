//! Crate-local fast hashing for the hot state maps and exchange partitioning.
//!
//! The profile of the Nokia select shape put ~38% of busy time in SipHash
//! (std's default) hashing `Vec<Constant>` keys. Monitor state is internal
//! data, not an adversarial network input, so DoS-hardened hashing buys
//! nothing here. `FastHasher` uses the FxHash accumulation step (rotate-xor-
//! multiply per word, the rustc compiler's hasher) plus a splitmix64-style
//! finalizer: fx alone has weak low bits (a product's bit i depends only on
//! input bits <= i), and both hashbrown's bucket mask and timely's
//! `hash % peers` exchange routing consume exactly those low bits. The
//! finalizer costs three ops once per hash and makes every output bit depend
//! on every input bit.
//!
//! `FastMap`/`FastSet` are drop-in aliases; construct with `::default()` or
//! `::with_capacity_and_hasher(n, Default::default())` (std's `::new()` /
//! `::with_capacity()` are only defined for the RandomState default).
//! Determinism: no random seed, so hashes agree across workers (required by
//! the exchange contract) and across runs (stable shard assignment).

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};

const SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;

#[derive(Default)]
pub struct FastHasher {
    hash: u64,
}

impl FastHasher {
    #[inline(always)]
    fn add_word(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(SEED);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for chunk in &mut chunks {
            self.add_word(u64::from_le_bytes(chunk.try_into().unwrap()));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rest.len()].copy_from_slice(rest);
            // Fold the length in so "ab" ++ "" and "a" ++ "b" differ.
            tail[7] = rest.len() as u8;
            self.add_word(u64::from_le_bytes(tail));
        }
    }

    #[inline(always)]
    fn write_u8(&mut self, i: u8) {
        self.add_word(i as u64);
    }

    #[inline(always)]
    fn write_u32(&mut self, i: u32) {
        self.add_word(i as u64);
    }

    #[inline(always)]
    fn write_u64(&mut self, i: u64) {
        self.add_word(i);
    }

    #[inline(always)]
    fn write_usize(&mut self, i: usize) {
        self.add_word(i as u64);
    }

    #[inline(always)]
    fn write_i64(&mut self, i: i64) {
        self.add_word(i as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        // Full avalanche so low bits are usable by hashbrown's bucket mask
        // and timely's modulo routing.
        splitmix64_finalize(self.hash)
    }
}

/// The splitmix64 finalizer: a bijection on `u64` in which every output bit
/// depends on every input bit. `FastHasher::finish` and the tooling's
/// `tools::seed::DerivedSeed` both mix through it.
#[inline(always)]
pub fn splitmix64_finalize(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

pub type FastBuild = BuildHasherDefault<FastHasher>;
pub type FastMap<K, V> = HashMap<K, V, FastBuild>;
pub type FastSet<T> = HashSet<T, FastBuild>;

/// Deterministic fast hash of any `Hash` value; the exchanges partition
/// records by it.
#[inline]
pub fn fast_hash<T: std::hash::Hash>(t: &T) -> u64 {
    let mut h = FastHasher::default();
    t.hash(&mut h);
    h.finish()
}

/// Hash of the columns `idx` of `tuple`, equal to `fast_hash` of the vector of those
/// columns (a position past the tuple left out) without building that vector, for element
/// types that use the default per-element `Hash::hash_slice` (such as `Constant`, whose
/// `Hash` is derived; primitive integers override `hash_slice` with a single byte write and
/// would hash differently). `Vec<T>::hash` writes the length prefix through `write_usize`
/// (the `write_length_prefix` default) and then hashes each element; both are reproduced
/// here, so the exchange partitioning computed from this value is identical to the one
/// computed from the materialised key. `Projection::hash` is this hash, so every exchange
/// that routes by a key's columns depends on that equality (`distribute`,
/// `distribute_agg`, the quantifier's exchange), and so do the lazy negated SINCE join's
/// exchanges.
#[inline]
pub fn fast_hash_columns<T: std::hash::Hash>(tuple: &[T], idx: &[usize]) -> u64 {
    let mut h = FastHasher::default();
    let present = idx.iter().filter(|&&i| i < tuple.len()).count();
    h.write_usize(present);
    for &i in idx {
        if let Some(c) = tuple.get(i) {
            c.hash(&mut h);
        }
    }
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::formula_syntax_tree::Constant;

    #[test]
    fn deterministic_across_instances() {
        let key = vec![
            Constant::Str("user2".to_string()),
            Constant::Int(443251317),
        ];
        assert_eq!(fast_hash(&key), fast_hash(&key.clone()));
    }

    #[test]
    fn distinguishes_boundary_splits() {
        // The length fold must keep differently-split byte streams apart.
        let a = vec![Constant::Str("ab".to_string()), Constant::Str("".to_string())];
        let b = vec![Constant::Str("a".to_string()), Constant::Str("b".to_string())];
        assert_ne!(fast_hash(&a), fast_hash(&b));
    }

    #[test]
    fn low_bits_spread_for_sequential_ints() {
        // Exchange routing takes hash % workers: sequential integer keys
        // must not collapse onto one residue class.
        let mut seen = [0usize; 4];
        for i in 0..1000i64 {
            seen[(fast_hash(&Constant::Int(i)) % 4) as usize] += 1;
        }
        for count in seen {
            assert!(count > 150, "skewed low bits: {:?}", seen);
        }
    }

    /// The column hash equals the hash of the gathered key vector.
    #[test]
    fn fast_hash_columns_matches_the_hash_of_the_gathered_key() {
        use crate::core::legacy::gather_skip;
        let tuple = vec![
            Constant::Int(7),
            Constant::Str("x".into()),
            Constant::Int(-3),
            Constant::Str("".into()),
        ];
        let cases: Vec<Vec<usize>> = vec![
            vec![],
            vec![0],
            vec![1, 0],
            vec![3, 3],
            vec![0, 1, 2, 3],
            vec![2, 9],
            vec![9],
        ];
        for idx in cases {
            assert_eq!(
                fast_hash_columns(&tuple, &idx),
                fast_hash(&gather_skip(&tuple, &idx)),
                "idx {:?}",
                idx
            );
        }
        let empty: Vec<Constant> = vec![];
        assert_eq!(fast_hash_columns(&empty, &[]), fast_hash(&gather_skip(&empty, &vec![])));
    }

    #[test]
    fn fastmap_basic() {
        let mut m: FastMap<Vec<Constant>, usize> = FastMap::default();
        m.insert(vec![Constant::Int(1)], 10);
        m.insert(vec![Constant::Str("x".into())], 20);
        assert_eq!(m[&vec![Constant::Int(1)]], 10);
        assert_eq!(m.len(), 2);
    }
}
