//! What an operator has seen at each time point: the source's facts, so that
//! a repeated fact goes out once, and a cross product's tuples of each side,
//! which the other side's tuples at the same time point combine with. The
//! entries of a time point go when the operator knows nothing can arrive
//! there any more: the source removes each settled time point, a cross
//! product every time point below both inputs' frontiers.

use crate::building_blocks::fast_hash::{FastMap, FastSet};
use std::collections::hash_map::Entry;
use std::hash::Hash;

/// The items seen at each time point (module doc).
pub struct TpStash<T> {
    by_tp: FastMap<usize, FastSet<T>>,
    /// The capacity a time point's set starts with. A set's capacity fixes
    /// the order it iterates in, and with it the order a cross product sends
    /// its tuples in, so each site keeps its own.
    capacity: usize,
}

impl<T: Hash + Eq + Clone> TpStash<T> {
    pub fn new(capacity: usize) -> Self {
        TpStash { by_tp: FastMap::default(), capacity }
    }

    /// Adds `item` at `tp`; false when it was there already. A full set grows
    /// on an insert even of an item it holds, which reorders it; this one
    /// grows only for a new item (the source's dedup, which iterates nothing).
    pub fn insert_new(&mut self, tp: usize, item: &T) -> bool {
        match self.by_tp.entry(tp) {
            Entry::Occupied(mut at) => {
                if at.get().contains(item) {
                    return false;
                }
                at.get_mut().insert(item.clone());
                true
            }
            Entry::Vacant(at) => {
                let mut set = FastSet::with_capacity_and_hasher(self.capacity, Default::default());
                set.insert(item.clone());
                at.insert(set);
                true
            }
        }
    }

    /// Adds `item` at `tp` as the set's own insert does, which can grow a full
    /// set and so reorder it even when `item` is there already; false then.
    /// A cross product sends a time point's tuples in its sets' order, so it
    /// inserts this way, as it always did.
    pub fn insert(&mut self, tp: usize, item: T) -> bool {
        let capacity = self.capacity;
        self.by_tp
            .entry(tp)
            .or_insert_with(|| FastSet::with_capacity_and_hasher(capacity, Default::default()))
            .insert(item)
    }

    /// The items seen at `tp`.
    pub fn get(&self, tp: usize) -> Option<&FastSet<T>> {
        self.by_tp.get(&tp)
    }

    /// Forgets the items of `tp`.
    pub fn remove(&mut self, tp: usize) {
        self.by_tp.remove(&tp);
    }

    /// Forgets the items of every time point below `bound`.
    pub fn retain_from(&mut self, bound: usize) {
        self.by_tp.retain(|tp, _| *tp >= bound);
    }
}

#[cfg(test)]
mod tests {
    use super::TpStash;
    use crate::building_blocks::fast_hash::{FastMap, FastSet};

    /// The stash against the maps of sets it replaces, on a script of inserts,
    /// removes and cuts, for both capacities in use: `insert` against the
    /// cross products', which insert every item (a full set grows on an item
    /// it holds, and reorders), `insert_new` against the source's, which
    /// looks first. The same answers, and every time point's set iterates in
    /// the same order.
    #[test]
    fn the_stash_is_the_map_of_sets_it_replaces() {
        for capacity in [0, 8] {
            let mut cross: TpStash<u32> = TpStash::new(capacity);
            let mut source: TpStash<u32> = TpStash::new(capacity);
            let mut cross_map: FastMap<usize, FastSet<u32>> = FastMap::default();
            let mut source_map: FastMap<usize, FastSet<u32>> = FastMap::default();
            let mut x: u64 = 0x5EED | 1;
            let mut rng = |m: u64| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (x >> 33) % m
            };
            let fresh = || FastSet::with_capacity_and_hasher(capacity, Default::default());
            for _ in 0..5_000 {
                let tp = rng(40) as usize;
                match rng(10) {
                    0 => {
                        cross.remove(tp);
                        source.remove(tp);
                        cross_map.remove(&tp);
                        source_map.remove(&tp);
                    }
                    1 => {
                        cross.retain_from(tp);
                        source.retain_from(tp);
                        cross_map.retain(|t, _| *t >= tp);
                        source_map.retain(|t, _| *t >= tp);
                    }
                    _ => {
                        let item = rng(30) as u32;
                        let new = cross_map.entry(tp).or_insert_with(fresh).insert(item);
                        assert_eq!(cross.insert(tp, item), new, "insert {item} at {tp}");
                        let set = source_map.entry(tp).or_insert_with(fresh);
                        let new = !set.contains(&item);
                        if new {
                            set.insert(item);
                        }
                        assert_eq!(source.insert_new(tp, &item), new, "insert_new {item} at {tp}");
                    }
                }
                for t in 0..40 {
                    let order = |s: Option<&FastSet<u32>>| s.map(|s| s.iter().copied().collect::<Vec<u32>>());
                    assert_eq!(order(cross.get(t)), order(cross_map.get(&t)), "insert, time point {t}");
                    assert_eq!(order(source.get(t)), order(source_map.get(&t)), "insert_new, time point {t}");
                }
            }
        }
    }
}
