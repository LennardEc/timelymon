//! A multiset of values that answers its lowest one.

use std::collections::BTreeMap;

/// A multiset of `usize` values, such as the window starts of the keys an
/// operator holds, kept as a count per value: a value is held while its
/// count is above 0.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CountedSet {
    counts: BTreeMap<usize, u32>,
}

impl CountedSet {
    /// One more copy of `v`.
    pub fn add(&mut self, v: usize) {
        *self.counts.entry(v).or_insert(0) += 1;
    }

    /// One copy of `v` fewer: the last copy takes `v` out. A value that is
    /// not held is left as it is.
    pub fn remove(&mut self, v: usize) {
        if let Some(n) = self.counts.get_mut(&v) {
            *n -= 1;
            if *n == 0 {
                self.counts.remove(&v);
            }
        }
    }

    /// The lowest value held.
    pub fn min(&self) -> Option<usize> {
        self.counts.keys().next().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::CountedSet;
    use crate::core::legacy::count_starts;
    use std::collections::BTreeMap;

    #[derive(Clone, Copy, Debug)]
    enum Op {
        Add(usize),
        Remove(usize),
    }

    fn walk(set: &CountedSet, counts: &BTreeMap<usize, u32>, path: &mut Vec<Op>, seen: &mut usize) {
        *seen += 1;
        assert_eq!(&set.counts, counts, "after {path:?}");
        assert_eq!(set.min(), counts.keys().next().copied(), "after {path:?}");
        if path.len() == 6 {
            return;
        }
        for v in 0..=3 {
            for op in [Op::Add(v), Op::Remove(v)] {
                let (mut set, mut counts) = (set.clone(), counts.clone());
                match op {
                    Op::Add(v) => {
                        set.add(v);
                        count_starts(&mut counts, None, Some(v));
                    }
                    Op::Remove(v) => {
                        set.remove(v);
                        count_starts(&mut counts, Some(v), None);
                    }
                }
                path.push(op);
                walk(&set, &counts, path, seen);
                path.pop();
            }
        }
    }

    /// Every sequence of at most six adds and removes of 0..=3 (299,593),
    /// removes of values not held included: the counts and the lowest value
    /// equal those of the due index's frozen start counting after every
    /// step.
    #[test]
    fn adds_and_removes_count_as_the_start_counting_did() {
        let mut seen = 0;
        walk(&CountedSet::default(), &BTreeMap::new(), &mut Vec::new(), &mut seen);
        assert_eq!(seen, (0..=6).map(|k| 8usize.pow(k)).sum::<usize>());
    }
}
