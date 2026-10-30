//! Keys that wait for a timestamp, each filed under the timestamp that wakes
//! it.
//!
//! An operator files a key here when nothing can change it before a
//! timestamp reaches a value of the key's own: the deadline of a NOT SINCE
//! record in the membership mode, the opening of a window [a,*) whose output
//! has not started. A key is filed once, under the timestamp it was filed
//! under last; it leaves when it wakes or the operator takes it out. The
//! key's state says what it waits for, and the operator reads it when the
//! key wakes.

use std::collections::BTreeSet;
use std::hash::Hash;

use crate::building_blocks::fast_hash::FastMap;

/// The keys filed, by the timestamp that wakes them.
#[derive(Debug)]
pub struct WakeIndex<K> {
    /// (timestamp, key), in order.
    filed: BTreeSet<(usize, K)>,
    /// Key -> the timestamp it is filed under.
    at: FastMap<K, usize>,
}

impl<K> Default for WakeIndex<K> {
    fn default() -> Self {
        WakeIndex { filed: BTreeSet::new(), at: FastMap::default() }
    }
}

impl<K: Ord + Hash + Clone> WakeIndex<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Files `key` to wake once a timestamp reaches `at`, in place of where it
    /// was filed before.
    pub fn file(&mut self, at: usize, key: K) {
        match self.at.insert(key.clone(), at) {
            Some(was) if was == at => return,
            Some(was) => {
                self.filed.remove(&(was, key.clone()));
            }
            None => {}
        }
        self.filed.insert((at, key));
    }

    /// Takes `key` out, wherever it is filed.
    pub fn unfile(&mut self, key: &K) {
        if let Some(was) = self.at.remove(key) {
            self.filed.remove(&(was, key.clone()));
        }
    }

    /// Takes out the keys filed at `upto` or below, by their timestamps.
    pub fn wake(&mut self, upto: usize) -> Vec<K> {
        let mut woken = Vec::new();
        while self.filed.first().is_some_and(|(at, _)| *at <= upto) {
            let (_, key) = self.filed.pop_first().expect("a first entry");
            self.at.remove(&key);
            woken.push(key);
        }
        woken
    }

    /// The keys filed.
    pub fn len(&self) -> usize {
        self.at.len()
    }

    /// Whether `key` is filed.
    pub fn is_filed(&self, key: &K) -> bool {
        self.at.contains_key(key)
    }
}

#[cfg(test)]
mod tests {
    use super::WakeIndex;

    #[test]
    fn keys_wake_once_a_timestamp_reaches_theirs() {
        let mut index = WakeIndex::new();
        index.file(10, "a");
        index.file(5, "b");
        index.file(7, "c");
        index.file(12, "c");
        index.file(12, "c");
        assert_eq!(index.len(), 3);
        assert!(index.wake(4).is_empty());
        assert_eq!(index.wake(10), vec!["b", "a"]);
        assert!(index.is_filed(&"c") && !index.is_filed(&"a"));
        index.unfile(&"c");
        index.unfile(&"c");
        assert_eq!(index.len(), 0);
        index.file(usize::MAX, "d");
        assert_eq!(index.wake(usize::MAX), vec!["d"]);
        assert_eq!(index.len(), 0);
    }
}
