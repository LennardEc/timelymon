//! The keyed store of a temporal operator: each key's state in a map and,
//! when the operator keeps one, the agenda of its time path beside it
//! ([`super::agenda`]). A SINCE [0,b] key whose verdicts may come in any
//! order keeps one of its own, of its subscribers, each filed at its reach
//! (`variant_0_b::Reach`).
//!
//! The store keeps the agenda in step with the map: every method that hands
//! out a state to change refiles the key when its slot moved (`upsert`, the
//! walks, `for_each_mut`, `retain`, `retain_key`), and `retain` and
//! `retain_key` take the keys they drop out at their slots. The exceptions
//! are `upsert_keeping_slot`, for a change that cannot move the slot (debug
//! builds check that it did not), and `iter_mut`, for a caller that moves no
//! slot. A store reads a key's slot only to keep its agenda: a store without
//! one reads none.
//!
//! The map is the operators' `FastMap`, built with the capacity 8 they built
//! theirs with (a store of subscribers with none, `with_capacity`), and it
//! changes only by an insert when `upsert` or `upsert_keeping_slot` meets a
//! new key and by `retain` and `retain_key`, which drop keys as the map's own
//! `retain` and `remove` do. Its order, which the walk over every key,
//! `for_each_mut` and `retain` follow, is therefore the order the operator's
//! own map had under the same inserts and removes.
//!
//! The map holds each key once, shared (`Rc`) with the agenda, which holds no
//! copy. A shared key hashes and compares as the key does, so the map's order
//! is the plain map's, and a lookup takes the key borrowed.
//!
//! Test builds also have `indexed`, whether the store keeps an agenda, and
//! `remove`, which takes a key out of the map and out of the agenda at its
//! slot; no operator calls either. Test, debug and checks builds have `get`,
//! which the checks of a structure read a state by.

use std::rc::Rc;

use crate::building_blocks::fast_hash::FastMap;
use crate::state::agenda::{AgendaKey, AgendaSlot, Banded, KeyAgenda, Stale};

/// Whether `upsert` found the key in the store or created it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
    New,
    Existing,
}

/// The states of an operator's keys and the agenda of its time path (module
/// doc).
pub struct KeyedStore<K: AgendaKey, S> {
    map: FastMap<Rc<K>, S>,
    agenda: Option<KeyAgenda<K>>,
}

/// `key`, filed at `from`, moves to `to` in `agenda`; a key filed nowhere is
/// filed under the store's shared key, which `map` holds.
fn refile<K: AgendaKey, S>(agenda: &mut KeyAgenda<K>, map: &FastMap<Rc<K>, S>, key: &K, from: Option<usize>, to: Option<usize>) {
    match (from, to) {
        (Some(from), to) => agenda.refile(key, from, to),
        (None, Some(_)) => {
            let (shared, _) = map.get_key_value(key).expect("the store holds the key it refiles");
            agenda.file(shared, to);
        }
        (None, None) => {}
    }
}

impl<K: AgendaKey, S: AgendaSlot> KeyedStore<K, S> {
    /// An empty store, with an agenda when `indexed`.
    pub fn new(indexed: bool) -> Self {
        Self::with_capacity(8, indexed)
    }

    /// An empty store whose map has room for `capacity` keys, with an agenda
    /// when `indexed`. With room for none it allocates nothing until its
    /// first key.
    pub fn with_capacity(capacity: usize, indexed: bool) -> Self {
        KeyedStore {
            map: FastMap::with_capacity_and_hasher(capacity, Default::default()),
            agenda: indexed.then(KeyAgenda::new),
        }
    }

    /// Whether the store keeps an agenda.
    #[cfg(test)]
    pub fn indexed(&self) -> bool {
        self.agenda.is_some()
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Runs `f` on the state of `key`, which `init` creates when the store
    /// does not hold the key (`Entry::New`), and refiles the key at the slot
    /// `f` leaves the state at. A key the store holds costs one hash (two
    /// when it gets a slot it had none of); a new one two and one copy of the
    /// key, which the agenda shares.
    pub fn upsert<R>(&mut self, key: &K, init: impl FnOnce() -> S, f: impl FnOnce(&mut S, Entry) -> R) -> R {
        let KeyedStore { map, agenda } = self;
        if let Some(state) = map.get_mut(key) {
            let Some(agenda) = agenda else {
                return f(state, Entry::Existing);
            };
            let from = state.slot();
            let out = f(state, Entry::Existing);
            let to = state.slot();
            if from != to {
                refile(agenda, map, key, from, to);
            }
            return out;
        }
        let shared = Rc::new(key.clone());
        let state = map.entry(Rc::clone(&shared)).or_insert_with(init);
        let out = f(state, Entry::New);
        if let Some(agenda) = agenda {
            agenda.file(&shared, state.slot());
        }
        out
    }

    /// `upsert` for a change that cannot move the key's slot: `f` leaves a
    /// key the store holds at the slot it had and a new key without one (the
    /// alphas of NOT SINCE and NOT UNTIL, which change no subscriber), so the
    /// store reads no slot and files nothing. Debug builds of a store with an
    /// agenda check that the slot did not move. A key the store holds costs
    /// one hash, a new one two and a clone of the key for the map.
    pub fn upsert_keeping_slot<R>(&mut self, key: &K, init: impl FnOnce() -> S, f: impl FnOnce(&mut S, Entry) -> R) -> R {
        let checks = cfg!(debug_assertions) && self.agenda.is_some();
        if let Some(state) = self.map.get_mut(key) {
            let from = if checks { state.slot() } else { None };
            let out = f(state, Entry::Existing);
            if checks {
                assert_eq!(state.slot(), from, "an insert that keeps the slot moved the key {key:?}");
            }
            return out;
        }
        let state = self.map.entry(Rc::new(key.clone())).or_insert_with(init);
        let out = f(state, Entry::New);
        if checks {
            assert_eq!(state.slot(), None, "an insert that keeps the slot gave the new key {key:?} one");
        }
        out
    }

    /// Visits every key, in the map's order. A store with an agenda passes
    /// over the keys whose state rejects the band `lo..hi`, as the walk over
    /// its agenda does, and refiles each visited key whose slot moved; a
    /// store without one visits every key (its operator's states reject no
    /// band, or it skips its time path).
    pub fn walk_all(&mut self, lo: usize, hi: usize, visit: impl FnMut(&K, &mut S))
    where
        S: Banded,
    {
        self.each(|state| state.band_reject(lo, hi), visit);
    }

    /// The walk over the agenda's keys filed at `lo` or above
    /// (`KeyAgenda::walk_band`). The store must keep an agenda. `op` names
    /// the caller in the message of the check of debug builds.
    pub fn walk_band(&mut self, lo: usize, hi: usize, stale: Stale, op: &str, visit: impl FnMut(&K, &mut S))
    where
        S: Banded,
    {
        let KeyedStore { map, agenda } = self;
        agenda.as_mut().expect("a walk over the agenda of a store without one").walk_band(lo, hi, map, stale, op, visit);
    }

    /// The state of `key`, for a reader that leaves its slot as it is.
    pub fn get_mut(&mut self, key: &K) -> Option<&mut S> {
        self.map.get_mut(key)
    }

    /// The state of `key`, for the checks.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub fn get(&self, key: &K) -> Option<&S> {
        self.map.get(key)
    }

    /// The lowest slot a key is filed at; `None` without an agenda.
    pub fn lowest_slot(&self) -> Option<usize> {
        self.agenda.as_ref().and_then(KeyAgenda::lowest_slot)
    }

    /// The walk over the agenda's keys filed at `ceiling` or below
    /// (`KeyAgenda::walk_through`). The store must keep an agenda.
    pub fn walk_through(&mut self, ceiling: usize, stale: Stale, visit: impl FnMut(&K, &mut S)) {
        let KeyedStore { map, agenda } = self;
        agenda.as_mut().expect("a walk over the agenda of a store without one").walk_through(ceiling, map, stale, visit);
    }

    /// Runs `f` on every key, in the map's order, and refiles each key whose
    /// slot `f` moved.
    pub fn for_each_mut(&mut self, f: impl FnMut(&K, &mut S)) {
        self.each(|_| false, f);
    }

    /// Every key and its state, in the map's order, for a caller that moves
    /// no slot (the check of a skipped sweep, which asserts that the sweep
    /// changes no key): nothing refiles a key whose slot moves here.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut S)> {
        self.map.iter_mut().map(|(key, state)| (&**key, state))
    }

    /// Takes `key` and its state out of the store, and out of the agenda at
    /// the state's slot.
    #[cfg(test)]
    pub fn remove(&mut self, key: K) -> Option<S> {
        let state = self.map.remove(&key)?;
        if let Some(agenda) = &mut self.agenda {
            agenda.remove(&key, state.slot());
        }
        Some(state)
    }

    /// Checks that the agenda, when the store keeps one, files exactly the
    /// keys whose state has a slot, each once, at that slot. `op` names the
    /// caller.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub fn check_coherent(&self, op: &str) {
        if let Some(agenda) = &self.agenda {
            agenda.check_coherent(&self.map, op);
        }
    }

    /// Runs `f` on every key, in the map's order; with an agenda, passes over
    /// the keys `skip` rejects and refiles each visited key whose slot moved.
    fn each(&mut self, mut skip: impl FnMut(&S) -> bool, mut f: impl FnMut(&K, &mut S)) {
        let KeyedStore { map, agenda } = self;
        match agenda {
            None => map.iter_mut().for_each(|(key, state)| f(key, state)),
            Some(agenda) => map.iter_mut().for_each(|(key, state)| {
                if skip(state) {
                    return;
                }
                let from = state.slot();
                f(key, state);
                match (from, state.slot()) {
                    (Some(from), to) => agenda.refile(key, from, to),
                    (None, to) => agenda.file(key, to),
                }
            }),
        }
    }

    /// Runs `f` on every key, in the map's order, and keeps the keys for
    /// which it returns true. The others leave the map, as the map's own
    /// `retain` drops them, and the agenda at the slot their state had
    /// before `f`; a kept key whose slot `f` moved is refiled.
    pub fn retain(&mut self, mut f: impl FnMut(&K, &mut S) -> bool) {
        let KeyedStore { map, agenda } = self;
        match agenda {
            None => map.retain(|key, state| f(key, state)),
            Some(agenda) => map.retain(|key, state| {
                let from = state.slot();
                let keep = f(key, state);
                if !keep {
                    agenda.remove(key, from);
                    return false;
                }
                match (from, state.slot()) {
                    (Some(from), to) => agenda.refile(key, from, to),
                    (None, to) => agenda.file(key, to),
                }
                true
            }),
        }
    }

    /// `retain` for the one key `key` (the visit of a due window): runs `f`
    /// on its state and keeps the key when it returns true, refiled when `f`
    /// moved its slot; otherwise the key leaves the map, and the agenda at the
    /// slot its state had before `f`. `None` when the store does not hold the
    /// key, else whether it kept it. A kept key costs one hash; a store
    /// without an agenda reads no slot.
    pub fn retain_key(&mut self, key: &K, f: impl FnOnce(&mut S) -> bool) -> Option<bool> {
        let KeyedStore { map, agenda } = self;
        let state = map.get_mut(key)?;
        let Some(agenda) = agenda else {
            let keep = f(state);
            if !keep {
                map.remove(key);
            }
            return Some(keep);
        };
        let from = state.slot();
        let keep = f(state);
        if keep {
            let to = state.slot();
            if from != to {
                refile(agenda, map, key, from, to);
            }
        } else {
            map.remove(key);
            agenda.remove(key, from);
        }
        Some(keep)
    }
}

#[cfg(test)]
mod tests {
    //! `upsert` against the insert of a record it replaces, `walk_all`
    //! against the walks over every key (`super::super::legacy`), on stores
    //! built by random inserts and removes; the hashes an insert costs; the
    //! order of `for_each_mut` and `iter_mut`; `retain` and `retain_key`
    //! against the map's own `retain`; `upsert_keeping_slot` against the
    //! map's insert; and which calls read a slot.

    use std::cell::Cell as Counter;
    use std::collections::BTreeSet;
    use std::hash::{Hash, Hasher};

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::{Entry, KeyedStore};
    use crate::building_blocks::fast_hash::FastMap;
    use crate::state::agenda::{AgendaKey, AgendaSlot, KeyAgenda, Stale};
    use crate::state::legacy;
    use crate::state::test_states::{visit, Cell, Key};

    /// A store and the map and pairs the operators kept, after the same
    /// random history of inserts of records and removes of keys.
    struct Twins {
        store: KeyedStore<Key, Cell>,
        map: FastMap<Key, Cell>,
        pairs: BTreeSet<(usize, Key)>,
    }

    fn slot(rng: &mut StdRng) -> Option<usize> {
        rng.random_bool(0.85).then(|| rng.random_range(0..10))
    }

    impl Twins {
        fn new(indexed: bool) -> Self {
            Twins {
                store: KeyedStore::new(indexed),
                map: FastMap::with_capacity_and_hasher(8, Default::default()),
                pairs: BTreeSet::new(),
            }
        }

        /// An insert of a record for `key` that leaves its state at `to`:
        /// whether the store and the frozen insert found it new.
        fn insert(&mut self, key: Key, to: Option<usize>) -> (Entry, bool) {
            let fresh = || Cell { slot: None, rejects: false, next: None };
            let entry = self.store.upsert(&key, fresh, |cell, entry| {
                cell.slot = to;
                entry
            });
            let indexed = self.store.indexed();
            let new = legacy::record_insert(&key, indexed, &mut self.map, &mut self.pairs, fresh, |cell, new| {
                cell.slot = to;
                new
            });
            (entry, new)
        }

        /// The removal of `key`, as the clean-up removes a key: from the map,
        /// then from the pairs at its slot.
        fn remove(&mut self, key: Key) -> (Option<Cell>, Option<Cell>) {
            let removed = self.map.remove(&key);
            if let Some(slot) = removed.as_ref().and_then(|cell| cell.slot) {
                if self.store.indexed() {
                    self.pairs.remove(&(slot, key));
                }
            }
            (self.store.remove(key), removed)
        }

        /// A random history of `steps` inserts and removes over `keys` keys.
        fn history(&mut self, rng: &mut StdRng, keys: u8, steps: usize, ctx: &dyn Fn() -> String) {
            for _ in 0..steps {
                let key = Key(rng.random_range(0..keys));
                if rng.random_bool(0.75) {
                    let to = slot(rng);
                    let (entry, new) = self.insert(key, to);
                    assert_eq!(entry == Entry::New, new, "entry of {key:?}: {}", ctx());
                } else {
                    let (store, map) = self.remove(key);
                    assert_eq!(store, map, "removed {key:?}: {}", ctx());
                }
                self.assert_alike(ctx);
            }
        }

        /// The store holds the map's keys and states in the map's order, and
        /// its agenda the pairs, or none when it keeps no agenda.
        fn assert_alike(&mut self, ctx: &dyn Fn() -> String) {
            let ours: Vec<(Key, Cell)> = self.store.iter_mut().map(|(k, c)| (*k, c.clone())).collect();
            let theirs: Vec<(Key, Cell)> = self.map.iter().map(|(k, c)| (*k, c.clone())).collect();
            assert_eq!(ours, theirs, "map: {}", ctx());
            match self.store.agenda.as_ref().map(KeyAgenda::pairs) {
                Some(pairs) => assert_eq!(pairs, self.pairs, "agenda: {}", ctx()),
                None => assert!(self.pairs.is_empty(), "pairs without an agenda: {}", ctx()),
            }
            self.store.check_coherent("test");
        }

        /// Gives every state a random bit of rejection, kept to the rule, and
        /// a random slot for a visit to move it to.
        fn prime(&mut self, rng: &mut StdRng, lo: usize) {
            for (key, cell) in self.store.iter_mut() {
                cell.rejects = rng.random_bool(0.3) || cell.slot < Some(lo);
                cell.next = slot(rng);
                let twin = self.map.get_mut(key).unwrap();
                twin.rejects = cell.rejects;
                twin.next = cell.next;
            }
        }
    }

    /// Random histories of inserts and removes over up to twelve keys, with
    /// and without an agenda: `upsert` finds a key new exactly when the
    /// frozen insert did, and the store holds the map's states in the map's
    /// order and the frozen insert's pairs after every step.
    #[test]
    fn upsert_inserts_as_the_record_insert_did() {
        for seed in 0..300 {
            for indexed in [true, false] {
                let mut rng = StdRng::seed_from_u64(seed);
                let keys = rng.random_range(1..13);
                let mut twins = Twins::new(indexed);
                twins.history(&mut rng, keys, 80, &|| format!("seed {seed}, indexed {indexed}"));
            }
        }
    }

    /// The walk over every key against the walks it replaces: with an
    /// agenda, the walk that skips every key whose state rejects the band
    /// and the one that does so while `agenda_on`, on; without one, the
    /// latter, off. The same visits in the map's order, the same states and
    /// pairs. The walks over the agenda go through the store's map as the
    /// agenda's own do.
    #[test]
    fn walk_all_visits_as_the_walks_over_every_key_did() {
        for seed in 0..300 {
            for indexed in [true, false] {
                let mut rng = StdRng::seed_from_u64(seed);
                let ctx = || format!("seed {seed}, indexed {indexed}");
                let mut twins = Twins::new(indexed);
                twins.history(&mut rng, 12, 40, &ctx);
                for _ in 0..4 {
                    let lo = rng.random_range(0..11);
                    let hi = lo + rng.random_range(0..4);
                    twins.prime(&mut rng, lo);
                    let (mut map, mut pairs) = (twins.map.clone(), twins.pairs.clone());
                    let mut old = Vec::new();
                    if indexed {
                        legacy::every_key_walk(lo, hi, &mut map, &mut pairs, visit(&mut old));
                        let (mut on_map, mut on_pairs, mut on) = (twins.map.clone(), twins.pairs.clone(), Vec::new());
                        legacy::every_key_walk_while_on(lo, hi, true, &mut on_map, &mut on_pairs, visit(&mut on));
                        assert_eq!((&on, &on_pairs), (&old, &pairs), "the walks over every key: {}", ctx());
                    } else {
                        legacy::every_key_walk_while_on(lo, hi, false, &mut map, &mut pairs, visit(&mut old));
                    }
                    let mut visits = Vec::new();
                    twins.store.walk_all(lo, hi, visit(&mut visits));
                    assert_eq!(visits, old, "visits over {lo}..{hi}: {}", ctx());
                    (twins.map, twins.pairs) = (map, pairs);
                    twins.assert_alike(&ctx);
                    if indexed {
                        twins.prime(&mut rng, lo);
                        let mut old = Vec::new();
                        legacy::copied_agenda_walk(lo, hi, &mut twins.map, &mut twins.pairs, &mut Vec::new(), visit(&mut old));
                        let mut visits = Vec::new();
                        twins.store.walk_band(lo, hi, Stale::Abort, "test", visit(&mut visits));
                        assert_eq!(visits, old, "visits over the agenda from {lo}: {}", ctx());
                        twins.assert_alike(&ctx);
                        let mut old = Vec::new();
                        legacy::not_walk(hi, &mut twins.map, &mut twins.pairs, &mut Vec::new(), visit(&mut old));
                        let mut visits = Vec::new();
                        twins.store.walk_through(hi, Stale::Drop, visit(&mut visits));
                        assert_eq!(visits, old, "visits over the agenda through {hi}: {}", ctx());
                        twins.assert_alike(&ctx);
                    }
                }
            }
        }
    }

    /// `for_each_mut` visits every key in the map's order and refiles each
    /// key whose slot it moved; `iter_mut` yields them in the same order and
    /// refiles none.
    #[test]
    fn for_each_mut_and_iter_mut_follow_the_map() {
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let ctx = || format!("seed {seed}");
            let mut twins = Twins::new(true);
            twins.history(&mut rng, 12, 40, &ctx);
            twins.prime(&mut rng, 0);
            let order: Vec<Key> = twins.map.keys().copied().collect();

            let pairs_before = twins.pairs.clone();
            let mut yielded = Vec::new();
            for (key, cell) in twins.store.iter_mut() {
                yielded.push(*key);
                cell.slot = cell.next;
            }
            assert_eq!(yielded, order, "iter_mut: {}", ctx());
            assert_eq!(twins.store.agenda.as_ref().map(KeyAgenda::pairs).unwrap(), pairs_before, "iter_mut refiled: {}", ctx());
            // back to the slots the agenda files
            for (key, cell) in twins.store.iter_mut() {
                cell.slot = twins.map[key].slot;
            }

            let mut visits = Vec::new();
            twins.store.for_each_mut(visit(&mut visits));
            assert_eq!(visits, order, "for_each_mut: {}", ctx());
            for cell in twins.map.values_mut() {
                cell.slot = cell.next;
            }
            twins.pairs = twins.map.iter().filter_map(|(k, c)| Some((c.slot?, *k))).collect();
            twins.assert_alike(&ctx);
        }
    }

    thread_local! {
        static HASHES: Counter<usize> = const { Counter::new(0) };
    }

    /// A key that counts how often it is hashed, on this thread.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Counted(u8);

    impl Hash for Counted {
        fn hash<H: Hasher>(&self, state: &mut H) {
            HASHES.with(|hashes| hashes.set(hashes.get() + 1));
            self.0.hash(state);
        }
    }

    impl AgendaKey for Counted {
        const LEAST: Self = Counted(0);
    }

    /// The hashes `f` costs.
    fn hashes(f: impl FnOnce()) -> usize {
        let before = HASHES.with(Counter::get);
        f();
        HASHES.with(Counter::get) - before
    }

    /// An insert costs one hash for a key the store holds, whether its slot
    /// moves or not and whether the store keeps an agenda, and two for a new
    /// key; the insert it replaces cost four either way. A removal costs one.
    /// Each map holds a key first: a lookup in an empty map hashes nothing.
    #[test]
    fn upsert_hashes_a_held_key_once() {
        let fresh = || Cell { slot: None, rejects: false, next: None };
        let to = |slot: Option<usize>| move |cell: &mut Cell, _: Entry| cell.slot = slot;
        for indexed in [true, false] {
            let mut store: KeyedStore<Counted, Cell> = KeyedStore::new(indexed);
            store.upsert(&Counted(9), fresh, to(Some(0)));
            assert_eq!(hashes(|| store.upsert(&Counted(1), fresh, to(Some(3)))), 2);
            assert_eq!(hashes(|| store.upsert(&Counted(1), fresh, to(Some(3)))), 1);
            assert_eq!(hashes(|| store.upsert(&Counted(1), fresh, to(Some(5)))), 1);
            assert_eq!(hashes(|| store.upsert(&Counted(1), fresh, to(None))), 1);
            assert_eq!(hashes(|| store.upsert(&Counted(2), fresh, to(Some(1)))), 2);
            assert_eq!(hashes(|| assert!(store.remove(Counted(1)).is_some())), 1);
            store.check_coherent("test");
        }
        let mut map: FastMap<Counted, Cell> = FastMap::default();
        let mut pairs = BTreeSet::new();
        let insert = |map: &mut FastMap<Counted, Cell>, pairs: &mut BTreeSet<(usize, Counted)>, key: Counted| {
            legacy::record_insert(&key, true, map, pairs, fresh, |cell, _| cell.slot = Some(3))
        };
        insert(&mut map, &mut pairs, Counted(9));
        assert_eq!(hashes(|| insert(&mut map, &mut pairs, Counted(1))), 4);
        assert_eq!(hashes(|| insert(&mut map, &mut pairs, Counted(1))), 4);
    }

    /// A walk over the agenda of a store without one is a fault.
    #[test]
    #[should_panic(expected = "a walk over the agenda of a store without one")]
    fn a_store_without_an_agenda_has_no_walk_over_it() {
        let mut store: KeyedStore<Key, Cell> = KeyedStore::new(false);
        store.walk_band(0, 1, Stale::Abort, "test", |_, _| {});
    }

    /// `retain` against the map's own, on 300 random histories with and
    /// without an agenda: a random choice of keys goes and every key moves
    /// to a random slot. The store's closure sees the keys the map's did, in
    /// the same order, the store keeps the map's states in the map's order,
    /// and its agenda files each kept key at its new slot and no dropped
    /// key.
    #[test]
    fn retain_keeps_as_the_map_retain_did() {
        for seed in 0..300 {
            for indexed in [true, false] {
                let mut rng = StdRng::seed_from_u64(seed);
                let ctx = || format!("seed {seed}, indexed {indexed}");
                let mut twins = Twins::new(indexed);
                twins.history(&mut rng, 12, 40, &ctx);
                twins.prime(&mut rng, 0);
                let goes: BTreeSet<Key> = twins.map.keys().copied().filter(|_| rng.random_bool(0.4)).collect();
                let mut ours = Vec::new();
                twins.store.retain(|key, cell| {
                    ours.push(*key);
                    cell.slot = cell.next;
                    !goes.contains(key)
                });
                let mut theirs = Vec::new();
                twins.map.retain(|key, cell| {
                    theirs.push(*key);
                    cell.slot = cell.next;
                    !goes.contains(key)
                });
                assert_eq!(ours, theirs, "keys seen: {}", ctx());
                twins.pairs = if indexed {
                    twins.map.iter().filter_map(|(k, c)| Some((c.slot?, *k))).collect()
                } else {
                    BTreeSet::new()
                };
                twins.assert_alike(&ctx);
            }
        }
    }

    /// `retain_key` against the map's own `retain` restricted to the key, on
    /// 300 random histories with and without an agenda, six keys each, some
    /// of them not held: the same answer (`None` for a key not held), the
    /// map's states in the map's order and an agenda that files each kept key
    /// at its new slot and no dropped key, also when `f` moves a key before
    /// it lets it go. A kept key costs one hash, a dropped one two.
    #[test]
    fn retain_key_keeps_as_the_map_retain_did_for_the_key() {
        // The visit: a key whose next slot is none goes, moved elsewhere
        // first; the others move to their next slot.
        fn visit(cell: &mut Cell) -> bool {
            let keep = cell.next.is_some();
            cell.slot = if keep { cell.next } else { Some(9) };
            keep
        }
        for seed in 0..300 {
            for indexed in [true, false] {
                let mut rng = StdRng::seed_from_u64(seed);
                let ctx = || format!("seed {seed}, indexed {indexed}");
                let mut twins = Twins::new(indexed);
                twins.history(&mut rng, 12, 40, &ctx);
                twins.prime(&mut rng, 0);
                for _ in 0..6 {
                    let key = Key(rng.random_range(0..14));
                    let ours = twins.store.retain_key(&key, visit);
                    let mut theirs = None;
                    twins.map.retain(|k, cell| {
                        if *k != key {
                            return true;
                        }
                        theirs = Some(visit(cell));
                        theirs == Some(true)
                    });
                    assert_eq!(ours, theirs, "{key:?}: {}", ctx());
                    if indexed {
                        twins.pairs = twins.map.iter().filter_map(|(k, c)| Some((c.slot?, *k))).collect();
                    }
                    twins.assert_alike(&ctx);
                }
            }
        }
        for indexed in [true, false] {
            let mut store: KeyedStore<Counted, Cell> = KeyedStore::new(indexed);
            let fresh = || Cell { slot: None, rejects: false, next: None };
            store.upsert(&Counted(9), fresh, |cell, _| cell.slot = Some(0));
            store.upsert(&Counted(1), fresh, |cell, _| cell.slot = Some(3));
            assert_eq!(hashes(|| assert_eq!(store.retain_key(&Counted(1), |cell| { cell.slot = Some(5); true }), Some(true))), 1);
            assert_eq!(hashes(|| assert_eq!(store.retain_key(&Counted(1), |_| false), Some(false))), 2);
            assert_eq!(store.retain_key(&Counted(1), |_| true), None);
            store.check_coherent("test");
        }
    }

    /// `upsert_keeping_slot` against the map's insert, on 300 random
    /// histories with and without an agenda, six keys each, some of them not
    /// held, with a change that keeps the slot: it finds a key new exactly
    /// when the map does, the store holds the map's states in the map's order
    /// and the agenda files what it filed (a new key, without a slot, not at
    /// all). A held key costs one hash, a new one two.
    #[test]
    fn upsert_keeping_slot_inserts_as_the_map_does() {
        let fresh = || Cell { slot: None, rejects: false, next: None };
        for seed in 0..300 {
            for indexed in [true, false] {
                let mut rng = StdRng::seed_from_u64(seed);
                let ctx = || format!("seed {seed}, indexed {indexed}");
                let mut twins = Twins::new(indexed);
                twins.history(&mut rng, 12, 40, &ctx);
                for _ in 0..6 {
                    let key = Key(rng.random_range(0..14));
                    let next = slot(&mut rng);
                    let entry = twins.store.upsert_keeping_slot(&key, fresh, |cell, entry| {
                        cell.next = next;
                        entry
                    });
                    assert_eq!(entry == Entry::New, !twins.map.contains_key(&key), "{key:?}: {}", ctx());
                    twins.map.entry(key).or_insert_with(fresh).next = next;
                    twins.assert_alike(&ctx);
                }
            }
        }
        for indexed in [true, false] {
            let mut store: KeyedStore<Counted, Cell> = KeyedStore::new(indexed);
            store.upsert(&Counted(9), fresh, |cell, _| cell.slot = Some(0));
            store.upsert(&Counted(1), fresh, |cell, _| cell.slot = Some(3));
            assert_eq!(hashes(|| store.upsert_keeping_slot(&Counted(1), fresh, |cell, _| cell.next = Some(4))), 1);
            assert_eq!(hashes(|| store.upsert_keeping_slot(&Counted(2), fresh, |cell, _| cell.next = Some(4))), 2);
            store.check_coherent("test");
        }
    }

    /// Debug builds find an insert that was to keep the slot and moved it.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "an insert that keeps the slot moved the key Key(1)")]
    fn upsert_keeping_slot_finds_a_moved_slot() {
        let fresh = || Cell { slot: None, rejects: false, next: None };
        let mut store: KeyedStore<Key, Cell> = KeyedStore::new(true);
        store.upsert(&Key(1), fresh, |cell, _| cell.slot = Some(3));
        store.upsert_keeping_slot(&Key(1), fresh, |cell, _| cell.slot = Some(4));
    }

    thread_local! {
        static SLOT_READS: Counter<usize> = const { Counter::new(0) };
    }

    /// A state that counts how often its slot is read, on this thread.
    struct Watched(Option<usize>);

    impl AgendaSlot for Watched {
        fn slot(&self) -> Option<usize> {
            SLOT_READS.with(|reads| reads.set(reads.get() + 1));
            self.0
        }
    }

    /// The slot reads `f` costs.
    fn slot_reads(f: impl FnOnce()) -> usize {
        let before = SLOT_READS.with(Counter::get);
        f();
        SLOT_READS.with(Counter::get) - before
    }

    /// A store reads a slot only for its agenda: `upsert` and `retain_key`
    /// read the key's slot before and after the change (a dropped key's
    /// before only) when the store keeps an agenda, and not otherwise;
    /// `upsert_keeping_slot` reads it only for the check of debug builds.
    #[test]
    fn a_slot_is_read_only_for_the_agenda() {
        let watched = || Watched(None);
        for indexed in [true, false] {
            let refile = if indexed { 2 } else { 0 };
            let check = if indexed && cfg!(debug_assertions) { 2 } else { 0 };
            let mut store: KeyedStore<Key, Watched> = KeyedStore::new(indexed);
            store.upsert(&Key(1), watched, |state, _| state.0 = Some(3));
            assert_eq!(slot_reads(|| store.upsert(&Key(1), watched, |state, _| state.0 = Some(4))), refile, "indexed {indexed}");
            assert_eq!(slot_reads(|| store.upsert_keeping_slot(&Key(1), watched, |_, _| ())), check, "indexed {indexed}");
            assert_eq!(slot_reads(|| store.upsert_keeping_slot(&Key(2), watched, |_, _| ())), check / 2, "indexed {indexed}");
            assert_eq!(slot_reads(|| assert_eq!(store.retain_key(&Key(1), |_| true), Some(true))), refile, "indexed {indexed}");
            assert_eq!(slot_reads(|| assert_eq!(store.retain_key(&Key(1), |_| false), Some(false))), refile / 2, "indexed {indexed}");
        }
    }
}
