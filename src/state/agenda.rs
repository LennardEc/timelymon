//! The agenda of a time path: the keys of an operator's store, each filed at
//! its slot, so that a time message visits only the keys it can change.
//!
//! A key's slot ([`AgendaSlot::slot`]) is a time point its state gives. The
//! agenda holds the pair (slot, key) for every key of the store whose state
//! has a slot, and nothing else: exactly those keys, each filed once, at the
//! slot its state has now ([`KeyAgenda::check_coherent`]). A change to a
//! key's state can move its slot, and whoever changes the state refiles the
//! key ([`KeyAgenda::file`], [`KeyAgenda::refile`], [`KeyAgenda::remove`]).
//!
//! Two walks read the agenda in place, in its order (by slot, then by key):
//! - [`KeyAgenda::walk_band`] visits the keys that a band of positions
//!   `lo..hi` can change: those filed at `lo` or above whose state does not
//!   reject the band ([`Banded`]). A key whose slot lies below `lo`, or that
//!   has none, rejects every band from `lo`, so the walk leaves out no key the
//!   band can change ([`KeyAgenda::check_superset`]).
//! - [`KeyAgenda::walk_through`] visits the keys filed at a ceiling or below.
//!
//! The agenda holds each key as its store shares it (`Rc`): the key is stored
//! once, and a lookup by a borrowed key reads the pair without it.
//!
//! A visit gets the key and its state, not the agenda, so it cannot refile a
//! key while the walk reads the agenda. The walk refiles the visited keys
//! whose slot moved once it has visited every key, in the order it visited
//! them. A key that the agenda files but the store no longer holds is stale:
//! the walk aborts on it or drops it from the agenda, as its caller says
//! ([`Stale`]).

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::hash::Hash;
use std::ops::Bound;
use std::rc::Rc;

use crate::building_blocks::fast_hash::FastMap;
#[cfg(debug_assertions)]
use crate::building_blocks::fast_hash::FastSet;

/// A key the agenda files: ordered, so that the agenda holds its pairs
/// (slot, key) in order, with a least key, so that a walk can start at the
/// first key of a slot.
pub trait AgendaKey: Ord + Clone + Hash + Debug {
    /// The least key: (slot, `LEAST`) comes before every key filed at slot.
    const LEAST: Self;
}

impl<T: Ord + Clone + Hash + Debug> AgendaKey for Vec<T> {
    const LEAST: Self = Vec::new();
}

/// The slot the agenda files a key's state at, a time point; `None` leaves
/// the key out of the agenda.
pub trait AgendaSlot {
    fn slot(&self) -> Option<usize>;
}

/// A state that can tell that the time path over a band of positions leaves
/// it as it is.
///
/// `band_reject(lo, hi)` is true only when the time path over `lo..hi` would
/// emit nothing and touch neither the state nor the timestamps, so that a
/// walk can skip the key. The rule the agenda relies on: a state whose slot
/// lies below `lo`, or that has none, rejects the band (`slot() < Some(lo)`
/// implies `band_reject(lo, hi)`). The keys filed at `lo` or above are then
/// all the keys the band can change.
pub trait Banded: AgendaSlot {
    fn band_reject(&self, lo: usize, hi: usize) -> bool;
}

impl<T: AgendaSlot + ?Sized> AgendaSlot for Box<T> {
    fn slot(&self) -> Option<usize> {
        (**self).slot()
    }
}

impl<T: Banded + ?Sized> Banded for Box<T> {
    fn band_reject(&self, lo: usize, hi: usize) -> bool {
        (**self).band_reject(lo, hi)
    }
}

/// The slot of a state that can reject no band: the top slot, at or above
/// the start of every band, so every walk over a band visits the key. The
/// structures that keep no band of their own file there (`unbanded!`), and so
/// does a state whose band's bounds are not both resolved (`band_edge`).
pub const UNBANDED_SLOT: usize = usize::MAX;

/// The slot and the band (`AgendaSlot`, `Banded`) of the structures that keep
/// no band of their own (PREVIOUS, NEXT and the windows without an end):
/// filed at the top slot, they reject no band, so every walk visits them.
macro_rules! unbanded {
    ($($structure:ty),+ $(,)?) => {
        $(
            impl $crate::state::agenda::AgendaSlot for $structure {
                fn slot(&self) -> Option<usize> {
                    Some($crate::state::agenda::UNBANDED_SLOT)
                }
            }

            impl $crate::state::agenda::Banded for $structure {
                fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
                    false
                }
            }
        )+
    };
}
pub(crate) use unbanded;

/// What a walk does at a key that the agenda files and the store does not
/// hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stale {
    /// A fault: the operator keeps its agenda in step with its store. Test,
    /// debug and checks builds panic; a release build takes the key out of
    /// the agenda and goes on, as `Drop` does, rather than abort the worker.
    Abort,
    /// Take the key out of the agenda, with the moves of the walk, and go on.
    Drop,
}

impl Stale {
    /// The walk met `key`, stale: `Abort` panics here in test, debug and
    /// checks builds. The walk then drops the key.
    fn met<K: Debug>(self, key: &K) {
        if self == Stale::Abort && cfg!(any(test, debug_assertions, feature = "checks")) {
            panic!("the agenda files the key {key:?}, which the store does not hold");
        }
    }
}

/// A pair the agenda files: the key's slot, and the key, shared with the
/// store that holds it. Ordered by slot, then by key.
struct Filed<K> {
    slot: usize,
    key: Rc<K>,
}

/// A pair (slot, key) as a lookup in the agenda reads it, filed or not: a
/// lookup by a borrowed key needs no shared one.
trait Pair<K> {
    fn pair(&self) -> (usize, &K);
}

impl<K> Pair<K> for Filed<K> {
    fn pair(&self) -> (usize, &K) {
        (self.slot, &self.key)
    }
}

impl<K> Pair<K> for (usize, &K) {
    fn pair(&self) -> (usize, &K) {
        (self.0, self.1)
    }
}

impl<'a, K: Ord + 'a> Borrow<dyn Pair<K> + 'a> for Filed<K> {
    fn borrow(&self) -> &(dyn Pair<K> + 'a) {
        self
    }
}

impl<K: Ord> PartialEq for dyn Pair<K> + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.pair() == other.pair()
    }
}

impl<K: Ord> Eq for dyn Pair<K> + '_ {}

impl<K: Ord> PartialOrd for dyn Pair<K> + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Ord> Ord for dyn Pair<K> + '_ {
    fn cmp(&self, other: &Self) -> Ordering {
        self.pair().cmp(&other.pair())
    }
}

impl<K: Ord> PartialEq for Filed<K> {
    fn eq(&self, other: &Self) -> bool {
        self.pair() == other.pair()
    }
}

impl<K: Ord> Eq for Filed<K> {}

impl<K: Ord> PartialOrd for Filed<K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Ord> Ord for Filed<K> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.pair().cmp(&other.pair())
    }
}

/// A key that a walk moved from the slot `from` to `to` (`None`: out of the
/// agenda), refiled once the walk has visited every key.
struct Move<K> {
    from: usize,
    to: Option<usize>,
    key: Rc<K>,
}

/// The agenda of an operator's store (module doc). It holds each key as the
/// store shares it (`Rc`), not a copy.
pub struct KeyAgenda<K: AgendaKey> {
    /// The pairs (slot, key).
    slots: BTreeSet<Filed<K>>,
    /// The moves of the walk under way, kept between walks for its capacity.
    moved: Vec<Move<K>>,
}

impl<K: AgendaKey> Default for KeyAgenda<K> {
    fn default() -> Self {
        KeyAgenda { slots: BTreeSet::new(), moved: Vec::new() }
    }
}

impl<K: AgendaKey> KeyAgenda<K> {
    pub fn new() -> Self {
        Self::default()
    }

    /// The lowest slot a key is filed at.
    pub fn lowest_slot(&self) -> Option<usize> {
        self.slots.first().map(|filed| filed.slot)
    }

    /// Files `key`, which the agenda does not file yet, at `slot`; `None`
    /// leaves it out.
    pub fn file(&mut self, key: &Rc<K>, slot: Option<usize>) {
        if let Some(slot) = slot {
            self.slots.insert(Filed { slot, key: Rc::clone(key) });
        }
    }

    /// Moves `key`, filed at `from`, to `to`; `None` takes it out of the
    /// agenda. Nothing happens when the two are equal. (A key filed nowhere
    /// is filed with `file`.)
    pub fn refile(&mut self, key: &K, from: usize, to: Option<usize>) {
        if to == Some(from) {
            return;
        }
        let Some(mut filed) = self.slots.take(&(from, key) as &dyn Pair<K>) else {
            return;
        };
        if let Some(to) = to {
            filed.slot = to;
            self.slots.insert(filed);
        }
    }

    /// Takes `key`, filed at `slot`, out of the agenda.
    pub fn remove(&mut self, key: &K, slot: Option<usize>) {
        if let Some(slot) = slot {
            self.slots.remove(&(slot, key) as &dyn Pair<K>);
        }
    }

    /// The pairs (slot, key), for the tests.
    #[cfg(test)]
    pub(super) fn pairs(&self) -> BTreeSet<(usize, K)> {
        self.slots.iter().map(|filed| (filed.slot, K::clone(&filed.key))).collect()
    }

    /// An agenda filing exactly `pairs`, for the tests.
    #[cfg(test)]
    pub(super) fn from_pairs(pairs: &BTreeSet<(usize, K)>) -> Self {
        let slots = pairs.iter().map(|(slot, key)| Filed { slot: *slot, key: Rc::new(key.clone()) }).collect();
        KeyAgenda { slots, moved: Vec::new() }
    }

    /// Visits, in the agenda's order, the keys filed at `lo` or above whose
    /// state does not reject the band `lo..hi`, then refiles those whose slot
    /// moved. A stale key aborts the walk or leaves the agenda, as `stale`
    /// says. Debug builds first check that every key the band can change is
    /// among those filed at `lo` or above (`check_superset`), whose message
    /// `op` names the caller. `store` is keyed by the key or by what borrows
    /// it.
    pub fn walk_band<M: Borrow<K> + Hash + Eq, S: Banded>(
        &mut self,
        lo: usize,
        hi: usize,
        store: &mut FastMap<M, S>,
        stale: Stale,
        op: &str,
        visit: impl FnMut(&K, &mut S),
    ) {
        #[cfg(debug_assertions)]
        self.check_superset(store, lo, hi, op);
        #[cfg(not(debug_assertions))]
        let _ = op;
        let least = K::LEAST;
        let from: (usize, &K) = (lo, &least);
        self.walk((Bound::Included(&from as &dyn Pair<K>), Bound::Unbounded), store, stale, |state| state.band_reject(lo, hi), visit);
    }

    /// Visits, in the agenda's order, the keys filed at `ceiling` or below,
    /// then refiles those whose slot moved. A stale key aborts the walk or
    /// leaves the agenda, as `stale` says.
    pub fn walk_through<M: Borrow<K> + Hash + Eq, S: AgendaSlot>(
        &mut self,
        ceiling: usize,
        store: &mut FastMap<M, S>,
        stale: Stale,
        visit: impl FnMut(&K, &mut S),
    ) {
        let least = K::LEAST;
        let below: (usize, &K) = (ceiling.saturating_add(1), &least);
        self.walk((Bound::Unbounded, Bound::Excluded(&below as &dyn Pair<K>)), store, stale, |_| false, visit);
    }

    /// The walk over the keys filed in `range`, in order: a stale key is met
    /// (`Stale::met`) and goes; a key that `skip` rejects is passed over;
    /// every other key is visited and moves to the slot its state has after
    /// the visit. The moves are applied once the walk is through.
    fn walk<'r, M: Borrow<K> + Hash + Eq, S: AgendaSlot>(
        &mut self,
        range: (Bound<&'r dyn Pair<K>>, Bound<&'r dyn Pair<K>>),
        store: &mut FastMap<M, S>,
        stale: Stale,
        mut skip: impl FnMut(&S) -> bool,
        mut visit: impl FnMut(&K, &mut S),
    ) where
        K: 'r,
    {
        let KeyAgenda { slots, moved } = self;
        for filed in slots.range::<dyn Pair<K> + '_, _>(range) {
            let (slot, key) = (filed.slot, &filed.key);
            let Some(state) = store.get_mut(&**key) else {
                stale.met(&**key);
                moved.push(Move { from: slot, to: None, key: Rc::clone(key) });
                continue;
            };
            if skip(state) {
                continue;
            }
            visit(key, state);
            let to = state.slot();
            if to != Some(slot) {
                moved.push(Move { from: slot, to, key: Rc::clone(key) });
            }
        }
        for Move { from, to, key } in moved.drain(..) {
            slots.remove(&(from, &*key) as &dyn Pair<K>);
            if let Some(to) = to {
                slots.insert(Filed { slot: to, key });
            }
        }
    }

    /// Checks that the agenda files exactly the keys of `store` whose state
    /// has a slot, each once, at that slot. `op` names the caller.
    #[cfg(debug_assertions)]
    pub fn check_coherent<M: Borrow<K> + Hash + Eq, S: AgendaSlot>(&self, store: &FastMap<M, S>, op: &str) {
        let mut with_slot = 0;
        for (key, state) in store {
            let key: &K = key.borrow();
            if let Some(slot) = state.slot() {
                with_slot += 1;
                assert!(
                    self.slots.contains(&(slot, key) as &dyn Pair<K>),
                    "{op}: the agenda does not file the key {key:?} at its slot {slot}"
                );
            }
        }
        assert_eq!(
            self.slots.len(),
            with_slot,
            "{op}: the agenda holds {} entries for the {with_slot} keys with a slot",
            self.slots.len()
        );
    }

    /// Checks that every key of `store` that the band `lo..hi` can change, one
    /// whose state does not reject the band, is filed at `lo` or above: the
    /// keys `walk_band` reads are all it must visit. `op` names the caller.
    #[cfg(debug_assertions)]
    pub fn check_superset<M: Borrow<K> + Hash + Eq, S: Banded>(&self, store: &FastMap<M, S>, lo: usize, hi: usize, op: &str) {
        let least = K::LEAST;
        let from: (usize, &K) = (lo, &least);
        let filed: FastSet<&K> =
            self.slots.range::<dyn Pair<K> + '_, _>((Bound::Included(&from as &dyn Pair<K>), Bound::Unbounded)).map(|f| &*f.key).collect();
        for (key, state) in store {
            let key: &K = key.borrow();
            assert!(
                filed.contains(key) || state.band_reject(lo, hi),
                "{op}: the key {key:?} is not filed at {lo} or above, and its state does not reject {lo}..{hi}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    //! `walk_band` against the walk over a copy of the agenda that it
    //! replaced, `walk_through` against the in-place walk of NOT SINCE and
    //! NOT UNTIL (`super::super::legacy`), exhaustively on small stores; a
    //! stale key under `Stale::Abort`; and the agenda against a model over
    //! random operations.

    use std::collections::BTreeSet;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::rc::Rc;

    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::{AgendaKey, Banded, KeyAgenda, Stale};
    use crate::building_blocks::fast_hash::FastMap;
    use crate::state::legacy;
    use crate::state::test_states::{visit, Cell, Key};

    /// Where a visit moves a key filed at `slot` under the band from `lo`, by
    /// `rule`: nowhere, out of the agenda, one slot up, below the band, to
    /// the band's start, above every filed key.
    fn moved(rule: usize, slot: usize, lo: usize) -> Option<usize> {
        match rule % 6 {
            0 => Some(slot),
            1 => None,
            2 => Some(slot + 1),
            3 => lo.checked_sub(1),
            4 => Some(lo),
            _ => Some(6),
        }
    }

    const SLOTS: [Option<usize>; 7] = [None, Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)];

    /// Every assignment of `options` to the keys of a store of `n` keys.
    fn assignments<T: Copy>(options: &[T], n: usize) -> impl Iterator<Item = Vec<T>> + '_ {
        let count = options.len().pow(n as u32);
        (0..count).map(move |code| (0..n).map(|k| options[code / options.len().pow(k as u32) % options.len()]).collect())
    }

    /// The agenda of `store`, as the operators file it: every key with a
    /// slot at that slot, and the stale keys `stale` at theirs.
    fn filed(store: &FastMap<Key, Cell>, stale: &[(usize, Key)]) -> BTreeSet<(usize, Key)> {
        let mut slots: BTreeSet<(usize, Key)> = store.iter().filter_map(|(k, c)| Some((c.slot?, *k))).collect();
        slots.extend(stale.iter().copied());
        slots
    }

    fn agenda(slots: &BTreeSet<(usize, Key)>) -> KeyAgenda<Key> {
        KeyAgenda::from_pairs(slots)
    }

    /// `check_coherent` in debug builds, where it exists.
    fn coherent(agenda: &KeyAgenda<Key>, store: &FastMap<Key, Cell>) {
        #[cfg(debug_assertions)]
        agenda.check_coherent(store, "test");
        let _ = (agenda, store);
    }

    /// Every store of up to four keys with slots 0..=5 or none, every bit of
    /// which keys reject the band (forced for those below it or without a
    /// slot: the rule) and every band `lo..hi` on 0..=6, each key moved by a
    /// rule that varies with the key and the band: `walk_band` visits the
    /// keys the copy of the agenda visited, in its order, and leaves the
    /// agenda and the states as the copy did.
    #[test]
    fn walk_band_visits_as_the_copied_agenda_did() {
        let mut cases = 0;
        for n in 0..=4 {
            for slots in assignments(&SLOTS, n) {
                for lo in 0..=6 {
                    for hi in lo..=6 {
                        let open: Vec<usize> = (0..n).filter(|&k| slots[k] >= Some(lo)).collect();
                        for mask in 0..1usize << open.len() {
                            let mut store: FastMap<Key, Cell> = FastMap::default();
                            for (k, slot) in slots.iter().enumerate() {
                                let rejects = slots[k] < Some(lo)
                                    || open.iter().position(|&o| o == k).is_some_and(|i| mask >> i & 1 == 1);
                                let next = slot.and_then(|s| moved(k * 5 + lo + 2 * hi, s, lo));
                                store.insert(Key(k as u8), Cell { slot: *slot, rejects, next });
                            }
                            let slots_before = filed(&store, &[]);
                            let ctx = || format!("store {store:?}, band {lo}..{hi}");

                            let mut old_store = store.clone();
                            let mut old_slots = slots_before.clone();
                            let mut old_visits = Vec::new();
                            legacy::copied_agenda_walk(
                                lo,
                                hi,
                                &mut old_store,
                                &mut old_slots,
                                &mut Vec::new(),
                                visit(&mut old_visits),
                            );

                            let mut new = agenda(&slots_before);
                            coherent(&new, &store);
                            let mut visits = Vec::new();
                            let mut walked = store.clone();
                            new.walk_band(lo, hi, &mut walked, Stale::Abort, "test", visit(&mut visits));
                            assert_eq!(visits, old_visits, "visits: {}", ctx());
                            assert_eq!(new.pairs(), old_slots, "agenda: {}", ctx());
                            assert_eq!(walked, old_store, "states: {}", ctx());
                            assert!(new.moved.is_empty(), "moves left: {}", ctx());
                            coherent(&new, &walked);
                            cases += 1;
                        }
                    }
                }
            }
        }
        // per band from lo: 13 - lo choices of slot and bit for a key, 7 - lo ends
        let expected: usize = (0..=6usize).map(|lo| (7 - lo) * (0..=4).map(|n| (13 - lo).pow(n)).sum::<usize>()).sum();
        assert_eq!(cases, expected);
    }

    /// A key's state in the stores of `walk_through_visits_as_the_not_walks_did`:
    /// held with a slot or none, or stale at a slot.
    #[derive(Clone, Copy)]
    enum Held {
        Slot(Option<usize>),
        Stale(usize),
    }

    /// Every store of up to four keys, each held with a slot 0..=5 or none
    /// or stale at a slot 0..=5, every ceiling on 0..=6, each key moved by a
    /// rule that varies with the key and the ceiling: `walk_through` under
    /// `Stale::Drop` visits the keys the walk of NOT SINCE and NOT UNTIL
    /// visited, in its order, and leaves the agenda and the states as that
    /// walk did; with no stale key left, the agenda is coherent.
    #[test]
    fn walk_through_visits_as_the_not_walks_did() {
        let mut options: Vec<Held> = SLOTS.iter().map(|s| Held::Slot(*s)).collect();
        options.extend((0..=5).map(Held::Stale));
        let mut cases = 0;
        for n in 0..=4 {
            for held in assignments(&options, n) {
                for ceiling in 0..=6 {
                    let mut store: FastMap<Key, Cell> = FastMap::default();
                    let mut stale = Vec::new();
                    for (k, h) in held.iter().enumerate() {
                        match *h {
                            Held::Slot(slot) => {
                                let next = slot.and_then(|s| moved(k * 5 + ceiling, s, ceiling));
                                store.insert(Key(k as u8), Cell { slot, rejects: false, next });
                            }
                            Held::Stale(slot) => stale.push((slot, Key(k as u8))),
                        }
                    }
                    let slots_before = filed(&store, &stale);
                    let ctx = || format!("store {store:?}, stale {stale:?}, ceiling {ceiling}");

                    let mut old_store = store.clone();
                    let mut old_slots = slots_before.clone();
                    let mut old_visits = Vec::new();
                    legacy::not_walk(ceiling, &mut old_store, &mut old_slots, &mut Vec::new(), visit(&mut old_visits));

                    let mut new = agenda(&slots_before);
                    let mut visits = Vec::new();
                    let mut walked = store.clone();
                    new.walk_through(ceiling, &mut walked, Stale::Drop, visit(&mut visits));
                    assert_eq!(visits, old_visits, "visits: {}", ctx());
                    assert_eq!(new.pairs(), old_slots, "agenda: {}", ctx());
                    assert_eq!(walked, old_store, "states: {}", ctx());
                    if stale.iter().all(|&(slot, _)| slot <= ceiling) {
                        coherent(&new, &walked);
                    }
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 7 * (1 + 13 + 13usize.pow(2) + 13usize.pow(3) + 13usize.pow(4)));
    }

    /// The ceiling of the last time point walks every key but those filed at
    /// that time point itself, as the NOT walks' bound did.
    #[test]
    fn walk_through_the_last_ceiling() {
        let last = usize::MAX;
        let mut store: FastMap<Key, Cell> = FastMap::default();
        store.insert(Key(1), Cell { slot: Some(last - 1), rejects: false, next: Some(last) });
        store.insert(Key(2), Cell { slot: Some(last), rejects: false, next: Some(0) });
        let slots = filed(&store, &[]);

        let mut old_store = store.clone();
        let mut old_slots = slots.clone();
        let mut old_visits = Vec::new();
        legacy::not_walk(last, &mut old_store, &mut old_slots, &mut Vec::new(), visit(&mut old_visits));

        let mut new = agenda(&slots);
        let mut visits = Vec::new();
        new.walk_through(last, &mut store, Stale::Drop, visit(&mut visits));
        assert_eq!(visits, vec![Key(1)]);
        assert_eq!(visits, old_visits);
        assert_eq!(new.pairs(), old_slots);
        assert_eq!(store, old_store);
    }

    /// A stale key under `Stale::Abort`: on every store of up to two held
    /// keys and one stale key, and every band from 0..=6, `walk_band` panics
    /// exactly when the copy of the agenda panicked at its unwrap, after the
    /// same visits.
    #[test]
    fn a_stale_key_aborts_where_the_copied_agenda_did() {
        let mut panics = 0;
        for n in 0..=2 {
            for slots in assignments(&SLOTS, n) {
                for stale_slot in 0..=5 {
                    for stale_key in 0..=n {
                        for lo in 0..=6 {
                            let hi = 6;
                            let mut store: FastMap<Key, Cell> = FastMap::default();
                            for (k, slot) in slots.iter().enumerate() {
                                let key = if k < stale_key { k } else { k + 1 };
                                let next = slot.and_then(|s| moved(key + lo, s, lo));
                                store.insert(Key(key as u8), Cell { slot: *slot, rejects: false, next });
                            }
                            let stale = [(stale_slot, Key(stale_key as u8))];
                            let slots_before = filed(&store, &stale);
                            let ctx = || format!("store {store:?}, stale {stale:?}, band {lo}..{hi}");

                            let mut old_store = store.clone();
                            let mut old_slots = slots_before.clone();
                            let mut old_visits = Vec::new();
                            let old = catch_unwind(AssertUnwindSafe(|| {
                                legacy::copied_agenda_walk(
                                    lo,
                                    hi,
                                    &mut old_store,
                                    &mut old_slots,
                                    &mut Vec::new(),
                                    visit(&mut old_visits),
                                )
                            }));

                            let mut new = agenda(&slots_before);
                            let mut visits = Vec::new();
                            let mut walked = store.clone();
                            let now = catch_unwind(AssertUnwindSafe(|| {
                                new.walk_band(lo, hi, &mut walked, Stale::Abort, "test", visit(&mut visits))
                            }));
                            assert_eq!(now.is_err(), old.is_err(), "panicked: {}", ctx());
                            assert_eq!(now.is_err(), stale_slot >= lo, "panicked: {}", ctx());
                            assert_eq!(visits, old_visits, "visits: {}", ctx());
                            if now.is_err() {
                                panics += 1;
                            } else {
                                assert_eq!(new.pairs(), old_slots, "agenda: {}", ctx());
                                assert_eq!(walked, old_store, "states: {}", ctx());
                            }
                        }
                    }
                }
            }
        }
        assert!(panics > 0);
    }

    /// `walk_through` under `Stale::Abort` panics at a stale key it reaches.
    #[test]
    #[should_panic(expected = "the agenda files the key Key(3), which the store does not hold")]
    fn walk_through_aborts_at_a_stale_key() {
        let mut store: FastMap<Key, Cell> = FastMap::default();
        store.insert(Key(1), Cell { slot: Some(2), rejects: false, next: Some(2) });
        let mut new = agenda(&filed(&store, &[(1, Key(3))]));
        new.walk_through(4, &mut store, Stale::Abort, |_, _| {});
    }

    /// The checks of debug builds find a key filed at a slot it does not
    /// have, and one the band can change that is not filed at its start or
    /// above.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "test: the agenda does not file the key Key(1) at its slot 3")]
    fn check_coherent_finds_a_key_filed_elsewhere() {
        let mut store: FastMap<Key, Cell> = FastMap::default();
        store.insert(Key(1), Cell { slot: Some(3), rejects: false, next: None });
        agenda(&BTreeSet::from([(2, Key(1))])).check_coherent(&store, "test");
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "test: the agenda holds 2 entries for the 1 keys with a slot")]
    fn check_coherent_finds_a_stale_key() {
        let mut store: FastMap<Key, Cell> = FastMap::default();
        store.insert(Key(1), Cell { slot: Some(3), rejects: false, next: None });
        agenda(&BTreeSet::from([(3, Key(1)), (4, Key(2))])).check_coherent(&store, "test");
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "test: the key Key(1) is not filed at 2 or above")]
    fn walk_band_finds_a_key_left_out() {
        use super::AgendaSlot;
        // The state breaks the rule: its slot lies below the band, and it
        // does not reject the band.
        struct Unruly(Option<usize>);
        impl AgendaSlot for Unruly {
            fn slot(&self) -> Option<usize> {
                self.0
            }
        }
        impl Banded for Unruly {
            fn band_reject(&self, _lo: usize, _hi: usize) -> bool {
                false
            }
        }
        let mut store: FastMap<Key, Unruly> = FastMap::default();
        store.insert(Key(1), Unruly(Some(1)));
        let mut new: KeyAgenda<Key> = KeyAgenda::new();
        new.file(&Rc::new(Key(1)), Some(1));
        new.walk_band(2, 4, &mut store, Stale::Abort, "test", |_, _| {});
    }

    /// The agenda against a model, a set of pairs (slot, key) beside the
    /// store, over random scripts: a key is filed when it comes and refiled
    /// when its slot changes, goes with its state, or turns stale (the store
    /// drops a key the agenda keeps); a walk over a band or up to a ceiling,
    /// under `Stale::Drop`, visits the keys the model names in its order,
    /// moves each to a random slot and drops the stale keys it meets. After
    /// every step the agenda holds the model's pairs, and with no stale key
    /// left it is coherent.
    #[test]
    fn the_agenda_follows_its_model() {
        const KEYS: u8 = 8;
        let slot = |rng: &mut StdRng| -> Option<usize> { rng.random_bool(0.85).then(|| rng.random_range(0..10)) };
        for seed in 0..400 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut store: FastMap<Key, Cell> = FastMap::default();
            let mut model: BTreeSet<(usize, Key)> = BTreeSet::new();
            let mut stale: BTreeSet<Key> = BTreeSet::new();
            let mut agenda: KeyAgenda<Key> = KeyAgenda::new();
            for step in 0..60 {
                let key = Key(rng.random_range(0..KEYS));
                let op = rng.random_range(0..10);
                let ctx = || format!("seed {seed}, step {step}, op {op}, key {key:?}");
                match op {
                    // A key comes, or its slot changes.
                    0..=3 if !stale.contains(&key) => {
                        let to = slot(&mut rng);
                        match store.get_mut(&key) {
                            None => {
                                store.insert(key, Cell { slot: to, rejects: false, next: None });
                                agenda.file(&Rc::new(key), to);
                            }
                            Some(cell) => {
                                if let Some(from) = cell.slot {
                                    model.remove(&(from, key));
                                }
                                match cell.slot {
                                    Some(from) => agenda.refile(&key, from, to),
                                    None => agenda.file(&Rc::new(key), to),
                                }
                                cell.slot = to;
                            }
                        }
                        if let Some(to) = to {
                            model.insert((to, key));
                        }
                    }
                    // A key goes with its state.
                    4 => {
                        if let Some(cell) = store.remove(&key) {
                            agenda.remove(&key, cell.slot);
                            if let Some(from) = cell.slot {
                                model.remove(&(from, key));
                            }
                        }
                    }
                    // The store drops a key the agenda keeps.
                    5 => {
                        if store.remove(&key).is_some_and(|cell| cell.slot.is_some()) {
                            stale.insert(key);
                        }
                    }
                    // A walk over a band, or up to a ceiling.
                    _ => {
                        let band = rng.random_bool(0.5);
                        let lo = rng.random_range(0..11);
                        let hi = lo + rng.random_range(0..4);
                        for cell in store.values_mut() {
                            cell.next = slot(&mut rng);
                            // the rule: a key below the band, or without a slot, rejects it
                            cell.rejects = rng.random_bool(0.3) || cell.slot < Some(lo);
                        }
                        let walked: Vec<(usize, Key)> = if band {
                            model.range((lo, Key::LEAST)..).copied().collect()
                        } else {
                            model.range(..(lo + 1, Key::LEAST)).copied().collect()
                        };
                        let mut want = Vec::new();
                        let mut slots_after: FastMap<Key, Option<usize>> =
                            store.iter().map(|(k, cell)| (*k, cell.slot)).collect();
                        for (from, k) in walked {
                            let to = match store.get(&k) {
                                None => {
                                    stale.remove(&k);
                                    None
                                }
                                Some(cell) if band && cell.band_reject(lo, hi) => continue,
                                Some(cell) => {
                                    want.push(k);
                                    slots_after.insert(k, cell.next);
                                    cell.next
                                }
                            };
                            model.remove(&(from, k));
                            if let Some(to) = to {
                                model.insert((to, k));
                            }
                        }
                        let mut visits = Vec::new();
                        if band {
                            agenda.walk_band(lo, hi, &mut store, Stale::Drop, "test", visit(&mut visits));
                        } else {
                            agenda.walk_through(lo, &mut store, Stale::Drop, visit(&mut visits));
                        }
                        assert_eq!(visits, want, "visits: {}", ctx());
                        let slots_now: FastMap<Key, Option<usize>> = store.iter().map(|(k, cell)| (*k, cell.slot)).collect();
                        assert_eq!(slots_now, slots_after, "slots: {}", ctx());
                    }
                }
                assert_eq!(agenda.pairs(), model, "{}", ctx());
                assert!(agenda.moved.is_empty(), "{}", ctx());
                if stale.is_empty() {
                    coherent(&agenda, &store);
                }
            }
        }
    }
}
