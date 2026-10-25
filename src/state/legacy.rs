//! The walks over the time path's agenda that [`super::agenda`] and
//! [`super::store`] replace, and the insert of a record that keeps the
//! agenda in step, frozen as the operators wrote them before src/state
//! replaced them, over a generic store. Oracles only: the tests of `agenda`
//! and `store` compare their walks and `KeyedStore::upsert` with them.
//!
//! The eight operators that walked a copy of their agenda (since_finite,
//! since_agg, since_agg_let_past, once_finite, until_finite, until_agg,
//! eventually_finite and eventually_agg) wrote one walk over the copy, for a
//! band from above 0, and one of two walks over every key, for a band from
//! 0 or an order the aggregation must keep: since_finite, once_finite,
//! until_finite and eventually_finite skip every key whose state rejects the
//! band; the four aggregations skip one only while `agenda_on`, which also
//! decides whether the walk refiles. Their copies differ otherwise in the
//! visit alone (the bounded ONCE, eventually_finite and eventually_agg hand the
//! visit's verdicts on after the refile, which neither reads) and in the
//! message of the debug audit, which `KeyAgenda::check_superset` replaces and
//! the copies here leave out. NOT SINCE and NOT UNTIL walk their agenda in
//! place, in one walk that differs between them in the visit alone.
//!
//! The thirteen inserts of a record that keep the eight operators' agendas in
//! step (`match old_u`) and the two of NOT SINCE and NOT UNTIL differ in what
//! they do with the key's state alone, and in whether the operator keeps
//! an agenda (`sweeps`, `agenda_on`, `indexed`); one copy stands for them.
//!
//! The copies read a key's slot as `AgendaSlot::slot`. The eight operators
//! read it as a time point every key had, the NOT walks and inserts as an
//! `Option`; a slot that becomes `None` takes the key out of the agenda, as
//! the NOT walks and the clean-up's refile did. With every slot `Some`, the
//! copies are the operators' code.

use std::collections::BTreeSet;

use crate::building_blocks::fast_hash::FastMap;
use crate::state::agenda::{AgendaKey, AgendaSlot, Banded};

/// The walk over a copy of the agenda (since_finite's, from
/// `hot_scratch.clear()` to the end of its drain): the keys filed at `lo` or
/// above, in the agenda's order, each refiled right after its visit.
pub(super) fn copied_agenda_walk<K: AgendaKey, S: Banded>(
    lo: usize,
    hi: usize,
    alphas: &mut FastMap<K, S>,
    key_index: &mut BTreeSet<(usize, K)>,
    hot_scratch: &mut Vec<(usize, K)>,
    mut visit: impl FnMut(&K, &mut S),
) {
    hot_scratch.clear();
    hot_scratch.extend(key_index.range((lo, K::LEAST)..).cloned());
    for (slot_u, key) in hot_scratch.drain(..) {
        let alpha = alphas.get_mut(&key).unwrap();
        if alpha.band_reject(lo, hi) {
            continue;
        }
        visit(&key, alpha);
        let new_u = alpha.slot();
        if new_u != Some(slot_u) {
            key_index.remove(&(slot_u, key.clone()));
            if let Some(new_u) = new_u {
                key_index.insert((new_u, key.clone()));
            }
        }
    }
}

/// The walk over every key that skips each key whose state rejects the band
/// (since_finite's arm for a band from 0), in the map's order.
pub(super) fn every_key_walk<K: AgendaKey, S: Banded>(
    lo: usize,
    hi: usize,
    alphas: &mut FastMap<K, S>,
    key_index: &mut BTreeSet<(usize, K)>,
    mut visit: impl FnMut(&K, &mut S),
) {
    alphas.iter_mut().for_each(|(tuple, alpha)| {
        if alpha.band_reject(lo, hi) {
            return;
        }
        let old_u = alpha.slot();
        visit(tuple, alpha);
        let new_u = alpha.slot();
        if new_u != old_u {
            if let Some(old_u) = old_u {
                key_index.remove(&(old_u, tuple.clone()));
            }
            if let Some(new_u) = new_u {
                key_index.insert((new_u, tuple.clone()));
            }
        }
    });
}

/// The walk over every key that skips a key whose state rejects the band, and
/// refiles, only while `agenda_on` (since_agg's arm for a band from 0, or an
/// order the aggregation keeps), in the map's order.
pub(super) fn every_key_walk_while_on<K: AgendaKey, S: Banded>(
    lo: usize,
    hi: usize,
    agenda_on: bool,
    alphas: &mut FastMap<K, S>,
    key_index: &mut BTreeSet<(usize, K)>,
    mut visit: impl FnMut(&K, &mut S),
) {
    alphas.iter_mut().for_each(|(tuple, alpha)| {
        if agenda_on && alpha.band_reject(lo, hi) {
            return;
        }
        let old_u = alpha.slot();
        visit(tuple, alpha);
        if agenda_on {
            let new_u = alpha.slot();
            if new_u != old_u {
                if let Some(old_u) = old_u {
                    key_index.remove(&(old_u, tuple.clone()));
                }
                if let Some(new_u) = new_u {
                    key_index.insert((new_u, tuple.clone()));
                }
            }
        }
    });
}

/// The in-place walk of NOT SINCE and NOT UNTIL: the keys filed at
/// `ceiling` or below, in the agenda's order; a stale key and every visited
/// key whose slot moved are refiled once the walk is through.
pub(super) fn not_walk<K: AgendaKey, S: AgendaSlot>(
    ceiling: usize,
    alphas: &mut FastMap<K, S>,
    key_index: &mut BTreeSet<(usize, K)>,
    moved_slots: &mut Vec<(usize, K, Option<usize>)>,
    mut visit: impl FnMut(&K, &mut S),
) {
    for (old_min, tuple) in key_index.range(..(ceiling.saturating_add(1), K::LEAST)) {
        let Some(betas) = alphas.get_mut(tuple) else {
            moved_slots.push((*old_min, tuple.clone(), None));
            continue;
        };
        visit(tuple, betas);
        let new_min = betas.slot();
        if new_min != Some(*old_min) {
            moved_slots.push((*old_min, tuple.clone(), new_min));
        }
    }
    for (old_min, tuple, new_min) in moved_slots.drain(..) {
        key_index.remove(&(old_min, tuple.clone()));
        if let Some(nm) = new_min {
            key_index.insert((nm, tuple));
        }
    }
}

/// The insert of a record (since_finite's on its left operand, from its
/// get-or-create to the end of its `match old_u`): the key's state, created
/// by `init` for a new key, goes to `body` with whether the key is new, and
/// the key is filed, or refiled, at the slot `body` leaves it at when the
/// operator keeps an agenda (`sweeps`).
pub(super) fn record_insert<K: AgendaKey, S: AgendaSlot, R>(
    tuple: &K,
    sweeps: bool,
    alphas: &mut FastMap<K, S>,
    key_index: &mut BTreeSet<(usize, K)>,
    init: impl FnOnce() -> S,
    body: impl FnOnce(&mut S, bool) -> R,
) -> R {
    let old_u = if !alphas.contains_key(tuple) {
        alphas.insert(tuple.clone(), init());
        None
    } else {
        Some(alphas.get(tuple).unwrap().slot())
    };
    let pseq = alphas.get_mut(tuple).unwrap();
    let out = body(pseq, old_u.is_none());
    let new_u = alphas.get(tuple).unwrap().slot();
    match old_u {
        _ if !sweeps => {}
        None => {
            if let Some(new_u) = new_u {
                key_index.insert((new_u, tuple.clone()));
            }
        }
        Some(old_u) if old_u != new_u => {
            if let Some(old_u) = old_u {
                key_index.remove(&(old_u, tuple.clone()));
            }
            if let Some(new_u) = new_u {
                key_index.insert((new_u, tuple.clone()));
            }
        }
        _ => {}
    }
    out
}
