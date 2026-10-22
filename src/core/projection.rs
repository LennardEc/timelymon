//! Projections of tuples onto some of their columns, the anti-joins' lookup
//! key, and the routing of tuples to workers by key.
//!
//! A [`Projection`] reads the columns at a list of positions, in the list's
//! order. A position past the tuple follows the projection's [`OutOfRange`]
//! rule, which is the rule of the site it serves: some sites leave such a
//! column out, others panic. Debug and checks builds check, when the
//! projection is built, that every position lies below the number of
//! columns of the tuples it reads.
//!
//! A projection hashes the columns it reads without building the key
//! (`fast_hash_columns`), to the value `fast_hash` gives the key, so a
//! [`KeyRouter`] sends a tuple to the worker that the hash of its key picks.

use crate::building_blocks::fast_hash::fast_hash_columns;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::Valuation;
use std::ops::Range;

/// What a projection does with a position past the tuple.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutOfRange {
    /// The column is left out, so the key is shorter.
    Skip,
    /// The projection panics.
    Panic,
}

/// The columns at a list of positions, and the rule for a position past the
/// tuple.
#[derive(Clone, Debug)]
pub struct Projection {
    idx: Box<[usize]>,
    oob: OutOfRange,
}

impl Projection {
    /// The projection onto the positions `idx`, in that order, of tuples of
    /// `arity` columns. Debug and checks builds panic when a position lies at
    /// or past `arity`.
    pub fn new(idx: Vec<usize>, arity: usize, oob: OutOfRange) -> Self {
        if cfg!(any(debug_assertions, feature = "checks")) {
            assert!(
                idx.iter().all(|&i| i < arity),
                "a projection onto the positions {idx:?} reads past the {arity} columns of its tuples"
            );
        }
        Projection { idx: idx.into_boxed_slice(), oob }
    }

    /// The columns of `t` at the projection's positions, in its order.
    #[inline]
    pub fn gather(&self, t: &[Constant]) -> Valuation {
        match self.oob {
            OutOfRange::Skip => {
                let mut key = Vec::with_capacity(self.idx.len());
                key.extend(self.idx.iter().filter_map(|&i| t.get(i).cloned()));
                key
            }
            OutOfRange::Panic => self.idx.iter().map(|&i| t[i].clone()).collect(),
        }
    }

    /// The key (`gather`), and the other columns of `t`: those whose
    /// position is not in the list, in order.
    #[inline]
    pub fn split(&self, t: &[Constant]) -> (Valuation, Valuation) {
        let key = self.gather(t);
        let mut rest = Vec::with_capacity(t.len());
        rest.extend(t.iter().enumerate().filter(|(i, _)| !self.idx.contains(i)).map(|(_, c)| c.clone()));
        (key, rest)
    }

    /// `fast_hash(&self.gather(t))`, without building the key. Under `Panic`
    /// a position past `t` panics, as it does in `gather`.
    #[inline]
    pub fn hash(&self, t: &[Constant]) -> u64 {
        if self.oob == OutOfRange::Panic {
            for &i in self.idx.iter() {
                let _ = &t[i];
            }
        }
        fast_hash_columns(t, &self.idx)
    }
}

/// Moves the columns of a tuple to new positions: the let operators' renaming
/// of a definition's columns into the predicate's order.
#[derive(Clone, Debug)]
pub struct Scatter {
    positions: Box<[usize]>,
}

impl Scatter {
    /// The scatter that sends column `m` to position `positions[m]` of a
    /// tuple of as many columns as there are positions. Debug and checks
    /// builds panic when a position lies at or past that number.
    pub fn new(positions: Vec<usize>) -> Self {
        if cfg!(any(debug_assertions, feature = "checks")) {
            let n = positions.len();
            assert!(positions.iter().all(|&j| j < n), "a scatter onto the positions {positions:?} writes past its {n} columns");
        }
        Scatter { positions: positions.into_boxed_slice() }
    }

    /// `t` becomes a tuple of as many columns as there are positions, whose
    /// column `positions[m]` is the `m`-th column of `t`. A position that no
    /// column of `t` reaches holds `Int(0)`, and the columns of `t` past the
    /// number of positions are dropped. Only a column of `t` that lands on a
    /// position at or past that number panics.
    pub fn apply_in_place(&self, t: &mut Valuation) {
        let mut out = vec![Constant::Int(0); self.positions.len()];
        for (c, &j) in t.iter().zip(self.positions.iter()) {
            out[j] = c.clone();
        }
        *t = out;
    }
}

/// The lookup key of a left tuple of an anti-join, in the column order of
/// the right operand's stored tuples: the key columns of the left tuple,
/// scattered to their positions in the right operand unless those are
/// sorted.
#[derive(Clone, Debug)]
pub enum KeySplit {
    /// The positions are sorted: the gathered key is the lookup key.
    Sorted(Projection),
    /// The gathered key's `m`-th column goes to position `positions[m]`.
    Scatter { key: Projection, positions: Box<[usize]> },
}

impl KeySplit {
    /// `Sorted` when `positions` are sorted, else `Scatter`.
    pub fn new(key: Projection, positions: Vec<usize>) -> Self {
        if positions.is_sorted() {
            KeySplit::Sorted(key)
        } else {
            KeySplit::Scatter { key, positions: positions.into_boxed_slice() }
        }
    }

    /// The lookup key of `alpha`. A scatter starts from a copy of the
    /// gathered key and writes its `m`-th column to position `positions[m]`,
    /// in the order of the positions; a position at or past the key's length
    /// is skipped, and a write that would read a column past the key's
    /// length panics.
    #[inline]
    pub fn split(&self, alpha: &[Constant]) -> Valuation {
        match self {
            KeySplit::Sorted(key) => key.gather(alpha),
            KeySplit::Scatter { key, positions } => {
                let gathered = key.gather(alpha);
                let mut out = gathered.clone();
                for (m, &j) in positions.iter().enumerate() {
                    if j < out.len() {
                        out[j] = gathered[m].clone();
                    }
                }
                out
            }
        }
    }
}

/// Where a tuple goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// To one worker: this hash of the tuple's key, modulo the number of
    /// workers.
    One(u64),
    /// To every worker.
    All,
}

impl Route {
    /// The workers of the route, out of `peers`.
    fn workers(self, peers: u64) -> Range<u64> {
        match self {
            Route::One(hash) => {
                let worker = hash % peers;
                worker..worker + 1
            }
            Route::All => 0..peers,
        }
    }

    /// `record` paired with each worker of the route, out of `peers`, in
    /// increasing order: the last worker gets `record` itself and every other
    /// one a clone, so a record for one worker moves without a clone.
    pub fn fan_out<R: Clone>(self, peers: u64, record: R) -> Vec<(u64, R)> {
        let workers = self.workers(peers);
        if workers.end - workers.start <= 1 {
            return vec![(workers.start, record)];
        }
        let mut out = Vec::with_capacity((workers.end - workers.start) as usize);
        for worker in workers.start..workers.end - 1 {
            out.push((worker, record.clone()));
        }
        out.push((workers.end - 1, record));
        out
    }
}

/// Which tuples a router sends to every worker instead of the one their
/// key's hash picks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broadcast {
    /// None: every tuple goes to the worker its key's hash picks.
    Never,
    /// The empty tuple goes to every worker.
    EmptyTuple,
    /// Every tuple goes to every worker: a side that cannot project the whole
    /// key, whose tuples can meet partners under many keys.
    Always,
}

impl Broadcast {
    /// The rule of an operand's distribution: the empty tuple of a temporal
    /// operator's left operand or of an anti-join's right operand goes to
    /// every worker.
    pub fn of_operand(temporal_lhs: bool, rational_rhs: bool) -> Self {
        if temporal_lhs || rational_rhs {
            Broadcast::EmptyTuple
        } else {
            Broadcast::Never
        }
    }

    /// The rule of an aggregation's distribution: a side that does not
    /// project every group-by variable goes to every worker, and so does the
    /// empty tuple of the right operand.
    pub fn of_aggregation_side(is_rhs: bool, projection_is_total: bool) -> Self {
        if !projection_is_total {
            Broadcast::Always
        } else if is_rhs {
            Broadcast::EmptyTuple
        } else {
            Broadcast::Never
        }
    }
}

/// Routes tuples to workers by the hash of their key, or to every worker as
/// its [`Broadcast`] rule says.
#[derive(Clone, Debug)]
pub struct KeyRouter {
    key: Projection,
    broadcast: Broadcast,
}

impl KeyRouter {
    /// Routes by the hash of `key`, with the broadcast rule `broadcast`.
    pub fn new(key: Projection, broadcast: Broadcast) -> Self {
        KeyRouter { key, broadcast }
    }

    /// `All` when the broadcast rule sends `t` to every worker; else the
    /// hash of `t`'s key.
    #[inline]
    pub fn route(&self, t: &[Constant]) -> Route {
        match self.broadcast {
            Broadcast::Always => Route::All,
            Broadcast::EmptyTuple if t.is_empty() => Route::All,
            _ => Route::One(self.key.hash(t)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Broadcast, KeyRouter, KeySplit, OutOfRange, Projection, Route, Scatter};
    use crate::building_blocks::fast_hash::fast_hash;
    use crate::core::legacy;
    use crate::operators::non_temporal_shared_functions::split_keys;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::types::TransmissionRange::Single;
    use crate::types::{TransmissionType, Valuation};
    use std::panic::{catch_unwind, AssertUnwindSafe};

    /// The number of columns the test projections are built for: every
    /// position of `position_lists` passes the arity check, and position 4
    /// lies past every tuple of `tuples`.
    const ARITY: usize = 5;

    /// Every list of at most three positions on 0..=4 (156).
    fn position_lists() -> Vec<Vec<usize>> {
        let mut lists = vec![Vec::new()];
        let mut longest = vec![Vec::new()];
        for _ in 0..3 {
            longest = longest
                .iter()
                .flat_map(|list: &Vec<usize>| {
                    (0..ARITY).map(move |i| list.iter().copied().chain([i]).collect::<Vec<usize>>())
                })
                .collect();
            lists.extend(longest.iter().cloned());
        }
        assert_eq!(lists.len(), 156);
        lists
    }

    /// Tuples of 0..=4 distinct constants.
    fn tuples() -> Vec<Valuation> {
        let all = [Constant::Int(7), Constant::Str("x".into()), Constant::Int(-3), Constant::Str(String::new())];
        (0..=all.len()).map(|n| all[..n].to_vec()).collect()
    }

    /// What `f` returns, or `None` when it panics.
    fn outcome<R>(f: impl FnOnce() -> R) -> Option<R> {
        catch_unwind(AssertUnwindSafe(f)).ok()
    }

    /// Every list of at most three positions over every tuple of at most
    /// four columns, positions past the tuple included: `gather`, `split`
    /// and `hash` equal the helpers they replace, the gather that skips such
    /// a position, the one that panics on it, the join's split and the hash
    /// of the gathered key. Under `Panic` both sides panic, or neither does
    /// and they agree.
    #[test]
    fn gather_split_and_hash_equal_the_helpers_they_replace() {
        let mut panics = 0;
        for idx in position_lists() {
            let skip = Projection::new(idx.clone(), ARITY, OutOfRange::Skip);
            let panic = Projection::new(idx.clone(), ARITY, OutOfRange::Panic);
            for t in tuples() {
                let ctx = format!("positions {idx:?} of {t:?}");
                let key = legacy::gather_skip(&t, &idx);
                assert_eq!(skip.gather(&t), key, "{ctx}");
                assert_eq!(skip.split(&t), split_keys(t.clone(), &idx), "{ctx}");
                assert_eq!(skip.hash(&t), fast_hash(&key), "{ctx}");

                let old = outcome(|| legacy::gather_panic(&t, &idx));
                assert_eq!(outcome(|| panic.gather(&t)), old, "{ctx}");
                assert_eq!(outcome(|| panic.split(&t)), old.as_ref().map(|_| split_keys(t.clone(), &idx)), "{ctx}");
                assert_eq!(outcome(|| panic.hash(&t)), old.as_ref().map(fast_hash), "{ctx}");
                panics += usize::from(old.is_none());
            }
        }
        assert!(panics > 0);
    }

    /// `Scatter` equals the let operators' scatter on every list of at most
    /// three positions over every tuple of at most four columns: both panic,
    /// or neither does and they agree. Lists with a position at or past
    /// their length are built in a release-like way (the constructor's check
    /// is the debug-build guard against them), so the panics are compared too.
    #[test]
    fn scatter_equals_the_let_scatter() {
        let mut panics = 0;
        for idx in position_lists() {
            let scatter = Scatter { positions: idx.clone().into_boxed_slice() };
            for t in tuples() {
                let new = outcome(|| {
                    let mut t = t.clone();
                    scatter.apply_in_place(&mut t);
                    t
                });
                let old = outcome(|| {
                    let mut record: TransmissionType = (t.clone(), vec![Single(3)]);
                    legacy::scatter_in_place(&mut record, &idx);
                    record.0
                });
                assert_eq!(new, old, "positions {idx:?} of {t:?}");
                panics += usize::from(old.is_none());
            }
        }
        assert!(panics > 0);
    }

    /// `KeySplit` equals the anti-joins' boxed splitters for every key list
    /// and every position list of at most three positions, over every tuple
    /// of at most four columns (121,680 cases): the key half of the join's
    /// split, scattered unless the positions are sorted. Both panic, or
    /// neither does and they agree.
    #[test]
    fn key_split_equals_the_boxed_splitters() {
        let lists = position_lists();
        let (mut cases, mut panics) = (0, 0);
        for key in &lists {
            for positions in &lists {
                let split = KeySplit::new(Projection::new(key.clone(), ARITY, OutOfRange::Skip), positions.clone());
                assert_eq!(matches!(split, KeySplit::Sorted(_)), positions.is_sorted(), "{positions:?}");
                for t in tuples() {
                    let old = outcome(|| {
                        let k = split_keys(t.clone(), key).0;
                        if positions.is_sorted() {
                            k
                        } else {
                            legacy::scatter_over(k, positions)
                        }
                    });
                    assert_eq!(outcome(|| split.split(&t)), old, "key {key:?}, positions {positions:?}, {t:?}");
                    cases += 1;
                    panics += usize::from(old.is_none());
                }
            }
        }
        assert_eq!(cases, 156 * 156 * 5);
        assert!(panics > 0);
    }

    /// The workers a fan-out sends `t` to, each with whether it gets the
    /// record itself rather than a clone (a moved `Vec` keeps its buffer),
    /// after checking that every copy equals the record.
    fn workers_of(t: &Valuation, fan_out: impl FnOnce(TransmissionType) -> Vec<(u64, TransmissionType)>) -> Vec<(u64, bool)> {
        let ranges = vec![Single(9)];
        let buffer = ranges.as_ptr();
        let out = fan_out((t.clone(), ranges));
        out.iter()
            .map(|(worker, (tuple, ranges))| {
                assert_eq!((tuple, ranges), (t, &vec![Single(9)]));
                (*worker, ranges.as_ptr() == buffer)
            })
            .collect()
    }

    /// `KeyRouter` with `fan_out` against `distribute` and `distribute_agg`,
    /// for every key list of at most three positions, every tuple of at most
    /// four columns, both flags of each function and 1..=4 workers: the same
    /// workers in the same order, and the same one, the last, gets the
    /// record itself.
    #[test]
    fn routes_equal_the_distributions() {
        let (mut all, mut one) = (0, 0);
        for key in position_lists() {
            let projection = Projection::new(key.clone(), ARITY, OutOfRange::Skip);
            for t in tuples() {
                for peers in 1..=4u64 {
                    for (a, b) in [(false, false), (false, true), (true, false), (true, true)] {
                        let ctx = format!("key {key:?} of {t:?}, flags {a} {b}, {peers} workers");
                        // distribute: a temporal operator's left operand, an anti-join's right operand
                        let (temporal_lhs, rational_rhs) = (a, b);
                        let router = KeyRouter::new(projection.clone(), Broadcast::of_operand(temporal_lhs, rational_rhs));
                        let route = router.route(&t);
                        let new = workers_of(&t, |r| route.fan_out(peers, r));
                        let old = workers_of(&t, |r| {
                            legacy::fan_out(legacy::distribute_destinations(&t, &key, temporal_lhs, rational_rhs, peers), r)
                        });
                        assert_eq!(new, old, "distribute: {ctx}");
                        assert_eq!(new.iter().filter(|(_, moved)| *moved).count(), 1, "{ctx}");
                        assert!(new.last().unwrap().1, "{ctx}");
                        if route == Route::All {
                            all += 1;
                        } else {
                            one += 1;
                        }

                        // distribute_agg: the right operand, a side that projects every group-by variable
                        let (is_rhs, projection_is_total) = (a, b);
                        let router =
                            KeyRouter::new(projection.clone(), Broadcast::of_aggregation_side(is_rhs, projection_is_total));
                        let new = workers_of(&t, |r| router.route(&t).fan_out(peers, r));
                        let old = workers_of(&t, |r| {
                            legacy::fan_out(
                                legacy::distribute_agg_destinations(&t, &key, is_rhs, projection_is_total, peers),
                                r,
                            )
                        });
                        assert_eq!(new, old, "distribute_agg: {ctx}");
                    }
                }
            }
        }
        assert!(all > 0 && one > 0);
    }

    /// Debug and checks builds refuse a position at or past the arity.
    #[test]
    #[cfg(any(debug_assertions, feature = "checks"))]
    fn a_position_at_or_past_the_arity_panics() {
        assert!(outcome(|| Projection::new(vec![2, 0, 1], 3, OutOfRange::Skip)).is_some());
        for idx in [vec![3], vec![0, 3], vec![1, 7, 0]] {
            for oob in [OutOfRange::Skip, OutOfRange::Panic] {
                assert!(outcome(|| Projection::new(idx.clone(), 3, oob)).is_none(), "{idx:?}");
            }
        }
        assert!(outcome(|| Projection::new(vec![0], 0, OutOfRange::Skip)).is_none());
        assert!(outcome(|| Projection::new(Vec::new(), 0, OutOfRange::Skip)).is_some());
    }
}
