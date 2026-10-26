//! The state the lazy negated-SINCE join (lazy_neg_since_join) keeps for
//! `(NOT A) SINCE_I C` and asks at the time points of B.
//!
//! Per key (a valuation of A's variables, which C binds all of) the time points
//! of A, and per valuation v of C those of C. At time point i, let j* be the
//! latest time point j <= i with C(v) at j and tau_i - tau_j >= a. v holds at i
//! iff j* exists, tau_i - tau_j* <= b, and no A(v's key) lies in (j*, i]. j* is
//! the only candidate that matters: an earlier C leaves more time points for an
//! A to fall into and is no closer to i.
//!
//! A time point that carried no timestamp only lies between its dated
//! neighbours: the window conditions must hold for every timestamp it can still
//! have. Dates arrive in any order, so its upper neighbour is the nearest dated
//! time point after it only once none in between can still be dated. When each
//! time point is its timestamp (`Window::tp_eq_ts`), the window conditions and
//! the clean-up bounds are plain arithmetic.
//!
//! Clean-up. Future questions come at time points >= P, the floor. Of the C's
//! that reach every such question (j <= P, or under a lower bound a > 0, those
//! whose distance to any time point from P on is at least a), only the latest
//! can be j*. A C whose window closed before P is never in the window again,
//! and dropping it lets no earlier C through, whose window closed before. Of
//! the A's below P only the latest matters (every interval (j*, i] with i >= P
//! that contains one contains it), and an A at or below every C, present and
//! still to come (C's frontier), is in no such interval.

use std::collections::{BTreeMap, BTreeSet};

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::high_water::min_present;
use crate::types::Valuation;

/// Per key (a valuation of A): the time points of A, and per valuation of C
/// those of C.
#[derive(Default)]
pub(crate) struct KeyState {
    pub(crate) alphas: BTreeSet<usize>,
    pub(crate) betas: HashMap<Valuation, BTreeSet<usize>>,
}

/// The timestamps the time stream delivered, for windows that need them.
#[derive(Default, Clone)]
pub(crate) struct Dates {
    tp_ts: BTreeMap<usize, usize>,
    /// timestamp -> the highest time point with it
    ts_tp: BTreeMap<usize, usize>,
    /// timestamp -> the lowest time point with it
    ts_first: BTreeMap<usize, usize>,
}

impl Dates {
    pub(crate) fn insert(&mut self, tp: usize, ts: usize) {
        self.tp_ts.insert(tp, ts);
        let highest = self.ts_tp.entry(ts).or_insert(tp);
        if *highest < tp {
            *highest = tp;
        }
        let lowest = self.ts_first.entry(ts).or_insert(tp);
        if *lowest > tp {
            *lowest = tp;
        }
    }

    /// The timestamp of `tp`, if it has one.
    pub(crate) fn at(&self, tp: usize) -> Option<usize> {
        self.tp_ts.get(&tp).copied()
    }

    /// The lowest dated time point with a timestamp of at least `ts`.
    pub(crate) fn first_dated_at_least(&self, ts: usize) -> Option<usize> {
        self.ts_first.range(ts..).next().map(|(_, &tp)| tp)
    }

    /// The highest dated time point below `tp`.
    #[cfg(test)]
    pub(crate) fn last_dated_before(&self, tp: usize) -> Option<usize> {
        self.tp_ts.range(..tp).next_back().map(|(&dated, _)| dated)
    }

    /// The lowest dated time point above `tp`.
    #[cfg(test)]
    pub(crate) fn first_dated_after(&self, tp: usize) -> Option<usize> {
        self.tp_ts.range(tp + 1..).next().map(|(&dated, _)| dated)
    }

    /// The least timestamp `tp` can have: its own, or its dated predecessor's.
    pub(crate) fn lower(&self, tp: usize) -> usize {
        self.tp_ts.range(..=tp).next_back().map_or(0, |(_, &ts)| ts)
    }

    /// The greatest timestamp `tp` can have, None while no dated time point
    /// at or after it is known.
    pub(crate) fn upper(&self, tp: usize) -> Option<usize> {
        self.tp_ts.range(tp..).next().map(|(_, &ts)| ts)
    }

    /// Whether `upper(tp)` can no longer come down: `tp` is dated, or the
    /// nearest dated time point after it lies at or below `time_floor`, so
    /// every time point in between is complete on the time stream, or time
    /// is closed (None). Dates arrive in any order: until then a nearer, and
    /// earlier, timestamp can still come.
    pub(crate) fn upper_is_final(&self, tp: usize, time_floor: Option<usize>) -> bool {
        match (time_floor, self.tp_ts.range(tp..).next()) {
            (None, _) => true,
            (Some(floor), Some((&next, _))) => next == tp || next <= floor,
            (Some(_), None) => false,
        }
    }

    /// The highest dated time point with a timestamp of at most `ts`. Every
    /// time point up to it surely has a timestamp of at most `ts`, none after
    /// it does.
    pub(crate) fn last_dated_at_most(&self, ts: usize) -> Option<usize> {
        self.ts_tp.range(..=ts).next_back().map(|(_, &tp)| tp)
    }

    /// Forgets the time points below `tp`, but the last of them, which still
    /// bounds the timestamps of the undated time points after it.
    pub(crate) fn prune_below(&mut self, tp: usize) {
        let Some((&kept, &kept_ts)) = self.tp_ts.range(..tp).next_back() else {
            return;
        };
        self.tp_ts = self.tp_ts.split_off(&kept);
        self.ts_tp = self.ts_tp.split_off(&kept_ts);
        self.ts_first = self.ts_first.split_off(&kept_ts);
        // the kept time point is now the lowest one with its timestamp
        self.ts_first.insert(kept_ts, kept);
    }
}

/// The interval and how its timestamps are read.
#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub(crate) a: usize,
    pub(crate) b: Option<usize>,
    /// --tp-eq-ts: every time point of the trace is its own timestamp, and B
    /// and C hold at time points of the trace only; without the flag the
    /// window reads the timestamps the time stream gives.
    pub(crate) tp_eq_ts: bool,
}

impl Window {
    /// Whether the window reads timestamps from the time stream.
    pub(crate) fn dated(&self) -> bool {
        !self.tp_eq_ts && (self.a > 0 || self.b.is_some())
    }

    /// The latest C at or before `i` whose distance to `i` surely reaches `a`.
    pub(crate) fn witness(&self, i: usize, betas: &BTreeSet<usize>, dates: &Dates) -> Option<usize> {
        let last = if self.a == 0 {
            i
        } else if self.tp_eq_ts {
            i.checked_sub(self.a)?
        } else {
            let reach = dates.lower(i).checked_sub(self.a)?;
            dates.last_dated_at_most(reach)?.min(i)
        };
        betas.range(..=last).next_back().copied()
    }

    /// Whether `i` surely lies within `b` of the witness `j`. None while the
    /// greatest timestamp `i` can have is unknown. A time point is at distance
    /// 0 from itself, dated or not.
    pub(crate) fn reaches(&self, i: usize, j: usize, dates: &Dates) -> Option<bool> {
        let Some(b) = self.b else {
            return Some(true);
        };
        if i == j {
            return Some(true);
        }
        if self.tp_eq_ts {
            return Some(i - j <= b);
        }
        Some(dates.upper(i)? <= dates.lower(j) + b)
    }

    /// The least timestamp a question from `floor` on can have.
    pub(crate) fn floor_ts(&self, floor: usize, dates: &Dates) -> usize {
        if self.tp_eq_ts {
            floor
        } else {
            dates.lower(floor)
        }
    }

    /// The highest C time point that reaches every question from `floor` on
    /// (lower bound a): of the C's up to it only the latest can be a witness.
    pub(crate) fn reaching_all(&self, floor: usize, dates: &Dates) -> Option<usize> {
        if self.a == 0 {
            Some(floor)
        } else if self.tp_eq_ts {
            floor.checked_sub(self.a)
        } else {
            dates.last_dated_at_most(dates.lower(floor).checked_sub(self.a)?)
        }
    }

    /// Whether a C at `j` can no longer pass `reaches` for a question from
    /// `floor` on: every such question's timestamp exceeds the window. Bounds
    /// that only grow as timestamps arrive (j's own may still be missing):
    /// the greatest timestamp j can have, the least a question can.
    pub(crate) fn closed_before(&self, j: usize, floor: usize, dates: &Dates) -> bool {
        let Some(b) = self.b else {
            return false;
        };
        if self.tp_eq_ts {
            return j + b < floor;
        }
        match dates.upper(j) {
            Some(hi) => hi + b < self.floor_ts(floor, dates),
            None => false,
        }
    }
}

/// Whether the SINCE holds at `i` for the valuation `beta` of C, with A, C and
/// the timestamps up to `i` complete, and `i`'s greatest timestamp final
/// (`Dates::upper_is_final`) where the window has an upper bound.
pub(crate) fn holds(state: &KeyState, beta: &Valuation, i: usize, window: &Window, dates: &Dates) -> bool {
    let Some(betas) = state.betas.get(beta) else {
        return false;
    };
    let Some(j) = window.witness(i, betas, dates) else {
        return false;
    };
    if window.reaches(i, j, dates) != Some(true) {
        return false;
    }
    !(j < i && state.alphas.range(j + 1..=i).next().is_some())
}

pub(crate) fn indices_of(attrs: &[String], within: &[String]) -> Vec<usize> {
    attrs
        .iter()
        .map(|a| {
            within
                .iter()
                .position(|w| w == a)
                .unwrap_or_else(|| panic!("negated SINCE: `{a}` is not among {within:?}"))
        })
        .collect()
}

/// Prunes one key for questions from `floor` on, with C still delivering
/// from `beta_floor` (None: C is closed). Returns whether the key is empty.
pub(crate) fn prune_key(
    state: &mut KeyState,
    floor: usize,
    beta_floor: Option<usize>,
    window: &Window,
    dates: &Dates,
) -> bool {
    let reaching_all = window.reaching_all(floor, dates);
    state.betas.retain(|_, tps| {
        while let Some(&first) = tps.first() {
            if window.closed_before(first, floor, dates) {
                tps.pop_first();
            } else {
                break;
            }
        }
        if let Some(r) = reaching_all {
            // keep only the latest C up to r
            if let Some(&latest) = tps.range(..=r).next_back() {
                while let Some(&first) = tps.first() {
                    if first < latest {
                        tps.pop_first();
                    } else {
                        break;
                    }
                }
            }
        }
        !tps.is_empty()
    });
    // Only the latest A below the floor matters.
    if let Some(&latest) = state.alphas.range(..floor).next_back() {
        while let Some(&first) = state.alphas.first() {
            if first < latest {
                state.alphas.pop_first();
            } else {
                break;
            }
        }
    }
    // An A at or below every C, present and to come, is in no (j*, i].
    let lowest_beta = state.betas.values().filter_map(|tps| tps.first().copied()).min();
    match min_present(lowest_beta, beta_floor) {
        Some(bound) => {
            while let Some(&first) = state.alphas.first() {
                if first <= bound {
                    state.alphas.pop_first();
                } else {
                    break;
                }
            }
        }
        None => state.alphas.clear(),
    }
    state.alphas.is_empty() && state.betas.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::formula_syntax_tree::Constant;

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            (x % n as u64) as usize
        }
    }

    /// Pruning a key for questions from `floor` on keeps every verdict from
    /// `floor` on, whatever arrives afterwards: C from its frontier on, A from
    /// its own, timestamps the time stream had not delivered yet. Covers
    /// [a,b] and [a,*) with a = 0 and a > 0, dated (with undated time points
    /// and repeated timestamps) and tp = ts, and the timestamp pruning of the
    /// sweep.
    #[test]
    fn pruning_keeps_every_later_verdict() {
        let beta: Valuation = vec![Constant::Int(1)];
        let mut checked = 0usize;
        let mut true_verdicts = 0usize;
        for seed in 1..=20_000u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 2 + rng.below(30);
            let tp_eq_ts = rng.below(3) == 0;
            let a = [0, 0, 1, 2, 3][rng.below(5)];
            let b = [None, Some(a), Some(a + 1), Some(a + 3), Some(a + 6)][rng.below(5)];
            let window = Window { a, b, tp_eq_ts };

            let mut ts = Vec::with_capacity(n);
            let mut clock = rng.below(3);
            for tp in 0..n {
                ts.push(if tp_eq_ts { tp } else { clock });
                clock += [0, 1, 1, 2, 3][rng.below(5)];
            }
            let dated: Vec<bool> = (0..n).map(|_| tp_eq_ts || rng.below(6) != 0).collect();
            let alphas: Vec<usize> = (0..n).filter(|_| rng.below(4) == 0).collect();
            let betas: Vec<usize> = (0..n).filter(|_| rng.below(3) == 0).collect();

            let floor = rng.below(n + 1);
            let beta_floor = (rng.below(5) != 0).then(|| rng.below(n + 1));
            let alpha_floor = rng.below(n + 1);
            let time_floor = rng.below(n + 1);

            let (present_betas, later_betas): (Vec<usize>, Vec<usize>) = betas
                .iter()
                .partition(|&&j| beta_floor.map_or(true, |f| j < f) || rng.below(2) == 0);
            let (present_alphas, later_alphas): (Vec<usize>, Vec<usize>) =
                alphas.iter().partition(|&&k| k < alpha_floor || rng.below(2) == 0);
            let mut known = Dates::default();
            let mut later_dates = Vec::new();
            for tp in (0..n).filter(|&tp| dated[tp]) {
                if tp < time_floor || rng.below(2) == 0 {
                    known.insert(tp, ts[tp]);
                } else {
                    later_dates.push(tp);
                }
            }

            let mut full = KeyState::default();
            full.alphas.extend(alphas.iter().copied());
            full.betas.insert(beta.clone(), betas.iter().copied().collect());
            let mut all_dates = Dates::default();
            for tp in (0..n).filter(|&tp| dated[tp]) {
                all_dates.insert(tp, ts[tp]);
            }

            let mut pruned = KeyState::default();
            pruned.alphas.extend(present_alphas.iter().copied());
            if !present_betas.is_empty() {
                pruned.betas.insert(beta.clone(), present_betas.iter().copied().collect());
            }
            if prune_key(&mut pruned, floor, beta_floor, &window, &known) {
                pruned = KeyState::default();
            }
            // the sweep's timestamp pruning, then what arrives afterwards
            let lowest_beta = pruned.betas.values().filter_map(|tps| tps.first().copied()).min();
            let bound = min_present(min_present(lowest_beta, beta_floor), Some(floor)).unwrap();
            let mut probe_dates = known.clone();
            probe_dates.prune_below(bound);
            for tp in later_dates {
                probe_dates.insert(tp, ts[tp]);
            }
            pruned.alphas.extend(later_alphas.iter().copied());
            if !later_betas.is_empty() {
                pruned.betas.entry(beta.clone()).or_default().extend(later_betas.iter().copied());
            }

            for i in floor..n {
                let expected = holds(&full, &beta, i, &window, &all_dates);
                let got = holds(&pruned, &beta, i, &window, &probe_dates);
                assert_eq!(
                    expected, got,
                    "seed {seed}: i {i}, [{a},{b:?}], tp = ts {tp_eq_ts}, ts {ts:?}, dated {dated:?}, \
                     A {alphas:?} (frontier {alpha_floor}), C {betas:?} (frontier {beta_floor:?}), \
                     floor {floor}, time frontier {time_floor}, kept A {:?} C {:?}",
                    pruned.alphas,
                    pruned.betas.get(&beta)
                );
                checked += 1;
                true_verdicts += expected as usize;
            }
        }
        assert!(true_verdicts > checked / 20, "{true_verdicts} of {checked} verdicts hold");
    }
}
