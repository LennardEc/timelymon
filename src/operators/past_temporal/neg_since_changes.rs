//! `(NOT A) SINCE_I C` followed from time point to time point by its changes:
//! where a valuation v of C starts or stops satisfying it, in time-point order,
//! instead of every time point it holds at.
//!
//! Whether v holds (`neg_since_state::holds`) changes only where its witness j*
//! changes or stops counting:
//! - a C of v starts to reach a (at C's own time point when a = 0): it becomes
//!   the witness;
//! - an A of v's key after the witness: v stops until a later C reaches a;
//! - the witness's window closes (b finite): v stops until a later C reaches a.
//!
//! The tracker files every such event under its time point and, once A, C
//! (and the timestamps a dated window reads) are complete below a floor,
//! visits the events below it in time-point order and asks `holds` at each:
//! between two events nothing changes. A window's start for a > 0 and its end
//! are timestamps; a dated window turns them into time points once the
//! timestamps around them are final, under --tp-eq-ts they are plain
//! arithmetic.
//!
//! A time point without a timestamp lies between its dated neighbours, and
//! with b finite whether it is surely within the window depends on the next
//! dated time point: the time points after the last dated one wait for it (or
//! for the time stream to close).
//!
//! Work: the events, O(log n) each, instead of every live valuation at every
//! time point. Keys are pruned for the next time point to visit when touched
//! and in a sweep over all keys once the work since the last one reaches
//! their number (see `neg_since_state::prune_key` for what pruning keeps).

use std::collections::{BTreeMap, BTreeSet};

use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use crate::core::high_water::min_present;
use crate::core::projection::Projection;
use crate::operators::past_temporal::neg_since_state::{holds, prune_key, Dates, KeyState, Window};
use crate::types::Valuation;

/// Event kinds at a time point; A's are visited per key.
const ALPHA: u8 = 0;
const CHECK: u8 = 1;

pub(crate) struct NegSinceChanges {
    window: Window,
    /// The key of a valuation of C: A's variables, in their order.
    key_in_beta: Projection,
    keys: HashMap<Valuation, KeyState>,
    dates: Dates,
    /// Every change below this time point has been reported.
    visited: usize,
    /// The valuations of C that hold at `visited - 1`.
    holding: HashSet<Valuation>,
    /// Keys with an A at a time point not visited yet.
    alpha_at: BTreeMap<usize, Vec<Valuation>>,
    /// Valuations whose C starts to reach a at a time point not visited yet.
    reach_at: BTreeMap<usize, Vec<Valuation>>,
    /// Dated windows with a > 0: C's whose start is not known yet, by their
    /// time point (a later C starts no earlier).
    unplaced: BTreeMap<usize, Vec<Valuation>>,
    /// b finite: holding valuations by the end of their witness's window, a
    /// time point under --tp-eq-ts (the first one beyond it), a timestamp
    /// otherwise (the last one within it). Entries of a replaced witness are
    /// left behind and only cost a visit.
    closes_at: BTreeMap<usize, Vec<Valuation>>,
    /// Highest time point any input delivered.
    max_tp: Option<usize>,
    /// Highest floor any input showed: every time point below it exists, also
    /// one that carried nothing this worker received (the plain SINCE extends
    /// its verdicts up to A's floor).
    floor_seen: usize,
    touched: Vec<Valuation>,
    work_since_sweep: usize,
    /// Least work between two sweeps (lowered by tests).
    sweep_min: usize,
}

impl NegSinceChanges {
    pub(crate) fn new(window: Window, key_in_beta: Projection) -> Self {
        NegSinceChanges {
            window,
            key_in_beta,
            keys: HashMap::default(),
            dates: Dates::default(),
            visited: 0,
            holding: HashSet::default(),
            alpha_at: BTreeMap::new(),
            reach_at: BTreeMap::new(),
            unplaced: BTreeMap::new(),
            closes_at: BTreeMap::new(),
            max_tp: None,
            floor_seen: 0,
            touched: Vec::new(),
            work_since_sweep: 0,
            sweep_min: 1024,
        }
    }

    /// The next time point to visit: every change below it has been reported.
    pub(crate) fn visited(&self) -> usize {
        self.visited
    }

    pub(crate) fn max_tp(&self) -> Option<usize> {
        self.max_tp
    }

    fn see(&mut self, tp: usize) {
        self.max_tp = Some(self.max_tp.map_or(tp, |m| m.max(tp)));
    }

    /// A time point the time stream named, with its timestamp.
    pub(crate) fn insert_time(&mut self, tp: usize, ts: usize) {
        self.see(tp);
        if self.window.dated() {
            self.dates.insert(tp, ts);
        }
    }

    pub(crate) fn insert_alpha(&mut self, key: Valuation, tp: usize) {
        self.see(tp);
        self.keys.entry(key.clone()).or_default().alphas.insert(tp);
        self.alpha_at.entry(tp).or_default().push(key.clone());
        self.touched.push(key);
        self.work_since_sweep += 1;
    }

    pub(crate) fn insert_beta(&mut self, beta: Valuation, tp: usize) {
        self.see(tp);
        let key = self.key_in_beta.gather(&beta);
        self.keys.entry(key.clone()).or_default().betas.entry(beta.clone()).or_default().insert(tp);
        let w = self.window;
        if w.a == 0 {
            self.reach_at.entry(tp).or_default().push(beta);
        } else if w.tp_eq_ts {
            self.reach_at.entry(tp + w.a).or_default().push(beta);
        } else {
            self.unplaced.entry(tp).or_default().push(beta);
        }
        self.touched.push(key);
        self.work_since_sweep += 1;
    }

    /// Visits every time point below `complete` (all closed: None) that can be
    /// decided, appending (time point, valuation, holds from there on) in
    /// time-point order. `beta_floor` is C's floor (None: closed), for the
    /// clean-up, and `seen` the highest floor any input shows now. Returns the
    /// next time point to visit.
    pub(crate) fn advance(
        &mut self,
        complete: Option<usize>,
        beta_floor: Option<usize>,
        seen: Option<usize>,
        time_closed: bool,
        changes: &mut Vec<(usize, Valuation, bool)>,
    ) -> usize {
        let w = self.window;
        if let Some(s) = seen {
            self.floor_seen = self.floor_seen.max(s);
        }
        // Up to the floor (shared by all workers); once every input is
        // closed, up to the highest floor or time point seen.
        let target = match complete {
            Some(c) => c,
            None => self.max_tp.map_or(0, |m| m + 1).max(self.floor_seen),
        };
        // b finite: a time point after the last dated one is surely within a
        // window only once the next dated one is known.
        let end = if w.dated() && w.b.is_some() && !time_closed {
            match self.dates.last_dated_before(target) {
                Some(last) => target.min(last + 1),
                None => self.visited,
            }
        } else {
            target
        };
        if end <= self.visited {
            return self.visited;
        }
        let mut events: BTreeSet<(usize, u8, Valuation)> = BTreeSet::new();

        // a > 0, dated: a C starts at the first dated time point whose
        // timestamp surely reaches a past it. A start found below `end` rests
        // on final timestamps; one at or above it may still move.
        if w.dated() && w.a > 0 {
            while let Some((&j, _)) = self.unplaced.first_key_value() {
                let start = self.dates.upper(j).and_then(|hi| self.dates.first_dated_at_least(hi + w.a));
                match start {
                    Some(t) if t < end => {
                        let (_, betas) = self.unplaced.pop_first().unwrap();
                        self.reach_at.entry(t).or_default().extend(betas);
                    }
                    _ => break,
                }
            }
        }
        let later = self.alpha_at.split_off(&end);
        for (t, keys) in std::mem::replace(&mut self.alpha_at, later) {
            events.extend(keys.into_iter().map(|key| (t, ALPHA, key)));
        }
        let later = self.reach_at.split_off(&end);
        for (t, betas) in std::mem::replace(&mut self.reach_at, later) {
            events.extend(betas.into_iter().map(|beta| (t, CHECK, beta)));
        }
        if w.b.is_some() {
            while let Some((&deadline, _)) = self.closes_at.first_key_value() {
                match self.closing_point(deadline, end, time_closed) {
                    Some(t) => {
                        let (_, betas) = self.closes_at.pop_first().unwrap();
                        let t = t.max(self.visited);
                        events.extend(betas.into_iter().map(|beta| (t, CHECK, beta)));
                    }
                    None => break,
                }
            }
        }

        let empty = KeyState::default();
        while let Some((t, kind, x)) = events.pop_first() {
            self.work_since_sweep += 1;
            if kind == ALPHA {
                let Some(state) = self.keys.get(&x) else { continue };
                for beta in state.betas.keys() {
                    if self.holding.contains(beta) && !holds(state, beta, t, &w, &self.dates) {
                        self.holding.remove(beta);
                        changes.push((t, beta.clone(), false));
                    }
                }
                continue;
            }
            let key = self.key_in_beta.gather(&x);
            let state = self.keys.get(&key).unwrap_or(&empty);
            let now = holds(state, &x, t, &w, &self.dates);
            if now != self.holding.contains(&x) {
                if now {
                    self.holding.insert(x.clone());
                } else {
                    self.holding.remove(&x);
                }
                changes.push((t, x.clone(), now));
            }
            if now && w.b.is_some() {
                // file the end of the (possibly new) witness's window
                let witness = state
                    .betas
                    .get(&x)
                    .and_then(|tps| w.witness(t, tps, &self.dates))
                    .expect("a holding valuation has a witness");
                let deadline = if w.tp_eq_ts { witness + w.b.unwrap() + 1 } else { self.dates.lower(witness) + w.b.unwrap() };
                match self.closing_point(deadline, end, time_closed) {
                    Some(close) => {
                        events.insert((close.max(t + 1), CHECK, x));
                    }
                    None => self.closes_at.entry(deadline).or_default().push(x),
                }
            }
        }
        self.visited = end;
        self.clean_up(beta_floor);
        end
    }

    /// The time point at which a window ending at `deadline` (see
    /// `closes_at`) closes, if that is below `end` (and so final).
    fn closing_point(&self, deadline: usize, end: usize, time_closed: bool) -> Option<usize> {
        let close = if self.window.tp_eq_ts {
            deadline
        } else {
            // the first time point after the last dated one within the window;
            // it is final once a dated time point beyond it is known, or the
            // time stream is closed
            let last = self.dates.last_dated_at_most(deadline);
            let close = last.map_or(0, |l| l + 1);
            let next_known = match last {
                Some(l) => self.dates.first_dated_after(l).is_some(),
                None => self.dates.first_dated_at_least(0).is_some(),
            };
            if !next_known && !time_closed {
                return None;
            }
            close
        };
        (close < end).then_some(close)
    }

    fn clean_up(&mut self, beta_floor: Option<usize>) {
        let floor = self.visited;
        let w = self.window;
        for key in std::mem::take(&mut self.touched) {
            if let Some(state) = self.keys.get_mut(&key) {
                if prune_key(state, floor, beta_floor, &w, &self.dates) {
                    self.keys.remove(&key);
                }
            }
        }
        if self.work_since_sweep >= self.keys.len().max(self.sweep_min) {
            self.work_since_sweep = 0;
            let dates = &self.dates;
            self.keys.retain(|_, state| !prune_key(state, floor, beta_floor, &w, dates));
            if w.dated() {
                // timestamps a question, a kept C or a pending start can still read
                let lowest_beta =
                    self.keys.values().flat_map(|s| s.betas.values().filter_map(|tps| tps.first().copied())).min();
                let lowest_unplaced = self.unplaced.keys().next().copied();
                let bound =
                    min_present(min_present(min_present(lowest_beta, beta_floor), lowest_unplaced), Some(floor)).unwrap();
                self.dates.prune_below(bound);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::projection::OutOfRange;
    use crate::parser::formula_syntax_tree::Constant::Int;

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

    enum Delivery {
        Alpha(usize, usize),
        Beta(usize, usize, usize),
        Time(usize),
    }

    /// The changes the tracker reports, replayed from time point 0 on, are
    /// exactly where `holds` over the whole history changes, whatever the
    /// delivery order, the floors (each input's lowest time point not yet
    /// delivered, as watermarks would move them) and the pruning on the way.
    /// Keys (A) with two valuations of C each; dated (repeated timestamps,
    /// time points without a timestamp) and tp = ts; a = 0 and a > 0; bounded
    /// and not.
    #[test]
    fn changes_follow_holds() {
        let mut checked = 0usize;
        let mut holding_points = 0usize;
        for seed in 1..=6_000u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 1 + rng.below(28);
            let tp_eq_ts = rng.below(3) == 0;
            let a = [0, 0, 1, 2][rng.below(4)];
            let b = [None, Some(a), Some(a + 1), Some(a + 3), Some(a + 6)][rng.below(5)];
            let window = Window { a, b, tp_eq_ts };

            let mut ts = Vec::with_capacity(n);
            let mut clock = rng.below(3);
            for tp in 0..n {
                ts.push(if tp_eq_ts { tp } else { clock });
                clock += [0, 1, 1, 2, 3][rng.below(5)];
            }
            let dated: Vec<bool> = (0..n).map(|_| tp_eq_ts || rng.below(5) != 0).collect();
            let mut deliveries = Vec::new();
            for tp in 0..n {
                for key in 0..2 {
                    if rng.below(5) == 0 {
                        deliveries.push(Delivery::Alpha(key, tp));
                    }
                    for x in 0..2 {
                        if rng.below(4) == 0 {
                            deliveries.push(Delivery::Beta(key, x, tp));
                        }
                    }
                }
                if dated[tp] {
                    deliveries.push(Delivery::Time(tp));
                }
            }
            // out of order: a random order within a sliding lag
            let lag = [1, 3, 8, 100][rng.below(4)];
            let position = |d: &Delivery| match d {
                Delivery::Alpha(_, tp) | Delivery::Beta(_, _, tp) | Delivery::Time(tp) => *tp,
            };
            let mut keyed: Vec<(usize, usize, usize)> =
                (0..deliveries.len()).map(|i| (position(&deliveries[i]) + rng.below(lag), rng.below(1000), i)).collect();
            keyed.sort();
            let order: Vec<usize> = keyed.into_iter().map(|(_, _, i)| i).collect();

            let mut tracker = NegSinceChanges::new(window, Projection::new(vec![0], 2, OutOfRange::Panic));
            tracker.sweep_min = 1;
            // the highest time point counts as delivered (as the time stream would)
            tracker.see(n - 1);
            let mut changes = Vec::new();
            let mut pending = [vec![0usize; n], vec![0usize; n], vec![0usize; n]];
            for d in &deliveries {
                match d {
                    Delivery::Alpha(_, tp) => pending[0][*tp] += 1,
                    Delivery::Beta(_, _, tp) => pending[1][*tp] += 1,
                    Delivery::Time(tp) => pending[2][*tp] += 1,
                }
            }
            let floor = |p: &Vec<usize>| p.iter().position(|&c| c > 0).unwrap_or(n);
            for (step, &i) in order.iter().enumerate() {
                match &deliveries[i] {
                    Delivery::Alpha(key, tp) => {
                        tracker.insert_alpha(vec![Int(*key as i64)], *tp);
                        pending[0][*tp] -= 1;
                    }
                    Delivery::Beta(key, x, tp) => {
                        tracker.insert_beta(vec![Int(*key as i64), Int(*x as i64)], *tp);
                        pending[1][*tp] -= 1;
                    }
                    Delivery::Time(tp) => {
                        tracker.insert_time(*tp, ts[*tp]);
                        pending[2][*tp] -= 1;
                    }
                }
                if step % (1 + rng.below(3)) == 0 {
                    let (fa, fb, ft) = (floor(&pending[0]), floor(&pending[1]), floor(&pending[2]));
                    let mut complete = fa.min(fb);
                    if window.dated() {
                        complete = complete.min(ft);
                    }
                    tracker.advance(Some(complete), Some(fb), Some(fa.max(fb).max(ft)), false, &mut changes);
                }
            }
            tracker.advance(None, None, None, true, &mut changes);
            assert_eq!(tracker.visited(), n, "seed {seed}: visited {}", tracker.visited());

            // replay against holds over the whole history
            let mut full: HashMap<Valuation, KeyState> = HashMap::default();
            let mut all_dates = Dates::default();
            for d in &deliveries {
                match d {
                    Delivery::Alpha(key, tp) => {
                        full.entry(vec![Int(*key as i64)]).or_default().alphas.insert(*tp);
                    }
                    Delivery::Beta(key, x, tp) => {
                        full.entry(vec![Int(*key as i64)])
                            .or_default()
                            .betas
                            .entry(vec![Int(*key as i64), Int(*x as i64)])
                            .or_default()
                            .insert(*tp);
                    }
                    Delivery::Time(tp) => all_dates.insert(*tp, ts[*tp]),
                }
            }
            let mut last_tp = 0;
            for (t, _, _) in &changes {
                assert!(*t >= last_tp, "seed {seed}: changes out of order {changes:?}");
                last_tp = *t;
            }
            let empty = KeyState::default();
            for key in 0..2i64 {
                for x in 0..2i64 {
                    let beta = vec![Int(key), Int(x)];
                    let state = full.get(&vec![Int(key)]).unwrap_or(&empty);
                    let mut now = false;
                    let mut mine = changes.iter().filter(|(_, v, _)| *v == beta).peekable();
                    for i in 0..n {
                        while let Some((t, _, on)) = mine.peek() {
                            if *t > i {
                                break;
                            }
                            assert_ne!(now, *on, "seed {seed}: {beta:?} reported twice as {on} at {t}");
                            now = *on;
                            mine.next();
                        }
                        let expected = holds(state, &beta, i, &window, &all_dates);
                        assert_eq!(
                            expected,
                            now,
                            "seed {seed}: {beta:?} at {i}, [{a},{b:?}], tp = ts {tp_eq_ts}, ts {ts:?}, \
                             dated {dated:?}, lag {lag}, changes {:?}",
                            changes.iter().filter(|(_, v, _)| *v == beta).collect::<Vec<_>>()
                        );
                        checked += 1;
                        holding_points += expected as usize;
                    }
                }
            }
        }
        assert!(holding_points > checked / 10, "{holding_points} of {checked} time points hold");
    }
}
