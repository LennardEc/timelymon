//! A grouped aggregation over a negated UNTIL, `r <- f t; g ((NOT A) UNTIL_I C)`,
//! from where each valuation of C holds.
//!
//! Evaluated as an aggregation over the UNTIL's verdicts, every valuation of
//! C contributes a range for every time point it holds at, and the
//! aggregation splits its group's sequence for each. Here the UNTIL is
//! followed by where each valuation starts and stops holding, and each group
//! keeps the multiset of the terms of its holding valuations (`GroupTerms`):
//! a step from one decided time point to the next emits, per group, one range
//! per run of the same aggregate, as `neg_since_agg` does.
//!
//! `(NOT A) UNTIL_[a,b] C` holds at i for a valuation v of C when a C of v at
//! some j >= i lies in the window (ts(j) - ts(i) in [a, b]) and no A of v's key
//! lies in [i, j). So a C of v at j makes v hold on one stretch, its REACH:
//! from the later of the first time point whose timestamp is at least
//! ts(j) - b and the one after the last A of the key before j, up to the last
//! time point at or before j whose timestamp is at most ts(j) - a. v holds on
//! the union of its C's reaches.
//! - A reach reads nothing at or after j: it is final once A, C and the
//!   timestamps are complete below j.
//! - A time point i is decided once every C that can reach it is in: below
//!   the complete prefix once the last complete time point's timestamp
//!   exceeds ts(i) + b, at the end of the stream for a window without an end.
//! - A C that comes in later reaches no decided time point: its timestamp lies
//!   beyond every decided one's window.
//!
//! Completeness is the settled PREFIX, as in the negated SINCE operators: an
//! input is complete below its view's floor. The output capability set owes
//! the open tail from the next time point to decide. The reaches read the
//! timestamps of the time points below the complete prefix; a time point
//! there without one (outside the timestamp contract) has none to read, and
//! a C at it reaches nothing.
//!
//! A, C and the time stream are partitioned as for the other grouped temporal
//! aggregations (`distribute_agg`).

use std::collections::{BTreeMap, BTreeSet};

use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::CapabilitySet;
use timely::progress::operate::FrontierInterest;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::high_water::min_present;
use crate::core::projection::{OutOfRange, Projection};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::aggregation::group_terms::{emit_step, GroupTerms};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::non_temporal_shared_functions::indices_of;
use crate::operators::past_temporal::neg_since_state::{Dates, Window};
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::SettledView;
use crate::progress::time_message::TimeMessage;
use crate::timeunits::TimeInterval;
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::{downgrade_owed, TDataTime, TransmissionRange, TransmissionType, Valuation};

/// Where each valuation of C holds, from its C's reaches, reported as the
/// changes of a step over the decided time points.
pub(crate) struct NegUntilReaches {
    window: Window,
    /// The key of a valuation of C: A's variables, in their order.
    key_in_beta: Projection,
    dates: Dates,
    /// The A's of each key: a reach reads the last one before its C. Below
    /// the complete prefix only the latest is kept.
    alphas: HashMap<Valuation, BTreeSet<usize>>,
    /// Keys with an A since the last prune.
    touched: Vec<Valuation>,
    /// C's whose reach is not computed yet, by time point.
    pending: BTreeMap<usize, Vec<Valuation>>,
    /// Each valuation's merged reaches, first -> last time point, kept while
    /// they reach the time points not decided yet.
    reaches: HashMap<Valuation, BTreeMap<usize, usize>>,
    /// Where a merged reach starts (true) and where it stops (false), from the
    /// next time point to decide on.
    events: BTreeMap<usize, Vec<(Valuation, bool)>>,
    /// Every time point below this is decided and reported.
    visited: usize,
    /// Highest time point any input delivered.
    max_tp: Option<usize>,
    /// Highest floor any input showed: every time point below it exists.
    floor_seen: usize,
}

impl NegUntilReaches {
    pub(crate) fn new(window: Window, key_in_beta: Projection) -> Self {
        NegUntilReaches {
            window,
            key_in_beta,
            dates: Dates::default(),
            alphas: HashMap::default(),
            touched: Vec::new(),
            pending: BTreeMap::new(),
            reaches: HashMap::default(),
            events: BTreeMap::new(),
            visited: 0,
            max_tp: None,
            floor_seen: 0,
        }
    }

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
        self.alphas.entry(key.clone()).or_default().insert(tp);
        self.touched.push(key);
    }

    pub(crate) fn insert_beta(&mut self, beta: Valuation, tp: usize) {
        self.see(tp);
        self.pending.entry(tp).or_default().push(beta);
    }

    /// The reach of a C of `beta` at `j`, first and last time point; None
    /// when it is empty. Reads A and the timestamps below `j` only.
    fn reach(&self, j: usize, beta: &Valuation) -> Option<(usize, usize)> {
        let key = self.key_in_beta.gather(beta);
        let after_alpha = self.alphas.get(&key).and_then(|tps| tps.range(..j).next_back()).map_or(0, |l| l + 1);
        let w = self.window;
        let (first, last) = if !w.dated() {
            (0, j)
        } else {
            let ts = self.dates.at(j)?;
            let last = if w.a == 0 { j } else { self.dates.last_dated_at_most(ts.checked_sub(w.a)?)?.min(j) };
            let first = match w.b {
                None => 0,
                Some(b) => self.dates.first_dated_at_least(ts.saturating_sub(b)).unwrap_or(j),
            };
            (first, last)
        };
        let first = first.max(after_alpha);
        (first <= last).then_some((first, last))
    }

    /// Unions `[first, last]` into `beta`'s reaches and files where the
    /// merged stretch starts and stops. A start below the decided time points
    /// was reported already and is not filed again.
    fn merge(&mut self, beta: Valuation, mut first: usize, mut last: usize) {
        let set = self.reaches.entry(beta.clone()).or_default();
        let touching: Vec<(usize, usize)> = set
            .range(..=last.saturating_add(1))
            .rev()
            .take_while(|(_, &end)| end + 1 >= first)
            .map(|(&start, &end)| (start, end))
            .collect();
        for (start, end) in touching {
            set.remove(&start);
            unfile(&mut self.events, start, &beta, true);
            unfile(&mut self.events, end + 1, &beta, false);
            first = first.min(start);
            last = last.max(end);
        }
        set.insert(first, last);
        if first >= self.visited {
            self.events.entry(first).or_default().push((beta.clone(), true));
        }
        self.events.entry(last + 1).or_default().push((beta, false));
    }

    /// Computes the reaches of the C's below `complete` (all closed: None)
    /// and decides every time point it can, appending (time point,
    /// valuation, holds from there on) in time-point order. `seen` is the
    /// highest floor any input shows now. Returns the next time point to
    /// decide.
    pub(crate) fn advance(
        &mut self,
        complete: Option<usize>,
        seen: Option<usize>,
        changes: &mut Vec<(usize, Valuation, bool)>,
    ) -> usize {
        if let Some(s) = seen {
            self.floor_seen = self.floor_seen.max(s);
        }
        let below = match complete {
            Some(c) => c,
            None => self.max_tp.map_or(0, |m| m + 1).max(self.floor_seen),
        };
        let later = self.pending.split_off(&below);
        for (j, betas) in std::mem::replace(&mut self.pending, later) {
            for beta in betas {
                if let Some((first, last)) = self.reach(j, &beta) {
                    self.merge(beta, first, last);
                }
            }
        }
        // A time point is decided once no C still to come can reach it.
        let end = match (complete, self.window.b) {
            (None, _) => below,
            (Some(_), None) => self.visited,
            (Some(c), Some(b)) => match c.checked_sub(1).map(|last| self.dates.lower(last)) {
                Some(known) if known > b => self.dates.first_dated_at_least(known - b).unwrap_or(c).min(c),
                _ => self.visited,
            },
        }
        .max(self.visited);
        if end > self.visited {
            let later = self.events.split_off(&end);
            let mut stopped = Vec::new();
            for (t, events) in std::mem::replace(&mut self.events, later) {
                for (beta, holds) in events {
                    if !holds {
                        stopped.push(beta.clone());
                    }
                    changes.push((t, beta, holds));
                }
            }
            // A reach stays while its stop is still to come: one that ends
            // just below `end` stops at `end`, and a reach starting there
            // merges with it.
            for beta in stopped {
                if let Some(set) = self.reaches.get_mut(&beta) {
                    set.retain(|_, last| *last + 1 >= end);
                    if set.is_empty() {
                        self.reaches.remove(&beta);
                    }
                }
            }
            self.visited = end;
            if self.window.b.is_some() {
                // a reach still to come starts at or above the decided ones
                self.dates.prune_below(end);
            }
        }
        // A reach still to come reads the last A before its C, which lies at
        // or above `below` or is the latest one below it.
        for key in std::mem::take(&mut self.touched) {
            if let Some(tps) = self.alphas.get_mut(&key) {
                if let Some(&latest) = tps.range(..below).next_back() {
                    *tps = tps.split_off(&latest);
                }
            }
        }
        self.visited
    }
}

/// Takes `beta`'s event of `kind` at `t` out of `events`, if it is there.
fn unfile(events: &mut BTreeMap<usize, Vec<(Valuation, bool)>>, t: usize, beta: &Valuation, kind: bool) {
    if let Some(at) = events.get_mut(&t) {
        if let Some(i) = at.iter().position(|(b, k)| b == beta && *k == kind) {
            at.swap_remove(i);
        }
        if at.is_empty() {
            events.remove(&t);
        }
    }
}

/// `result_var <- agg_f term; group_by ((NOT A) UNTIL_I C)` with group_by not
/// empty, A's attributes among C's and term and group_by among C's (the
/// dataflow constructor checks this). Attributes: result_var, then group_by.
pub fn neg_until_agg<'scope>(
    alpha_stream: MonitorStream<'scope, TDataTime>,
    beta_stream: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    alpha_attrs: &Vec<String>,
    beta_attrs: &Vec<String>,
    interval: TimeInterval,
    agg_f: AggFunc,
    result_var: String,
    term: String,
    group_by: Vec<String>,
) -> MonitorReturn<'scope, TDataTime> {
    let window = Window { a: interval.get_start(), b: interval.get_end(), tp_eq_ts: false };
    let key_in_beta = Projection::new(indices_of(alpha_attrs, beta_attrs), beta_attrs.len(), OutOfRange::Panic);
    let group_by_indices = get_group_by_indices(beta_attrs, &group_by);
    let term_index = get_term_index(beta_attrs, term).expect("the term is a variable of C");
    let mut attrs = split_keys(beta_attrs.clone(), &group_by_indices).0;
    attrs.insert(0, result_var);
    // The group of a valuation of C: its group-by columns, in the order of
    // `group_by`.
    let group_key = Projection::new(group_by_indices, beta_attrs.len(), OutOfRange::Panic);

    let alpha_stream = alpha_stream.distribute_agg(LHS, alpha_attrs, beta_attrs, &group_by);
    let beta_stream = beta_stream.distribute_agg(RHS, alpha_attrs, beta_attrs, &group_by);

    let mut builder = OperatorBuilder::new("Negative Until Aggregation".to_owned(), time_stream.scope());
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::<TDataTime, CapacityContainerBuilder<Vec<TransmissionType>>>::from(output);
    let mut time_input = builder.new_input(time_stream, Pipeline);
    let mut alpha_input = builder.new_input(alpha_stream, Pipeline);
    let mut beta_input = builder.new_input(beta_stream, Pipeline);
    for input in 0..3 {
        builder.set_notify_for(input, FrontierInterest::IfCapability);
    }

    builder.build(move |mut capabilities| {
        // The owed set, the open tail from the next time point to decide: every
        // aggregate to come is there or later.
        let mut caps = CapabilitySet::from_elem(capabilities.pop().unwrap());
        let mut stage = OutputStage::default();
        let mut reaches = NegUntilReaches::new(window, key_in_beta);
        let mut groups: HashMap<Valuation, GroupTerms> = HashMap::default();
        let mut changes: Vec<(usize, Valuation, bool)> = Vec::new();
        // Each input's frontier on its own, in input order (time, A, C), read
        // once per activation for its floor.
        let mut inputs: [SettledView; 3] = Default::default();

        move |frontiers| {
            let mut output = output.activate();
            time_input.for_each(|time, data| {
                if let Some(m) = TimeMessage::read(time.time(), data.drain(..)) {
                    for tp in m.lo..=m.hi {
                        reaches.insert_time(tp, if m.lo == m.hi { m.ts } else { tp });
                    }
                }
            });
            alpha_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    for tp in ranges.iter().flat_map(TransmissionRange::points) {
                        reaches.insert_alpha(tuple.clone(), tp);
                    }
                }
            });
            beta_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    for tp in ranges.iter().flat_map(TransmissionRange::points) {
                        reaches.insert_beta(tuple.clone(), tp);
                    }
                }
            });

            for (view, input) in inputs.iter_mut().zip(frontiers.iter()) {
                view.reread([input.frontier()]);
            }
            let [time_floor, alpha_floor, beta_floor] = inputs.each_ref().map(SettledView::floor);
            let mut complete = min_present(alpha_floor, beta_floor);
            if window.dated() {
                complete = min_present(complete, time_floor);
            }
            let all_closed = time_floor.is_none() && alpha_floor.is_none() && beta_floor.is_none();
            let from = reaches.visited();
            let seen = [time_floor, alpha_floor, beta_floor].into_iter().flatten().max();
            let end = reaches.advance(if all_closed { None } else { complete }, seen, &mut changes);

            if end > from {
                let group_of = |beta: &Valuation| (group_key.gather(beta), beta[term_index].clone());
                emit_step(&mut groups, changes.drain(..), from, end, agg_f, group_of, |verdict, range| {
                    stage.push_ranges(verdict, vec![range])
                });
                stage.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
            }

            // Nothing is left once every input is closed and every time point
            // decided.
            if all_closed && reaches.max_tp().map_or(true, |m| end > m) {
                downgrade_owed(&mut caps, None);
            } else {
                downgrade_owed(&mut caps, Some(end));
            }
        }
    });

    (attrs, output_stream)
}

#[cfg(test)]
mod tests {
    use super::*;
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

    /// `(NOT A) UNTIL_[a,b] C` at `i` for the valuation (key, x) over the whole
    /// history, by its definition.
    fn holds(i: usize, key: usize, x: usize, alphas: &[Vec<bool>], betas: &[Vec<Vec<bool>>], ts: &[usize], w: &Window) -> bool {
        (i..ts.len()).any(|j| {
            let d = ts[j] - ts[i];
            let in_window = d >= w.a && w.b.map_or(true, |b| d <= b);
            in_window && betas[j][key][x] && (i..j).all(|l| !alphas[l][key])
        })
    }

    /// The changes the reaches report, replayed from time point 0 on, are
    /// exactly where the definition over the whole history changes, whatever
    /// the delivery order and the floors (each input's lowest time point not
    /// yet delivered, as watermarks would move them). Keys with two
    /// valuations of C each; repeated timestamps; a = 0 and a > 0; bounded
    /// and not. Every time point has its timestamp (the contract).
    #[test]
    fn changes_follow_the_definition() {
        let mut checked = 0usize;
        let mut holding_points = 0usize;
        for seed in 1..=6_000u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let n = 1 + rng.below(28);
            let a = [0, 0, 1, 2][rng.below(4)];
            let b = [None, Some(a), Some(a + 1), Some(a + 3), Some(a + 6)][rng.below(5)];
            let window = Window { a, b, tp_eq_ts: false };
            let mut ts = Vec::with_capacity(n);
            let mut clock = rng.below(3);
            for _ in 0..n {
                ts.push(clock);
                clock += [0, 1, 1, 2, 3][rng.below(5)];
            }
            let alphas: Vec<Vec<bool>> = (0..n).map(|_| (0..2).map(|_| rng.below(5) == 0).collect()).collect();
            let betas: Vec<Vec<Vec<bool>>> =
                (0..n).map(|_| (0..2).map(|_| (0..2).map(|_| rng.below(4) == 0).collect()).collect()).collect();

            // deliveries: (time point, kind 0 = time, 1 = A, 2 = C, key, x)
            let mut deliveries = Vec::new();
            for tp in 0..n {
                deliveries.push((tp, 0, 0, 0));
                for key in 0..2 {
                    if alphas[tp][key] {
                        deliveries.push((tp, 1, key, 0));
                    }
                    for x in 0..2 {
                        if betas[tp][key][x] {
                            deliveries.push((tp, 2, key, x));
                        }
                    }
                }
            }
            let lag = [1, 3, 8, 100][rng.below(4)];
            let mut keyed: Vec<(usize, usize, usize)> =
                (0..deliveries.len()).map(|i| (deliveries[i].0 + rng.below(lag), rng.below(1000), i)).collect();
            keyed.sort();

            let mut reaches = NegUntilReaches::new(window, Projection::new(vec![0], 2, OutOfRange::Panic));
            reaches.see(n - 1);
            let mut changes = Vec::new();
            let mut pending = [vec![0usize; n], vec![0usize; n], vec![0usize; n]];
            for &(tp, kind, _, _) in &deliveries {
                pending[kind][tp] += 1;
            }
            let floor = |p: &Vec<usize>| p.iter().position(|&c| c > 0).unwrap_or(n);
            for (step, &(_, _, i)) in keyed.iter().enumerate() {
                let (tp, kind, key, x) = deliveries[i];
                match kind {
                    0 => reaches.insert_time(tp, ts[tp]),
                    1 => reaches.insert_alpha(vec![Int(key as i64)], tp),
                    _ => reaches.insert_beta(vec![Int(key as i64), Int(x as i64)], tp),
                }
                pending[kind][tp] -= 1;
                if step % (1 + rng.below(3)) == 0 {
                    let (ft, fa, fb) = (floor(&pending[0]), floor(&pending[1]), floor(&pending[2]));
                    let mut complete = fa.min(fb);
                    if window.dated() {
                        complete = complete.min(ft);
                    }
                    reaches.advance(Some(complete), Some(ft.max(fa).max(fb)), &mut changes);
                }
            }
            reaches.advance(None, None, &mut changes);
            assert_eq!(reaches.visited(), n, "seed {seed}: decided {}", reaches.visited());

            let mut last_tp = 0;
            for (t, _, _) in &changes {
                assert!(*t >= last_tp, "seed {seed}: changes out of order {changes:?}");
                last_tp = *t;
            }
            for key in 0..2usize {
                for x in 0..2usize {
                    let beta = vec![Int(key as i64), Int(x as i64)];
                    let mut now = false;
                    let mut mine = changes.iter().filter(|(_, v, _)| *v == beta).peekable();
                    for i in 0..n {
                        while let Some((t, _, on)) = mine.peek() {
                            if *t > i {
                                break;
                            }
                            assert_ne!(
                                now,
                                *on,
                                "seed {seed}: {beta:?} reported twice as {on} at {t}, [{a},{b:?}], ts {ts:?}, \
                                 A {alphas:?}, C {betas:?}, lag {lag}, changes {:?}",
                                changes.iter().filter(|(_, v, _)| *v == beta).collect::<Vec<_>>()
                            );
                            now = *on;
                            mine.next();
                        }
                        let expected = holds(i, key, x, &alphas, &betas, &ts, &window);
                        assert_eq!(
                            expected,
                            now,
                            "seed {seed}: {beta:?} at {i}, [{a},{b:?}], ts {ts:?}, lag {lag}, changes {:?}",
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
