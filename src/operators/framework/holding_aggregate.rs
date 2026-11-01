//! `HoldingAggregate`: the sink of an aggregation that follows where each tuple
//! holds (`Sink::reads_membership`), for the aggregation over a negated SINCE.
//!
//! The family tells it, per tuple, the stretches the tuple holds on, again
//! whenever they change. The sink keeps them from what it released on, with
//! the time points where one starts or stops, and each group's multiset of the
//! terms of its holding tuples (`GroupTerms`). A step from the released bound
//! to the next one replays the starts and stops in between and emits, per
//! group, one range per run of the same aggregate (`emit_step`). Work: the
//! tuples that start or stop, and the groups with a value, per step.
//!
//! A step ends at the inputs' settled prefix, where the family may still
//! change a membership (`bound_membership`), and, for a window with an end or
//! one starting above 0, after the last dated time point: a time point beyond
//! it may still lie outside a window that has not stopped, or inside one
//! that has not started. Once every
//! input is closed, it ends after the highest time point any input named or
//! the highest floor any input showed (every time point below it exists).
//!
//! The aggregate is the plain aggregation's over the multiset, read in value
//! order: SUM and AVG over floating-point terms may round differently from a
//! sum in arrival order.

use std::collections::BTreeMap;
use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use super::{Clocks, Sink};
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use crate::core::projection::Projection;
use crate::operators::aggregation::group_terms::{emit_step, GroupTerms};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::framework::family::Holding;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::types::{TDataTime, Valuation};

pub(crate) struct HoldingAggregate {
    agg_f: AggFunc,
    /// The group of a tuple: its group-by columns, in their order.
    group_key: Projection,
    /// The term's column.
    term_index: usize,
    /// The window has an end or starts above 0: a step ends after the last
    /// dated time point.
    dated_end: bool,
    /// A future window ending at `b` (`None`: without an end): a time point
    /// is decided once no C still to come can reach it (`future`).
    future: Option<Option<usize>>,
    groups: HashMap<Valuation, GroupTerms>,
    /// Per tuple, where it holds from `released` on; a tuple held with
    /// nothing ahead has none.
    members: HashMap<Valuation, Holding>,
    /// The tuples whose term is in their group's multiset.
    held: HashSet<Valuation>,
    /// The tuples with a start or a stop at a time point, from `released` on;
    /// an entry a later membership moved only costs a look.
    changes_at: BTreeMap<usize, Vec<Valuation>>,
    /// Every aggregate below it went out.
    released: usize,
    /// Where the sink may still emit (`Sink::owed`): the open tail from
    /// `released`, and nothing once done.
    owed: SettledView,
    /// The lowest time point where the family may still change a membership.
    hold: Option<usize>,
    /// The highest floor any input showed.
    floor_seen: usize,
    /// Every input is closed and everything went out.
    done: bool,
}

impl HoldingAggregate {
    pub(crate) fn new(agg_f: AggFunc, group_key: Projection, term_index: usize, dated_end: bool) -> Self {
        HoldingAggregate {
            agg_f,
            group_key,
            term_index,
            dated_end,
            future: None,
            groups: HashMap::default(),
            members: HashMap::default(),
            held: HashSet::default(),
            changes_at: BTreeMap::new(),
            released: 0,
            owed: SettledView::scalar(0),
            hold: None,
            floor_seen: 0,
            done: false,
        }
    }

    /// For a future window ending at `b` (`None`: without an end), whose
    /// family tells each reach once, final (`add_membership`): a time point
    /// is decided once the last complete time point's timestamp exceeds its
    /// own plus `b`, or for a window without an end at the end of the stream.
    pub(crate) fn future(agg_f: AggFunc, group_key: Projection, term_index: usize, b: Option<usize>) -> Self {
        HoldingAggregate { future: Some(b), ..Self::new(agg_f, group_key, term_index, false) }
    }

    /// The step's starts and stops of `tuple` in `[from, end)`, against whether
    /// it held before; afterwards it is held as it holds at `end - 1`, and
    /// indexed at its next start or stop from `end` on.
    fn replay(&mut self, tuple: &Valuation, from: usize, end: usize, out: &mut Vec<(usize, Valuation, bool)>) {
        let mut holds = self.held.contains(tuple);
        // Without stretches the tuple holds on as it held (a stale index
        // entry reaches it).
        let Some(stretches) = self.members.get(tuple) else {
            return;
        };
        let member = |tp: usize| stretches.iter().any(|&(s, e)| s <= tp && e.map_or(true, |e| tp < e));
        let bounds = || stretches.iter().flat_map(|&(s, e)| [Some(s), e]).flatten();
        let mut points: Vec<usize> = bounds().filter(|&p| from < p && p < end).collect();
        let next = bounds().filter(|&p| p >= end).min();
        points.push(from);
        points.sort_unstable();
        points.dedup();
        for p in points {
            let now = member(p);
            if now != holds {
                out.push((p, tuple.clone(), now));
                holds = now;
            }
        }
        if let Some(next) = next {
            self.changes_at.entry(next).or_default().push(tuple.clone());
        }
        if holds {
            if !self.held.contains(tuple) {
                self.held.insert(tuple.clone());
            }
        } else {
            self.held.remove(tuple);
        }
    }
}

impl Sink for HoldingAggregate {
    fn put(&mut self, _stage: &mut OutputStage, _obs: &ObservationSequence, _tuple: Valuation, _verdicts: Vec<Range<usize>>) {
        unreachable!("a sink that reads membership takes no verdicts");
    }

    fn reads_membership(&self) -> bool {
        true
    }

    fn put_membership(&mut self, tuple: &Valuation, holding: Holding) {
        let released = self.released;
        let holding: Holding = holding.into_iter().filter(|&(_, e)| e.map_or(true, |e| e > released)).collect();
        // The next step replays the tuple from its start, where it may differ
        // from what it held; the replay indexes it at its next start or stop
        // beyond the step.
        self.changes_at.entry(released).or_default().push(tuple.clone());
        if holding.is_empty() && !self.held.contains(tuple) {
            self.members.remove(tuple);
        } else if let Some(was) = self.members.get_mut(tuple) {
            *was = holding;
        } else {
            self.members.insert(tuple.clone(), holding);
        }
    }

    fn add_membership(&mut self, tuple: &Valuation, holding: Holding) {
        let mut all: Holding = self.members.get(tuple).cloned().unwrap_or_default();
        all.extend(holding);
        all.sort_unstable_by_key(|&(start, _)| start);
        let mut merged: Holding = Vec::with_capacity(all.len());
        for (start, stop) in all {
            match merged.last_mut() {
                Some((_, last)) if last.map_or(true, |e| e >= start) => {
                    *last = match (*last, stop) {
                        (Some(e), Some(s)) => Some(e.max(s)),
                        _ => None,
                    };
                }
                _ => merged.push((start, stop)),
            }
        }
        self.put_membership(tuple, merged);
    }

    fn bound_membership(&mut self, hold: Option<usize>, seen: Option<usize>) {
        self.hold = hold;
        if let Some(seen) = seen {
            self.floor_seen = self.floor_seen.max(seen);
        }
    }

    fn owed(&self) -> Option<&SettledView> {
        Some(&self.owed)
    }

    /// One step from the released bound to the next one (module doc).
    fn release(
        &mut self,
        stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        _time: AntichainRef<'_, TDataTime>,
        view: &TimedView,
        clocks: &Clocks,
    ) {
        if self.done {
            return;
        }
        let closed = view.at_top();
        let target = match view.floor() {
            Some(floor) if !closed => floor,
            _ => clocks.all.highest().map_or(0, |h| h + 1).max(self.floor_seen),
        };
        // Once every input is closed no timestamp comes any more, and a hold
        // waiting for one would hold forever.
        let mut end = if closed { target } else { target.min(self.hold.unwrap_or(usize::MAX)) };
        // A time point after the last dated one lies within no window that
        // has an end: none confirms its timestamp, now or, once the time input
        // is closed, ever.
        if self.dated_end {
            end = end.min(obs.undated_run_below(end));
        }
        // A future window: a time point is decided once no C still to come
        // can reach it, below the complete prefix once the last complete
        // time point's timestamp exceeds its own plus b.
        if let (Some(b), false) = (self.future, closed) {
            let known = target.checked_sub(1).and_then(|last| obs.new_associated_interval_tp(last)).map(|(lo, _)| lo);
            end = match (b, known) {
                (Some(b), Some(known)) if known > b => {
                    obs.first_resolved_beyond(known - b - 1).unwrap_or(target).min(target)
                }
                _ => self.released,
            };
        }

        let from = self.released;
        if end > from {
            let later = self.changes_at.split_off(&end);
            let indexed: Vec<Valuation> = std::mem::replace(&mut self.changes_at, later).into_values().flatten().collect();
            // Each tuple once, in the order it was indexed.
            let mut once: HashSet<&Valuation> = HashSet::default();
            let tuples: Vec<&Valuation> = indexed.iter().filter(|t| once.insert(*t)).collect();
            let mut changes = Vec::new();
            for &tuple in &tuples {
                self.replay(tuple, from, end, &mut changes);
            }
            changes.sort_by_key(|&(tp, _, _)| tp);
            let (group_key, term_index) = (&self.group_key, self.term_index);
            let group_of = |tuple: &Valuation| (group_key.gather(tuple), tuple[term_index].clone());
            emit_step(&mut self.groups, changes, from, end, self.agg_f, group_of, |verdict, range| {
                stage.push_ranges(verdict, vec![range])
            });
            self.released = end;
            self.owed.set_scalar(end);
            // What stopped below the step's end is past. A tuple that holds on
            // with nothing ahead is in `held` alone: a later membership brings
            // its stretches back.
            for tuple in tuples {
                let Some(stretches) = self.members.get_mut(tuple) else {
                    continue;
                };
                // A stop at `end` itself is the next step's to apply.
                stretches.retain(|&(_, e)| e.map_or(true, |e| e >= end));
                if stretches.iter().all(|&(s, e)| e.is_none() && s < end) {
                    self.members.remove(tuple);
                }
            }
        }
        // Closed: this step was the last one.
        if closed {
            self.done = true;
            self.owed = SettledView::new();
        }
    }
}
